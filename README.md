# Deployagram Node.js Don't Forget demo (node:test, Nock)

The application reads suggestions from a Kafka topic, `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`,
and sends an email for each one by calling the Emailer over HTTP (`POST /Emailer/email`). Each message is
Avro, with its schema held in Confluent Schema Registry.

This is the Nock version of the demo. The service test stubs the Emailer in-process with Nock, so no Proxy
and no HTTP server are needed. `@deployagram/nock` records the stubbed calls to the Collector in the same
format the Proxy uses. The Proxy versions are `deployagram-nodejs-dont-forget-nodetest-proxy-demo` and
`deployagram-nodejs-dont-forget-jest-proxy-demo`.

## Status

- [x] Service test: `test/suggestion-processing.test.ts`. The application's Emailer calls are stubbed with
  Nock, and recorded to the Collector.
- [x] Application: `src/app.ts` reads the topic with `kafkajs`, decodes each Avro message with the Schema
  Registry, and posts each email to the Emailer.
- [x] Kafka instrumentation: the service test reports each consumed record to the Collector with
  `@deployagram/kafkajs`.
- [x] No Deployagram code in the application: the service test wraps the consumer and records the Emailer
  calls.

## Running the application

```bash
npm install
npm run build
KAFKA_BROKERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 EMAILER_BASE_URL=http://localhost:9050 node dist/main.js
```

## Tests

```bash
npm install
npm test
```

Docker must be running. The `.env` file holds the licence key and cloud credentials, and the `.deployagram` licence file goes in this folder. See [Licence](#licence). The tests run on the
built-in `node:test` runner, with `tsx` loading the TypeScript.

The service test uses `test/support/deployagram.ts`, a `node:test` adapter over `@deployagram/core`. It finds or
starts the Collector, with `proxy: false`, so no Proxy is started. It marks each test's end on the Collector.

The Emailer is stubbed with `nock('http://localhost:9050').post('/Emailer/email').reply(204)`, and
`@deployagram/nock` records the request and the response:

| Setting | Value | Meaning |
|---|---|---|
| caller | `DontForget` | The application, shown on the diagram |
| callee | `ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer` | The Emailer, shown on the diagram |

The Collector must be in runtime configuration mode, so the test can point it at its Kafka broker and Schema
Registry. The test sets `KAFKA_BROKER_LOCATION_MODE=RUNTIME` and `SCHEMA_REGISTRY_LOCATION_MODE=RUNTIME` when
it starts a Collector.

## Decisions

- **node:test with tsx.** The built-in runner needs no test dependency. `tsx` runs the TypeScript, and the tests
  run one file at a time (`--test-concurrency=1`), as each one starts its own Kafka container.

- **Nock, in-process.** Nock 15 intercepts the application's `fetch` call. The test reads the request from
  Nock's `request` event, since the reply callback receives different arguments in this version.

- **Hook order.** `node:test` runs hooks in registration order. The recorder is flushed before the test's end is
  marked, so each test's entries land in its own marker. The application stops before the environment does.

- **Kafka image.** `apache/kafka-native` does not work with testcontainers' Kafka module, which starts the
  broker with `/etc/confluent/docker/run`. That script is only in Confluent's images, so the tests use
  `confluentinc/cp-kafka:7.6.1` in KRaft mode.

- **Avro with Confluent Schema Registry.** The message follows `test/resources/avro/dont_forget_message.avsc`,
  the schema the Java Don't Forget demo uses. The value is registered under the subject
  `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic-value`.

- **The recipient is in the request body.** The Emailer is called as `POST /Emailer/email`, with the email
  address in the JSON body.

## Licence

The tests need a Deployagram licence. The licence is not in this repository. Get your own at [deployagram.com](https://deployagram.com), then put these two local files in this folder. Git ignores both:

- `.env` with `DEPLOYAGRAM_LICENSE_KEY=<your key>`, and the cloud credentials if the tests use them
- `.deployagram`, the licence file that comes with your key

Without a licence the Proxy or Collector stops at start-up, and the tests fail.
