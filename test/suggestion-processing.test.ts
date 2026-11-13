import { randomUUID } from 'node:crypto';
import assert from 'node:assert/strict';
import { after, afterEach, before, beforeEach, describe, it } from 'node:test';
import nock from 'nock';
import { SchemaRegistry } from '@kafkajs/confluent-schema-registry';
import type { StartedKafkaContainer } from '@testcontainers/kafka';
import { Network, type StartedNetwork, type StartedTestContainer } from 'testcontainers';
import { startApplication, type RunningApplication } from '../src/app.js';
import {
  brokersOf,
  createTopic,
  networkBootstrapServersOf,
  produce,
  SUGGESTIONS_TOPIC,
  startKafka,
  waitUntilBrokerReady,
} from './support/kafka.js';
import {
  registerSuggestionSchema,
  schemaRegistryUrlOf,
  startSchemaRegistry,
} from './support/schema-registry.js';
import { waitFor } from './support/wait-for.js';

/** The Emailer, as the application calls it. Nock stubs this address in-process, so nothing listens here. */
const EMAILER_BASE_URL = 'http://localhost:9050';
const EMAIL_PATH = '/Emailer/email';

/** The suggestion written to the topic. */
const SUGGESTION_MESSAGE = {
  email: 'vitest@nodejs.com',
  suggestion: {
    name: 'Refactoring',
    edition: '1st',
    format: 'paperback',
    authors: ['Fowler Martin', 'Beck Kent'],
  },
};

/** The email the application should send for that suggestion. Authors are reduced to surnames. */
const EXPECTED_EMAIL = {
  email: 'vitest@nodejs.com',
  subject: "Don't forget to check this out!",
  body: "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!",
};

interface ReceivedEmail {
  method: string;
  path: string;
  contentType: string | undefined;
  accept: string | undefined;
  body: unknown;
}

describe('SuggestionProcessingTest', () => {
  let network: StartedNetwork;
  let kafka: StartedKafkaContainer;
  let schemaRegistry: StartedTestContainer;
  let registry: SchemaRegistry;
  let schemaId: number;
  let application: RunningApplication;
  let brokers: string[];
  let received: ReceivedEmail[] = [];

  afterEach(() => {
    nock.cleanAll();
  });
  after(async () => {
    await application?.stop();
    await schemaRegistry?.stop();
    await kafka?.stop();
    await network?.stop();
  });

  before(async () => {
    // Unique names per run, so a run never reaches another run's containers.
    const suffix = randomUUID().slice(0, 8);
    const kafkaAlias = `dontforget-kafka-${suffix}`;
    const registryAlias = `dontforget-schema-registry-${suffix}`;

    network = await new Network().start();
    kafka = await startKafka(network, kafkaAlias);
    brokers = brokersOf(kafka);
    await waitUntilBrokerReady(brokers);
    await createTopic(brokers, SUGGESTIONS_TOPIC);

    schemaRegistry = await startSchemaRegistry(network, registryAlias, kafkaAlias);
    const schemaRegistryUrl = schemaRegistryUrlOf(schemaRegistry);
    registry = new SchemaRegistry({ host: schemaRegistryUrl });
    schemaId = await registerSuggestionSchema(registry);

    application = await startApplication({
      kafkaBrokers: brokers,
      schemaRegistryUrl,
      emailerBaseUrl: EMAILER_BASE_URL,
    });
  }, { timeout: 180_000 });

  beforeEach(() => {
    received = [];
    // Stubs the Emailer's call in-process. The request event reports what the application sent.
    const scope = nock(EMAILER_BASE_URL).post(EMAIL_PATH).reply(204);
    scope.on('request', (request, _interceptor, body) => {
      received.push({
        method: request.method,
        path: new URL(request.url).pathname,
        contentType: request.headers.get('content-type') ?? undefined,
        accept: request.headers.get('accept') ?? undefined,
        body: JSON.parse(body),
      });
    });
  });

  it('messageIsProcessed', async () => {
    await whenMessageArrivesOnKafka();

    await thenEmailerIsCalled();
  });

  async function whenMessageArrivesOnKafka(): Promise<void> {
    const value = await registry.encode(schemaId, SUGGESTION_MESSAGE);
    await produce(brokers, SUGGESTIONS_TOPIC, value);
  }

  async function thenEmailerIsCalled(): Promise<void> {
    await waitFor(
      () => {
        assert.equal(received.length, 1);
        const [call] = received;
        assert.equal(call!.method, 'POST');
        assert.equal(call!.path, EMAIL_PATH);
        assert.equal(call!.contentType, 'application/json');
        assert.equal(call!.accept, 'application/json');
        assert.deepEqual(call!.body, EXPECTED_EMAIL);
      },
      { timeout: 5_000, interval: 100 },
    );
  }
});
