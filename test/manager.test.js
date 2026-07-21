import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaManager } from '../index.js';

function createLogger() {
  return {
    entries: [],
    log(level, message, metadata) {
      this.entries.push({ level, message, metadata });
    },
    scope() {
      return this;
    }
  };
}

test('публичный KafkaManager сохраняет полный method surface после разделения на внутренние слои', async () => {
  const manager = new KafkaManager({
    config: { autoShutdown: false },
    logger: createLogger()
  });
  const publicMethods = [
    'init',
    'getClient',
    'createInterceptorRegistry',
    'registerProducerInterceptor',
    'registerConsumerInterceptor',
    'registerConsumerHandler',
    'registerConsumerHandlers',
    'registerConsumers',
    'registerModuleConsumers',
    'createConsumerRegistry',
    'createProducer',
    'getProducer',
    'send',
    'createConsumer',
    'getConsumer',
    'removeConsumer',
    'getConsumersByGroup',
    'pauseGroup',
    'resumeGroup',
    'restartGroup',
    'stopConsumers',
    'disconnectConsumers',
    'disconnectProducers',
    'ensureTopics',
    'disconnectAdmin',
    'close'
  ];

  for (const method of publicMethods) {
    assert.equal(typeof manager[method], 'function', `отсутствует метод ${method}`);
  }

  await manager.init();
  assert.equal(manager.initialized, true);
  assert.equal(manager.kafka, null);
  assert.throws(
    () => manager.getClient(),
    { message: 'Kafka client is not configured. Provide @nfjs/kafka.client.brokers' }
  );
  await assert.rejects(
    () => manager.send(),
    { message: 'Kafka send requires "topic"' }
  );
  await manager.close();
});

test('producer path нормализует JSON-сообщение и использует mock KafkaJS без брокера', async () => {
  const sent = [];
  const producerOptions = [];
  const rawProducer = {
    connected: false,
    async connect() {
      this.connected = true;
    },
    async disconnect() {
      this.connected = false;
    },
    async send(request) {
      sent.push(request);
      return [{ topicName: request.topic, partition: 0, errorCode: 0 }];
    }
  };
  const fakeKafka = {
    producer(options) {
      producerOptions.push(options);
      return rawProducer;
    }
  };
  const manager = new KafkaManager({
    config: {
      autoShutdown: false,
      producers: {
        default: { allowAutoTopicCreation: false },
        events: { idempotent: true }
      }
    },
    logger: createLogger()
  });

  await manager.init();
  manager.kafka = fakeKafka;
  const response = await manager.send({
    producer: 'events',
    topic: 'orders.created',
    key: 42,
    value: { id: 1001 },
    headers: { source: 'test' },
    acks: -1
  });

  assert.deepEqual(producerOptions, [{ allowAutoTopicCreation: false, idempotent: true }]);
  assert.equal(rawProducer.connected, true);
  assert.deepEqual(sent, [{
    topic: 'orders.created',
    messages: [{
      key: '42',
      value: '{"id":1001}',
      headers: { source: 'test' }
    }],
    acks: -1
  }]);
  assert.deepEqual(response, [{ topicName: 'orders.created', partition: 0, errorCode: 0 }]);
  await manager.close();
});

test('consumer path подписывает mock, разбирает JSON и передаёт нормализованный context', async () => {
  const subscriptions = [];
  let runConfig;
  let received;
  const rawConsumer = {
    async connect() {},
    async disconnect() {},
    async subscribe(options) {
      subscriptions.push(options);
    },
    async run(options) {
      runConfig = options;
    },
    async stop() {},
    pause() {},
    resume() {}
  };
  const fakeKafka = {
    consumer(options) {
      assert.deepEqual(options, { groupId: 'billing' });
      return rawConsumer;
    }
  };
  const manager = new KafkaManager({
    config: { autoShutdown: false },
    logger: createLogger()
  });

  await manager.init();
  manager.kafka = fakeKafka;
  const channel = await manager.createConsumer({
    name: 'invoice-created',
    groupId: 'billing',
    topics: 'invoice.created',
    autoStart: true,
    handler(payload, context) {
      received = { payload, context };
      return 'handled';
    }
  });

  assert.deepEqual(subscriptions, [{ topic: 'invoice.created' }]);
  assert.equal(channel.running, true);
  assert.equal(typeof runConfig.eachMessage, 'function');

  await runConfig.eachMessage({
    topic: 'invoice.created',
    partition: 2,
    message: {
      key: Buffer.from('invoice-7'),
      value: Buffer.from('{"id":7}'),
      timestamp: '1710000000000',
      attributes: 0,
      offset: '15',
      headers: {
        trace: Buffer.from('trace-1')
      }
    },
    heartbeat: async () => {},
    pause: () => () => {}
  });

  assert.deepEqual(received.payload, { id: 7 });
  assert.equal(received.context.consumerName, 'invoice-created');
  assert.equal(received.context.groupId, 'billing');
  assert.equal(received.context.key, 'invoice-7');
  assert.deepEqual(received.context.headers, { trace: 'trace-1' });
  assert.equal(received.context.rawValue, '{"id":7}');
  assert.equal(received.context.result, 'handled');
  await manager.close();
});
