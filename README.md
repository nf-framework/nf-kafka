# @nfjs/kafka

## Русский

Kafka-инфраструктурный модуль для `nfjs`.

### Возможности

- singleton API `getKafka()` (`KafkaManager`);
- API продюсера:
  - `createProducer(name, options)`
  - `getProducer(name)`
  - `send(params)`
- API консьюмера:
  - `createConsumer(options)`
  - `registerConsumerHandler(name, handler, options)`
  - `registerConsumerHandlers(handlers, options)`
  - `registerConsumers(definitions, options)`
  - `registerModuleConsumers({ handlers, consumers, overrideHandlers, failFast })`
  - `getConsumer(name)`
  - `removeConsumer(name)`
  - `getConsumersByGroup(groupId)`
  - `pauseGroup(groupId, options)`
  - `resumeGroup(groupId, options)`
  - `restartGroup(groupId, options)`
- интерцепторы producer/consumer pipeline;
- регистрация интерцепторов через hooks (для модулей-расширений).

### Конфигурация (`config.json`)

```json
{
  "@nfjs/kafka": {
    "client": {
      "clientId": "nfjs-demo",
      "brokers": ["localhost:9092"]
    },
    "autoCreateTopics": true,
    "autoCreateTopicsFailFast": false,
    "topicDefaults": {
      "numPartitions": 1,
      "replicationFactor": 1
    },
    "topics": [
      { "topic": "main.test" }
    ],
    "producers": {
      "default": {
        "allowAutoTopicCreation": true
      }
    },
    "consumers": {
      "default": {
        "parseJson": true,
        "subscribe": {
          "fromBeginning": false
        },
        "run": {
          "autoCommit": true
        }
      }
    },
    "autoShutdown": true
  }
}
```

При `autoCreateTopics: true` модуль проверяет и создает отсутствующие топики из `topics`, а также топики из `createConsumer(...)` и `send(...)`.
Если `autoCreateTopicsFailFast: true`, ошибка создания топиков остановит инициализацию.

### Базовое использование

```js
import { getKafka } from '@nfjs/kafka';
import { getLogger } from '@nfjs/logger';

const kafka = getKafka();

await kafka.send({
  topic: 'order.created',
  value: { id: 1001, amount: 4200 },
  json: true
});

await kafka.createConsumer({
  name: 'order-created-consumer',
  groupId: 'order-group',
  topics: ['order.created'],
  autoStart: true,
  handler: async (payload, ctx) => {
    const logger = getLogger('my-module');
    logger.info({ payload, topic: ctx.topic }, 'message received');
  }
});

await kafka.registerModuleConsumers({
  handlers: {
    'order-created': {
      handler: async (payload, ctx) => {
        const logger = getLogger('my-module');
        logger.info({ payload, topic: ctx.topic }, 'message received');
      },
      consumer: {
        groupId: 'order-group',
        topics: ['order.created'],
        autoStart: true,
        parseJson: true
      }
    }
  }
});
```

### Интерцепторы

Основной hook: `kafkaInterceptors`.

Дополнительно:

- `kafkaProducerInterceptors`
- `kafkaConsumerInterceptors`
- `kafkaConsumers`

Пример:

```js
import { api } from '@nfjs/core';

api.addHook('kafkaInterceptors', (registry) => {
  registry.addProducerInterceptor({
    name: 'trace-headers',
    beforeSend(ctx) {
      ctx.request.messages = ctx.request.messages.map((m) => ({
        ...m,
        headers: {
          ...(m.headers || {}),
          'x-trace-id': 'trace-id-placeholder'
        }
      }));
    }
  });

  registry.addConsumerInterceptor({
    name: 'consume-metrics',
    afterHandle(ctx) {
      return ctx;
    }
  });
});

api.addHook('kafkaConsumers', (registry) => {
  registry.addHandlers({
    'order-created': async (payload, ctx) => {
      // ...
    }
  });

  registry.addConsumers([
    {
      name: 'order-created-consumer',
      enabled: true,
      handler: 'order-created',
      groupId: 'order-group',
      topics: ['order.created'],
      autoStart: true
    }
  ], { failFast: true });
});
```

### Управление группой консьюмеров

```js
import { getKafka } from '@nfjs/kafka';

const kafka = getKafka();

await kafka.pauseGroup('order-group');
// ... техническая пауза
await kafka.resumeGroup('order-group');

// или полный перезапуск running-консьюмеров группы
await kafka.restartGroup('order-group');
```

## English

Kafka infrastructure module for `nfjs`.

### Features

- singleton API `getKafka()` (`KafkaManager`);
- Producer API:
  - `createProducer(name, options)`
  - `getProducer(name)`
  - `send(params)`
- Consumer API:
  - `createConsumer(options)`
  - `registerConsumerHandler(name, handler, options)`
  - `registerConsumerHandlers(handlers, options)`
  - `registerConsumers(definitions, options)`
  - `registerModuleConsumers({ handlers, consumers, overrideHandlers, failFast })`
  - `getConsumer(name)`
  - `removeConsumer(name)`
  - `getConsumersByGroup(groupId)`
  - `pauseGroup(groupId, options)`
  - `resumeGroup(groupId, options)`
  - `restartGroup(groupId, options)`
- Producer/consumer pipeline interceptors;
- Hook-based interceptor registration for extension modules.

### Configuration (`config.json`)

```json
{
  "@nfjs/kafka": {
    "client": {
      "clientId": "nfjs-demo",
      "brokers": ["localhost:9092"]
    },
    "autoCreateTopics": true,
    "autoCreateTopicsFailFast": false,
    "topicDefaults": {
      "numPartitions": 1,
      "replicationFactor": 1
    },
    "topics": [
      { "topic": "main.test" }
    ],
    "producers": {
      "default": {
        "allowAutoTopicCreation": true
      }
    },
    "consumers": {
      "default": {
        "parseJson": true,
        "subscribe": {
          "fromBeginning": false
        },
        "run": {
          "autoCommit": true
        }
      }
    },
    "autoShutdown": true
  }
}
```

With `autoCreateTopics: true`, the module ensures missing topics from `topics`, and also topics used in `createConsumer(...)` and `send(...)`.
If `autoCreateTopicsFailFast: true`, topic creation errors fail initialization.

### Basic usage

```js
import { getKafka } from '@nfjs/kafka';
import { getLogger } from '@nfjs/logger';

const kafka = getKafka();

await kafka.send({
  topic: 'order.created',
  value: { id: 1001, amount: 4200 },
  json: true
});

await kafka.createConsumer({
  name: 'order-created-consumer',
  groupId: 'order-group',
  topics: ['order.created'],
  autoStart: true,
  handler: async (payload, ctx) => {
    const logger = getLogger('my-module');
    logger.info({ payload, topic: ctx.topic }, 'message received');
  }
});

await kafka.registerModuleConsumers({
  handlers: {
    'order-created': {
      handler: async (payload, ctx) => {
        const logger = getLogger('my-module');
        logger.info({ payload, topic: ctx.topic }, 'message received');
      },
      consumer: {
        groupId: 'order-group',
        topics: ['order.created'],
        autoStart: true,
        parseJson: true
      }
    }
  }
});
```

### Interceptors

Primary hook: `kafkaInterceptors`.

Optional aliases:

- `kafkaProducerInterceptors`
- `kafkaConsumerInterceptors`
- `kafkaConsumers`

Example:

```js
import { api } from '@nfjs/core';

api.addHook('kafkaInterceptors', (registry) => {
  registry.addProducerInterceptor({
    name: 'trace-headers',
    beforeSend(ctx) {
      ctx.request.messages = ctx.request.messages.map((m) => ({
        ...m,
        headers: {
          ...(m.headers || {}),
          'x-trace-id': 'trace-id-placeholder'
        }
      }));
    }
  });

  registry.addConsumerInterceptor({
    name: 'consume-metrics',
    afterHandle(ctx) {
      return ctx;
    }
  });
});

api.addHook('kafkaConsumers', (registry) => {
  registry.addHandlers({
    'order-created': async (payload, ctx) => {
      // ...
    }
  });

  registry.addConsumers([
    {
      name: 'order-created-consumer',
      enabled: true,
      handler: 'order-created',
      groupId: 'order-group',
      topics: ['order.created'],
      autoStart: true
    }
  ], { failFast: true });
});
```

### Consumer group control

```js
import { getKafka } from '@nfjs/kafka';

const kafka = getKafka();

await kafka.pauseGroup('order-group');
// ... maintenance window
await kafka.resumeGroup('order-group');

// or full restart of running consumers in the group
await kafka.restartGroup('order-group');
```
