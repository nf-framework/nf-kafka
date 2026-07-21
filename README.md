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

У конфигурации модуля нет поля `enabled`. Для отключения добавьте `@nfjs/kafka`
в `@nfjs/core.modules.disabled`. Поле `enabled` внутри декларации consumer-а
управляет только этим consumer-ом.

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

### JSDoc-модели и language services

Пакет содержит отдельную type-only точку входа `@nfjs/kafka/models`. Модели не
создают runtime-объектов и используются TypeScript language service в VSCode, Zed
и других редакторах с поддержкой JSDoc.

```js
/** @typedef {import('@nfjs/kafka/models').KafkaModuleConfig} KafkaModuleConfig */
/** @typedef {import('@nfjs/kafka/models').KafkaConsumerMessageContext} KafkaConsumerMessageContext */
/** @typedef {import('@nfjs/kafka/models').KafkaSendParams} KafkaSendParams */
```

Публичные классы и методы уже ссылаются на эти модели, поэтому подсказки работают
без ручного импорта типов в прикладном коде. Для проверки исходников самого пакета
используется `jsconfig.json` с `allowJs`, `checkJs`, строгим режимом и NodeNext.

Основные группы моделей:

• конфигурация клиента, producer, consumer, Admin API и topic defaults;

• параметры и результаты отправки сообщений;

• consumer handlers, массовая/module registration и управление группами;

• producer/consumer interceptor contexts, hooks, filters и registry;

• входные, нормализованные и результирующие модели управления топиками.

Внутренняя реализация `KafkaManager` разделена по ответственности: hooks и
interceptors, topics и Admin API, producer API, consumer registry и lifecycle.
Публичная точка входа и имена методов при этом не меняются.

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

The module configuration has no `enabled` field. To disable the module, add
`@nfjs/kafka` to `@nfjs/core.modules.disabled`. An `enabled` field inside a
consumer declaration controls that consumer only.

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
