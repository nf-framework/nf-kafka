# @nfjs/kafka

## Русский

Kafka-инфраструктурный модуль для NFJS на базе KafkaJS-compatible API пакета
[`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript).
Клиент использует `librdkafka`, сохраняя прикладной API `KafkaManager`.

### Возможности

• singleton `getKafka()` с экземпляром `KafkaManager`;

• именованные producer и consumer;

• JSON-сериализация и разбор сообщений;

• декларативная регистрация consumer через NFJS hooks;

• producer/consumer interceptors;

• создание топиков через Admin API;

• пауза, возобновление и перезапуск локальных consumer одной Kafka group;

• корректное пересоздание одноразовых Confluent clients после `disconnect()`.

### Установка

```bash
npm install @nfjs/kafka
```

Модуль напрямую зависит от `@confluentinc/kafka-javascript`. Пакет устанавливает
готовую нативную сборку `librdkafka` для поддерживаемых Node.js и платформ. Текущие
требования перечислены в
[официальном README Confluent](https://github.com/confluentinc/confluent-kafka-javascript#requirements).

### Конфигурация

KafkaJS-совместимые параметры всегда находятся в блоке `kafkaJS`. Нативные
параметры `librdkafka` находятся рядом с ним на верхнем уровне соответствующего
client config.

```json
{
  "@nfjs/kafka": {
    "client": {
      "kafkaJS": {
        "clientId": "nfjs-demo",
        "brokers": ["localhost:9092"],
        "requestTimeout": 30000
      },
      "socket.keepalive.enable": true
    },
    "admin": {},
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
        "kafkaJS": {
          "allowAutoTopicCreation": true,
          "acks": -1,
          "compression": "none",
          "timeout": 30000
        },
        "linger.ms": 0
      }
    },
    "consumers": {
      "default": {
        "parseJson": true,
        "consumer": {
          "kafkaJS": {
            "fromBeginning": false,
            "autoCommit": true,
            "autoCommitInterval": 5000
          }
        },
        "subscribe": {
          "replace": true
        },
        "run": {
          "partitionsConsumedConcurrently": 1
        }
      }
    },
    "autoShutdown": true
  }
}
```

Bootstrap brokers можно задать нативно:

```json
{
  "@nfjs/kafka": {
    "client": {
      "bootstrap.servers": "kafka-1:9092,kafka-2:9092",
      "client.id": "nfjs-demo"
    }
  }
}
```

Без `client.kafkaJS.brokers` и `client["bootstrap.servers"]` менеджер запускается
в пассивном режиме. Hooks и registries доступны, но попытка создать Kafka resource
завершается явной ошибкой.

`autoCreateTopics: true` включает проверку топиков из `topics`, `createConsumer(...)`
и `send(...)`. `autoCreateTopicsFailFast: true` прерывает инициализацию при ошибке
предварительного создания.

У конфигурации модуля нет поля `enabled`. Для отключения добавьте `@nfjs/kafka` в
`@nfjs/core.modules.disabled`. Поле `enabled` внутри consumer declaration управляет
только этой декларацией.

### Producer

```js
import { getKafka } from '@nfjs/kafka';

const kafka = getKafka();

await kafka.send({
  topic: 'order.created',
  key: 'order-1001',
  value: { id: 1001, amount: 4200 },
  headers: {
    'x-source': 'orders'
  }
});

const auditProducer = await kafka.createProducer('audit', {
  producer: {
    kafkaJS: {
      acks: -1,
      compression: 'gzip'
    },
    'linger.ms': 0
  }
});

await auditProducer.sendJSON({
  topic: 'audit.event',
  value: { action: 'order-created', orderId: 1001 }
});
```

`acks`, `compression` и `timeout` задаются в `producer.kafkaJS` при создании
producer. Передача этих полей в `send(...)` отклоняется с путём миграции.

`KafkaManager.send(...)` возвращает promise отправки. При последовательном
`await` для каждого сообщения Confluent рекомендует установить нативный
`"linger.ms": 0`. Для batching можно запускать несколько отправок до ожидания их
promises.

### Consumer

```js
import { getKafka } from '@nfjs/kafka';
import { getLogger } from '@nfjs/logger';

const kafka = getKafka();
const logger = getLogger('orders');

await kafka.createConsumer({
  name: 'order-created-consumer',
  groupId: 'orders',
  topics: ['order.created'],
  consumer: {
    kafkaJS: {
      fromBeginning: false,
      autoCommit: true,
      autoCommitInterval: 5000
    }
  },
  subscribe: {
    replace: true
  },
  run: {
    partitionsConsumedConcurrently: 2
  },
  autoStart: true,
  handler: async (payload, context) => {
    logger.info({
      payload,
      topic: context.topic,
      partition: context.partition
    }, 'message received');
  }
});
```

`groupId` остаётся верхним полем API модуля. Менеджер помещает его в
`consumer.kafkaJS.groupId` перед созданием низкоуровневого client. Его также можно
задать напрямую внутри `consumer.kafkaJS`.

`fromBeginning`, `autoCommit` и `autoCommitInterval` задаются в
`consumer.kafkaJS`. `subscribe.fromBeginning`, `run.autoCommit` и
`run.autoCommitInterval` отклоняются. `autoCommitThreshold` Confluent не
поддерживает.

Heartbeat выполняется `librdkafka` автоматически. Совместимая `context.heartbeat`
остаётся доступной пользовательскому handler.

### Регистрация consumer модуля

```js
import { getKafka } from '@nfjs/kafka';

const kafka = getKafka();

await kafka.registerModuleConsumers({
  handlers: {
    'order-created': {
      handler: async (payload, context) => {
        // обработка сообщения
      },
      consumer: {
        groupId: 'orders',
        topics: ['order.created'],
        consumer: {
          kafkaJS: {
            fromBeginning: false,
            autoCommit: true
          }
        },
        autoStart: true,
        parseJson: true
      }
    }
  },
  failFast: true
});
```

### Hooks и interceptors

Доступны hooks `kafkaInterceptors`, `kafkaProducerInterceptors`,
`kafkaConsumerInterceptors` и `kafkaConsumers`.

```js
import { api } from '@nfjs/core';

api.addHook('kafkaInterceptors', (_manager, registry) => {
  registry.addProducerInterceptor({
    name: 'trace-headers',
    beforeSend(context) {
      context.request.messages = context.request.messages.map((message) => ({
        ...message,
        headers: {
          ...(message.headers || {}),
          'x-trace-id': 'trace-id-placeholder'
        }
      }));
    }
  });

  registry.addConsumerInterceptor({
    name: 'consume-metrics',
    afterHandle(context) {
      return context;
    }
  });
});

api.addHook('kafkaConsumers', (_manager, registry) => {
  registry.addHandler('order-created', async (payload, context) => {
    // обработка сообщения
  });

  registry.addConsumer({
    name: 'order-created-consumer',
    handler: 'order-created',
    groupId: 'orders',
    topics: ['order.created'],
    consumer: {
      kafkaJS: {
        autoCommit: true
      }
    },
    autoStart: true
  }, { failFast: true });
});
```

### Lifecycle consumer

Confluent KafkaJS-compatible API не реализует `consumer.stop()`. Поэтому
`KafkaConsumer.stop()` внутри модуля выполняет полный `disconnect()`. Следующий
`start()` или `restart()` создаёт новый низкоуровневый consumer, подключается и
восстанавливает подписку.

```js
const consumer = kafka.getConsumer('order-created-consumer');

await consumer.stop();
await consumer.start();

await kafka.pauseGroup('orders');
await kafka.resumeGroup('orders');
await kafka.restartGroup('orders');
```

`pause()` и `resume()` вызываются после присоединения consumer к group. Внутри
`eachMessage`/`eachBatch` это условие уже выполнено.

`KafkaManager.close()` последовательно отключает consumer, producer и Admin.
Producer и consumer object у Confluent одноразовые относительно `connect()`, поэтому
сохранённые обёртки модуля пересоздают низкоуровневый client при следующем запуске.

### Обработка ошибок

Проверяйте `error.code`, а не имя класса ошибки:

```js
import { KafkaJS } from '@nfjs/kafka';

try {
  await kafka.send({
    topic: 'order.created',
    value: { id: 1001 }
  });
} catch (error) {
  if (!KafkaJS.isKafkaJSError(error)) {
    throw error;
  }
  if (error.code === KafkaJS.ErrorCodes.ERR__QUEUE_FULL) {
    // локальная очередь producer заполнена
  }
  throw error;
}
```

Для `KafkaJSAggregateError` проверяйте коды отдельных ошибок в `error.errors`.

### Миграция с KafkaJS-реализации модуля

Изменения соответствуют
[официальному гайду Confluent](https://github.com/confluentinc/confluent-kafka-javascript/blob/master/MIGRATION.md#kafkajs).

| Было | Стало |
| --- | --- |
| dependency `kafkajs` | `@confluentinc/kafka-javascript` |
| `brokers`, `clientId`, `client.brokers`, `client.clientId` | `client.kafkaJS.brokers`, `client.kafkaJS.clientId` |
| `producers.<name>.acks` | `producers.<name>.kafkaJS.acks` |
| `send({ acks, compression, timeout })` | параметры в `producer.kafkaJS` |
| `subscribe.fromBeginning` | `consumer.kafkaJS.fromBeginning` |
| `run.autoCommit`, `run.autoCommitInterval` | `consumer.kafkaJS.autoCommit`, `consumer.kafkaJS.autoCommitInterval` |
| `run.autoCommitThreshold` | удалить, не поддерживается |
| `consumer.stop()` | disconnect и пересоздание client при следующем start |
| `client.logCreator` | `client.kafkaJS.logger`; NFJS adapter ставится автоматически |
| `Admin.createTopics({ waitForLeaders })` | параметр удалён как неподдерживаемый |
| проверки `error.name`/`instanceof` | проверки `error.code` |

Смешанная старая и новая конфигурация не нормализуется автоматически. Модуль
возвращает явную ошибку с целевым путём параметра.

### JSDoc-модели

Type-only subpath `@nfjs/kafka/models` экспортирует конфигурацию, параметры и
результаты публичного API:

```js
/** @typedef {import('@nfjs/kafka/models').KafkaModuleConfig} KafkaModuleConfig */
/** @typedef {import('@nfjs/kafka/models').KafkaConsumerMessageContext} KafkaConsumerMessageContext */
/** @typedef {import('@nfjs/kafka/models').KafkaSendParams} KafkaSendParams */
```

Проверка JavaScript-типов пакета:

```bash
npx tsc -p jsconfig.json
```

Тесты:

```bash
npm test
```

## English

Kafka infrastructure module for NFJS, backed by the KafkaJS-compatible API of
[`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript)
and `librdkafka`.

### Configuration

KafkaJS-compatible settings belong in `kafkaJS`; native `librdkafka` settings stay
next to that block:

```json
{
  "@nfjs/kafka": {
    "client": {
      "kafkaJS": {
        "clientId": "nfjs-demo",
        "brokers": ["localhost:9092"]
      },
      "socket.keepalive.enable": true
    },
    "producers": {
      "default": {
        "kafkaJS": {
          "acks": -1,
          "compression": "none",
          "timeout": 30000
        },
        "linger.ms": 0
      }
    },
    "consumers": {
      "default": {
        "consumer": {
          "kafkaJS": {
            "fromBeginning": false,
            "autoCommit": true,
            "autoCommitInterval": 5000
          }
        },
        "subscribe": {
          "replace": true
        },
        "run": {
          "partitionsConsumedConcurrently": 1
        }
      }
    }
  }
}
```

Native bootstrap configuration is also accepted through
`client["bootstrap.servers"]`. Without either form the manager initializes in
passive mode.

### Producer and consumer

```js
import { getKafka } from '@nfjs/kafka';

const kafka = getKafka();

await kafka.send({
  topic: 'order.created',
  value: { id: 1001 }
});

await kafka.createConsumer({
  name: 'order-created-consumer',
  groupId: 'orders',
  topics: ['order.created'],
  consumer: {
    kafkaJS: {
      fromBeginning: false,
      autoCommit: true
    }
  },
  autoStart: true,
  handler: async (payload, context) => {
    // handle message
  }
});
```

Set `acks`, `compression`, and `timeout` in `producer.kafkaJS`, not per `send()`.
Set `fromBeginning`, `autoCommit`, and `autoCommitInterval` in
`consumer.kafkaJS`, not in `subscribe` or `run`. `autoCommitThreshold` is not
supported.

`KafkaConsumer.stop()` disconnects the Confluent consumer because its compatible
API does not implement `consumer.stop()`. The NFJS wrapper creates a new underlying
client on the next `start()` or `restart()`.

For the full migration matrix, lifecycle details, hook examples, error handling,
and type entry points, see the Russian section above and the
[official Confluent migration guide](https://github.com/confluentinc/confluent-kafka-javascript/blob/master/MIGRATION.md#kafkajs).
