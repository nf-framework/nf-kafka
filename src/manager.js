import { KafkaLifecycleManager } from './manager/lifecycle.js';
import { KafkaProducer } from './producer.js';
import { KafkaConsumer } from './consumer.js';

/**
 * Менеджер клиентских операций Kafka и ресурсов подключения.
 *
 * Хранит общий клиент Confluent, именованные каналы отправки и потребления,
 * обработчики сообщений и интерцепторы. Admin-клиент создаётся при первой работе с топиками.
 *
 * Для общего экземпляра приложение вызывает `initKafka()` и `getKafka()`.
 *
 * @extends {KafkaLifecycleManager}
 */
class KafkaManager extends KafkaLifecycleManager {}

export {
  KafkaManager,
  KafkaProducer,
  KafkaConsumer
};
