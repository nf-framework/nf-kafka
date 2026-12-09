import { KafkaLifecycleManager } from './manager/lifecycle.js';
import { KafkaProducer } from './producer.js';
import { KafkaConsumer } from './consumer.js';

/**
 * Центральный публичный API модуля `@nfjs/kafka`.
 *
 * Менеджер владеет одним Confluent KafkaJS-compatible client, ленивым Admin client, именованными
 * producer/consumer-каналами, реестрами handlers и interceptors. Все методы
 * унаследованы от внутренних слоёв по ответственности; такая организация не
 * меняет публичные имена, аргументы, результаты, ошибки и порядок lifecycle.
 *
 * Приложение может создать общий экземпляр через `initKafka()` и получить его через `getKafka()`. Прямой
 * конструктор остаётся публичным для изолированной интеграции и тестов.
 *
 * @extends {KafkaLifecycleManager}
 */
class KafkaManager extends KafkaLifecycleManager {}

export {
  KafkaManager,
  KafkaProducer,
  KafkaConsumer
};
