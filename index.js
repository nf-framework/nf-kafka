/**
 * Публичная runtime-точка входа `@nfjs/kafka`.
 *
 * `getKafka` предназначен для обычного NFJS-приложения. Классы экспортируются для
 * прямой интеграции, изолированных тестов и расширенного управления lifecycle.
 * `KafkaJS` реэкспортирует vendor constants и error helpers без прямой зависимости
 * прикладного модуля от пакета Confluent. Type-only модели доступны отдельным
 * subpath `@nfjs/kafka/models`.
 */
import { KafkaManager, KafkaProducer, KafkaConsumer } from './src/manager.js';
import { initKafka, getKafka } from './src/runtime.js';
import { KafkaJS } from '@confluentinc/kafka-javascript';

export {
  KafkaJS,
  KafkaManager,
  KafkaProducer,
  KafkaConsumer,
  initKafka,
  getKafka
};
