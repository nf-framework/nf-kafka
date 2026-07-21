/**
 * Публичная runtime-точка входа `@nfjs/kafka`.
 *
 * `getKafka` предназначен для обычного NFJS-приложения. Классы экспортируются для
 * прямой интеграции, изолированных тестов и расширенного управления lifecycle.
 * Type-only модели доступны отдельным subpath `@nfjs/kafka/models`.
 */
import { KafkaManager, KafkaProducer, KafkaConsumer } from './src/manager.js';
import { getKafka } from './src/runtime.js';

export {
  KafkaManager,
  KafkaProducer,
  KafkaConsumer,
  getKafka
};
