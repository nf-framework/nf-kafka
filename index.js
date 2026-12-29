/**
 * Серверная точка входа `@nfjs/kafka`.
 *
 * Приложение вызывает `initKafka()` и получает общий менеджер через `getKafka()`.
 * Классы доступны для прямого создания экземпляров. `KafkaJS` предоставляет
 * константы и классы ошибок Confluent. Модели JSDoc доступны через `@nfjs/kafka/models`.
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
