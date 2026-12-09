import { KafkaManager } from './manager.js';

/** @type {KafkaManager|null} Текущий экземпляр после успешной инициализации. */
let kafka = null;
/** @type {Promise<void>|undefined} */
let initialization;

/**
 * Подготавливает общий менеджер Kafka по вызову приложения.
 * @param {import('./models/config.js').KafkaManagerOptions} options Конфигурация, логгер и hooks приложения.
 */
function initKafka(options) {
  if (!initialization) {
    const instance = new KafkaManager(options);
    initialization = instance.init().then(() => {
      kafka = instance;
    }).catch(error => {
      initialization = undefined;
      throw error;
    });
  }
  return initialization;
}

/**
 * Возвращает инициализированный singleton `KafkaManager`.
 *
 * @returns {KafkaManager} Экземпляр, созданный через `initKafka`.
 * @throws {Error} Если приложение ещё не инициализировало Kafka.
 */
function getKafka() {
  if (!kafka) {
    throw new Error('@nfjs/kafka is not initialized');
  }
  return kafka;
}

export {
  initKafka,
  getKafka
};
