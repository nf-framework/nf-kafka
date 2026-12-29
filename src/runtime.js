import { KafkaManager } from './manager.js';

/** @type {KafkaManager | null} Менеджер, доступный после успешного initKafka(). */
let kafka = null;
/** @type {Promise<void> | undefined} Общий промис инициализации. Сбрасывается при ошибке. */
let initialization;

/**
 * Подготавливает общий менеджер Kafka. Параллельные вызовы используют одну попытку,
 * а после ошибки новый вызов может повторить инициализацию.
 *
 * @param {import('./models/config.js').KafkaManagerOptions} options Конфигурация клиента, логгер и API хуков NFJS.
 * @returns {Promise<void>} Завершается после подготовки клиента и регистрации интерцепторов.
 * @throws {Error} Ошибка создания менеджера, конфигурации клиента или регистрации интерцепторов.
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
 * Возвращает общий менеджер после успешного вызова `initKafka()`.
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
