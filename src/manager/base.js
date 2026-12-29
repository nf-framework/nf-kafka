/**
 * @typedef {import('../models/config.js').KafkaManagerOptions} KafkaManagerOptions
 * @typedef {import('../models/common.js').KafkaLogLevel} KafkaLogLevel
 * @typedef {import('../models/common.js').KafkaLogger} KafkaLogger
 * @typedef {import('../models/common.js').KafkaHookApi} KafkaHookApi
 * @typedef {import('../models/consumer.js').KafkaConsumerHandler} KafkaConsumerHandler
 * @typedef {import('../models/interceptor.js').KafkaProducerInterceptorEntry} KafkaProducerInterceptorEntry
 * @typedef {import('../models/interceptor.js').KafkaConsumerInterceptorEntry} KafkaConsumerInterceptorEntry
 */

/**
 * Конфигурация, клиенты и реестры, общие для методов `KafkaManager`.
 */
class KafkaManagerBase {
  /**
   * Создаёт ещё не инициализированный менеджер.
   *
   * Конструктор не подключается к брокерам. Фактический KafkaJS client появляется
   * в `init`; если brokers не настроены, менеджер остаётся в пассивном режиме.
   *
   * @param {KafkaManagerOptions} options Зависимости и конфигурация модуля.
   */
  constructor({ config = {}, logger, api }) {
    /** @type {import('../models/config.js').KafkaModuleConfig} */
    this.config = config || {};
    /** @type {KafkaLogger} */
    this.logger = logger;
    /** @type {KafkaLogger} */
    this.kafkaJsLogger = typeof logger?.scope === 'function'
      ? logger.scope('confluent-kafka')
      : logger;
    /** @type {KafkaHookApi|undefined} */
    this.api = api;

    /** Подготовлена ли конфигурация клиента и завершена ли регистрация интерцепторов из хуков. */
    this.initialized = false;
    /** @type {import('@confluentinc/kafka-javascript').KafkaJS.Kafka|null} Низкоуровневый Confluent KafkaJS-compatible client либо `null` в пассивном режиме. */
    this.kafka = null;
    /** @type {import('@confluentinc/kafka-javascript').KafkaJS.Admin|null} Admin-клиент, создаваемый при первой проверке топиков. */
    this.admin = null;
    /** Подключён ли текущий Admin client. */
    this.adminConnected = false;
    /** @type {import('@confluentinc/kafka-javascript').KafkaJS.CommonConstructorConfig|null} Нормализованная конфигурация Confluent client. */
    this.clientConfig = null;
    /** Использует ли common config автоматически созданный NFJS logger adapter. */
    this.usesDefaultKafkaJsLogger = false;

    /** @type {Map<string, import('../producer.js').KafkaProducer>} Именованные producer-каналы. */
    this.producers = new Map();
    /** @type {Map<string, import('../consumer.js').KafkaConsumer>} Именованные consumer-каналы. */
    this.consumers = new Map();
    /** @type {Map<string, KafkaConsumerHandler>} Реестр прикладных consumer handlers. */
    this.consumerHandlers = new Map();

    /** @type {KafkaProducerInterceptorEntry[]} Упорядоченный producer pipeline. */
    this.producerInterceptors = [];
    /** @type {KafkaConsumerInterceptorEntry[]} Упорядоченный consumer pipeline. */
    this.consumerInterceptors = [];
    /** Следующий локальный идентификатор интерцептора. */
    this.interceptorId = 1;
    /** @type {Set<string>} Имена топиков, уже проверенные текущим менеджером. */
    this.ensuredTopics = new Set();
  }

  /**
   * Точка инициализации, которую реализует `KafkaLifecycleManager`.
   *
   * @abstract
   * @returns {Promise<void>} Завершается после инициализации конкретного lifecycle-слоя.
   * @throws {Error} Базовая заглушка всегда сообщает, что lifecycle-слой ещё не подключён.
   */
  async init() {
    throw new Error('KafkaManager lifecycle layer is not initialized');
  }

  /**
   * Возвращает настроенный KafkaJS client.
   *
   * @returns {import('@confluentinc/kafka-javascript').KafkaJS.Kafka} Активный client.
   * @throws {Error} Если brokers не заданы и менеджер работает в пассивном режиме.
   */
  getClient() {
    return this._getRequiredClient();
  }

  /**
   * Проверяет, что клиент настроен и готов к созданию каналов.
   *
   * @returns {void} Успешная проверка не создаёт отдельного результата.
   * @throws {Error} Если bootstrap brokers не настроены.
   */
  _assertClient() {
    this._getRequiredClient();
  }

  /**
   * Получает настроенный клиент. Требуется перед созданием producer, consumer или Admin-клиента.
   *
   * @returns {import('@confluentinc/kafka-javascript').KafkaJS.Kafka} Настроенный Confluent client.
   * @throws {Error} Если менеджер находится в пассивном режиме.
   */
  _getRequiredClient() {
    if (!this.kafka) {
      throw new Error('Kafka client is not configured. Provide @nfjs/kafka.client.kafkaJS.brokers or @nfjs/kafka.client["bootstrap.servers"]');
    }
    return this.kafka;
  }

  /**
   * Передаёт структурированное сообщение базовому NFJS-логгеру.
   *
   * @param {KafkaLogLevel} level Уровень сообщения.
   * @param {string} message Текст сообщения.
   * @param {unknown} [meta] Необязательные структурированные метаданные.
   * @returns {void} Результат внешнего логгера не используется менеджером.
   */
  _log(level, message, meta = undefined) {
    this.logger.log(level, message, meta);
  }
}

export {
  KafkaManagerBase
};
