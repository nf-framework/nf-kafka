/**
 * @typedef {import('../models/config.js').KafkaManagerOptions} KafkaManagerOptions
 * @typedef {import('../models/common.js').KafkaLogLevel} KafkaLogLevel
 * @typedef {import('../models/common.js').KafkaLogger} KafkaLogger
 * @typedef {import('../models/common.js').KafkaHookApi} KafkaHookApi
 * @typedef {import('../models/consumer.js').KafkaConsumerDefinition} KafkaConsumerDefinition
 * @typedef {import('../models/consumer.js').KafkaConsumerHandler} KafkaConsumerHandler
 * @typedef {import('../models/interceptor.js').KafkaProducerInterceptorEntry} KafkaProducerInterceptorEntry
 * @typedef {import('../models/interceptor.js').KafkaConsumerInterceptorEntry} KafkaConsumerInterceptorEntry
 */

/**
 * Базовое состояние Kafka-менеджера.
 *
 * Класс не экспортируется из пакета и служит фундаментом внутренних слоёв
 * `KafkaManager`. Здесь сосредоточены только зависимости, runtime-состояние,
 * строгая проверка наличия Kafka client и единая запись в NFJS-логгер.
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

    /** Инициализированы ли client, hooks, topics и lifecycle listeners. */
    this.initialized = false;
    /** @type {import('@confluentinc/kafka-javascript').KafkaJS.Kafka|null} Низкоуровневый Confluent KafkaJS-compatible client либо `null` в пассивном режиме. */
    this.kafka = null;
    /** @type {import('@confluentinc/kafka-javascript').KafkaJS.Admin|null} Лениво создаваемый Confluent Admin client. */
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
    /** @type {KafkaConsumerDefinition[]} Отложенные декларации из hook `kafkaConsumers`. */
    this.hookConsumers = [];
    /** Требовал ли хотя бы один hook fail-fast запуска деклараций. */
    this.hookConsumersFailFast = false;

    /** @type {KafkaProducerInterceptorEntry[]} Упорядоченный producer pipeline. */
    this.producerInterceptors = [];
    /** @type {KafkaConsumerInterceptorEntry[]} Упорядоченный consumer pipeline. */
    this.consumerInterceptors = [];
    /** Следующий локальный идентификатор интерцептора. */
    this.interceptorId = 1;
    /** @type {Set<string>} Имена топиков, уже проверенные текущим менеджером. */
    this.ensuredTopics = new Set();

    /** Установлены ли обработчики `SIGINT` и `SIGTERM`. */
    this.processListenersAttached = false;
  }

  /**
   * Инициализирует полный менеджер.
   *
   * Реализация находится в финальном lifecycle-слое. Базовая декларация нужна
   * внутренним слоям producer/consumer для строгого описания вызова до того, как
   * цепочка наследования завершена публичным `KafkaManager`.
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
   * Проверяет наличие KafkaJS client, сохраняя исходный void-контракт метода.
   *
   * @returns {void} Успешная проверка не создаёт отдельного результата.
   * @throws {Error} Если bootstrap brokers не настроены.
   */
  _assertClient() {
    this._getRequiredClient();
  }

  /**
   * Возвращает client после проверки и даёт language service точный non-null тип.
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
