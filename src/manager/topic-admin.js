import { KafkaHooksInterceptorsManager } from './hooks-interceptors.js';
import { mergeKafkaClientConfig, validateKafkaBrokers } from '../utils.js';

/** KafkaJS-совместимые common keys, которые Confluent требует помещать в `kafkaJS`. */
const COMMON_KAFKA_JS_KEYS = [
  'brokers',
  'clientId',
  'ssl',
  'sasl',
  'connectionTimeout',
  'authenticationTimeout',
  'requestTimeout',
  'enforceRequestTimeout',
  'retry',
  'socketFactory',
  'reauthenticationThreshold',
  'logLevel',
  'logger',
  'logCreator'
];

/**
 * @typedef {import('../models/topic.js').KafkaTopicsInput} KafkaTopicsInput
 * @typedef {import('../models/topic.js').KafkaTopicInput} KafkaTopicInput
 * @typedef {import('../models/topic.js').KafkaTopicDefinitionInput} KafkaTopicDefinitionInput
 * @typedef {import('../models/topic.js').KafkaNormalizedTopicDefinition} KafkaNormalizedTopicDefinition
 * @typedef {import('../models/topic.js').KafkaEnsureTopicsOptions} KafkaEnsureTopicsOptions
 * @typedef {import('../models/topic.js').KafkaEnsureTopicsResult} KafkaEnsureTopicsResult
 */

/**
 * Внутренний слой Kafka client config, Admin API и управления топиками.
 */
class KafkaTopicAdminManager extends KafkaHooksInterceptorsManager {
  /**
   * Отключает лениво созданный Admin client.
   *
   * Вызов безопасен до первого обращения к Admin API и после повторного закрытия.
   * Сам объект сохраняется и может быть снова подключён последующим `ensureTopics`.
   *
   * @returns {Promise<void>} Завершается после отключения admin client-а либо немедленно, если он не создавался.
   */
  async disconnectAdmin() {
    if (!this.admin || !this.adminConnected) {
      return;
    }

    const admin = this.admin;
    try {
      await admin.disconnect();
    } finally {
      this.admin = null;
      this.adminConnected = false;
    }
  }

  /**
   * Проверяет существование топиков и создаёт отсутствующие.
   *
   * Метод работает только при `config.autoCreateTopics === true`. Он использует
   * локальный кэш проверенных имён, если `force` не включён, и один общий Admin
   * client менеджера. Уже существующие и созданные топики возвращаются отдельно.
   *
   * @param {KafkaTopicsInput} topicsInput Одно описание топика либо массив описаний.
   * @param {KafkaEnsureTopicsOptions} [options] Управление кэшем проверки.
   * @returns {Promise<KafkaEnsureTopicsResult>} Итог проверки/создания.
   * @throws {Error} Если Kafka client не настроен или KafkaJS Admin API завершился ошибкой.
   */
  async ensureTopics(topicsInput, options = {}) {
    if (this.config.autoCreateTopics !== true) {
      return {
        created: [],
        existing: [],
        skipped: true
      };
    }

    this._assertClient();

    const normalizedTopics = this._normalizeTopicDefinitions(topicsInput);
    if (normalizedTopics.length === 0) {
      return {
        created: [],
        existing: []
      };
    }

    const force = options?.force === true;
    const topicCandidates = force
      ? normalizedTopics
      : normalizedTopics.filter((topic) => !this.ensuredTopics.has(topic.topic));

    if (topicCandidates.length === 0) {
      return {
        created: [],
        existing: normalizedTopics.map((topic) => topic.topic),
        cached: true
      };
    }

    const admin = await this._getAdmin();
    const existingTopics = new Set(await admin.listTopics());
    const topicsToCreate = topicCandidates
      .filter((topic) => !existingTopics.has(topic.topic))
      .map((topic) => ({
        topic: topic.topic,
        numPartitions: topic.numPartitions,
        replicationFactor: topic.replicationFactor,
        configEntries: topic.configEntries
      }));

    if (topicsToCreate.length > 0) {
      await admin.createTopics({
        topics: topicsToCreate
      });
    }

    for (const topic of topicCandidates) {
      this.ensuredTopics.add(topic.topic);
    }

    const createdSet = new Set(topicsToCreate.map((topic) => topic.topic));
    const created = topicCandidates
      .filter((topic) => createdSet.has(topic.topic))
      .map((topic) => topic.topic);
    const existing = topicCandidates
      .filter((topic) => !createdSet.has(topic.topic))
      .map((topic) => topic.topic);

    this._log('info', '[nf-kafka] topics ensured', {
      created,
      existing
    });

    return {
      created,
      existing
    };
  }

  /**
   * Строит строгую конфигурацию Confluent client из NFJS-конфигурации.
   *
   * KafkaJS-совместимые поля разрешены только в `client.kafkaJS`. Нативные поля
   * `librdkafka`, включая `bootstrap.servers`, остаются снаружи этого блока. Если
   * пользовательский `logger` не передан, подключается адаптер NFJS logger.
   *
   * @returns {import('@confluentinc/kafka-javascript').KafkaJS.CommonConstructorConfig} Нормализованная конфигурация Confluent.
   * @throws {TypeError|Error} Если конфигурация имеет старую или некорректную форму.
   */
  _buildClientConfig() {
    for (const key of ['brokers', 'clientId']) {
      if (Object.prototype.hasOwnProperty.call(this.config || {}, key)) {
        throw new Error(`Kafka module option "${key}" must be moved to "client.kafkaJS.${key}" for @confluentinc/kafka-javascript`);
      }
    }
    const result = mergeKafkaClientConfig(this.config?.client);
    for (const key of COMMON_KAFKA_JS_KEYS) {
      if (Object.prototype.hasOwnProperty.call(result, key)) {
        if (key === 'logCreator') {
          throw new Error('Kafka client option "client.logCreator" is not supported; provide "client.kafkaJS.logger"');
        }
        throw new Error(`Kafka client option "client.${key}" must be moved to "client.kafkaJS.${key}" for @confluentinc/kafka-javascript`);
      }
    }

    const kafkaJS = /** @type {Record<string, unknown>} */ (result.kafkaJS || {});
    if (Object.prototype.hasOwnProperty.call(kafkaJS, 'logCreator')) {
      throw new Error('Kafka client option "client.kafkaJS.logCreator" is not supported; provide "client.kafkaJS.logger"');
    }

    const brokers = validateKafkaBrokers(kafkaJS.brokers);
    if (kafkaJS.brokers !== undefined) {
      kafkaJS.brokers = brokers;
    }
    if (kafkaJS.logger === undefined) {
      kafkaJS.logger = this._createKafkaJsLogger();
      this.usesDefaultKafkaJsLogger = true;
    } else {
      this.usesDefaultKafkaJsLogger = false;
    }
    result.kafkaJS = kafkaJS;

    const nativeBrokers = result['bootstrap.servers'];
    if (nativeBrokers !== undefined && (typeof nativeBrokers !== 'string' || nativeBrokers.trim().length === 0)) {
      throw new TypeError('Kafka client configuration "client[\"bootstrap.servers\"]" must be a non-empty string');
    }

    return /** @type {import('@confluentinc/kafka-javascript').KafkaJS.CommonConstructorConfig} */ (result);
  }

  /**
   * Определяет, содержит ли конфигурация bootstrap brokers.
   *
   * @returns {boolean} `true` для `kafkaJS.brokers` или нативного `bootstrap.servers`.
   */
  _hasConfiguredClient() {
    const kafkaJS = this.clientConfig?.kafkaJS;
    const kafkaJsBrokers = Array.isArray(kafkaJS?.brokers) ? kafkaJS.brokers : [];
    const nativeBrokers = this.clientConfig?.['bootstrap.servers'];
    return kafkaJsBrokers.length > 0
      || (typeof nativeBrokers === 'string' && nativeBrokers.trim().length > 0);
  }

  /**
   * Нормализует и дедуплицирует описания топиков.
   *
   * При повторе имени побеждает последнее описание. Пустые элементы пропускаются,
   * числовые параметры проверяются на положительное целое значение, а config entry
   * приводятся к строкам.
   *
   * @param {KafkaTopicsInput} topicsInput Сырые описания.
   * @returns {KafkaNormalizedTopicDefinition[]} Уникальные нормализованные топики.
   */
  _normalizeTopicDefinitions(topicsInput) {
    const list = Array.isArray(topicsInput) ? topicsInput : [topicsInput];
    const defaults = this.config?.topicDefaults || {};
    const defaultPartitions = Number.isInteger(defaults.numPartitions) && /** @type {number} */ (defaults.numPartitions) > 0
      ? /** @type {number} */ (defaults.numPartitions)
      : 1;
    const defaultReplication = Number.isInteger(defaults.replicationFactor) && /** @type {number} */ (defaults.replicationFactor) > 0
      ? /** @type {number} */ (defaults.replicationFactor)
      : 1;
    const defaultConfigEntries = Array.isArray(defaults.configEntries) ? defaults.configEntries : [];

    /** @type {Map<string, KafkaNormalizedTopicDefinition>} */
    const unique = new Map();

    for (const item of list) {
      if (!item) {
        continue;
      }

      const itemObject = typeof item === 'string'
        ? { topic: item }
        : item;
      const topicName = String(itemObject.topic || itemObject.name || '').trim();
      if (!topicName) {
        continue;
      }

      const numPartitions = Number.isInteger(itemObject.numPartitions) && /** @type {number} */ (itemObject.numPartitions) > 0
        ? /** @type {number} */ (itemObject.numPartitions)
        : defaultPartitions;
      const replicationFactor = Number.isInteger(itemObject.replicationFactor) && /** @type {number} */ (itemObject.replicationFactor) > 0
        ? /** @type {number} */ (itemObject.replicationFactor)
        : defaultReplication;
      const configEntriesSource = Array.isArray(itemObject.configEntries)
        ? itemObject.configEntries
        : defaultConfigEntries;
      const configEntries = configEntriesSource
        .filter((entry) => entry && typeof entry === 'object' && entry.name)
        .map((entry) => ({
          name: String(entry.name),
          value: entry.value === undefined || entry.value === null ? '' : String(entry.value)
        }));

      unique.set(topicName, {
        topic: topicName,
        numPartitions,
        replicationFactor,
        configEntries
      });
    }

    return Array.from(unique.values());
  }

  /**
   * Собирает топики верхнего уровня и именованных consumer из конфигурации.
   *
   * Как и исходный runtime-контракт, consumer topics учитываются здесь только в
   * массивной форме. Локальные `topicDefaults` consumer перекрывают общие значения.
   *
   * @returns {KafkaTopicInput[]} Описания для предварительного `ensureTopics`.
   */
  _collectConfiguredTopics() {
    /** @type {KafkaTopicInput[]} */
    const topics = [];

    if (Array.isArray(this.config?.topics)) {
      topics.push(...this.config.topics);
    }

    const consumers = this.config?.consumers || {};
    for (const [, consumerConfig] of Object.entries(consumers)) {
      if (!consumerConfig || !Array.isArray(consumerConfig.topics)) {
        continue;
      }
      topics.push(...consumerConfig.topics.map((topic) => ({
        topic,
        ...(consumerConfig.topicDefaults || {})
      })));
    }

    return topics;
  }

  /**
   * Выполняет предварительную проверку топиков из конфигурации.
   *
   * Ошибка логируется. Она прерывает `init` только при
   * `autoCreateTopicsFailFast === true`.
   *
   * @returns {Promise<void>} Завершается после проверки и возможного создания настроенных топиков.
   * @throws {unknown} Повторно выбрасывает ошибку проверки топиков при включённом `autoCreateTopicsFailFast`.
   */
  async _ensureConfiguredTopics() {
    if (this.config.autoCreateTopics !== true) {
      return;
    }

    const configuredTopics = this._collectConfiguredTopics();
    if (configuredTopics.length === 0) {
      return;
    }

    try {
      await this.ensureTopics(configuredTopics, { force: true });
    } catch (error) {
      this._log('error', '[nf-kafka] configured topics ensure failed', { error });
      if (this.config.autoCreateTopicsFailFast === true) {
        throw error;
      }
    }
  }

  /**
   * Возвращает подключённый общий KafkaJS Admin client.
   *
   * @returns {Promise<import('@confluentinc/kafka-javascript').KafkaJS.Admin>} Подключённый Admin client.
   */
  async _getAdmin() {
    const kafka = this._getRequiredClient();

    if (!this.admin) {
      const adminConfig = /** @type {import('@confluentinc/kafka-javascript').KafkaJS.AdminConstructorConfig} */ (
        mergeKafkaClientConfig(this.config?.admin)
      );
      if (this.usesDefaultKafkaJsLogger && adminConfig.kafkaJS?.logger === undefined) {
        adminConfig.kafkaJS = {
          ...(adminConfig.kafkaJS || {}),
          logger: this._createKafkaJsLogger()
        };
      }
      this.admin = kafka.admin(adminConfig);
    }
    if (!this.adminConnected) {
      try {
        await this.admin.connect();
        this.adminConnected = true;
      } catch (error) {
        this.admin = null;
        this.adminConnected = false;
        throw error;
      }
      this._log('debug', '[nf-kafka] admin connected');
    }

    return this.admin;
  }
}

export {
  KafkaTopicAdminManager
};
