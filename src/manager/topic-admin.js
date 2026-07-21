import { KafkaHooksInterceptorsManager } from './hooks-interceptors.js';
import { normalizeBrokers } from '../utils.js';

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

    await this.admin.disconnect();
    this.adminConnected = false;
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
        waitForLeaders: true,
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
   * Строит строгий KafkaJS client config из NFJS-конфигурации.
   *
   * Поддерживаются корневые алиасы `brokers` и `clientId`; остальные параметры
   * KafkaJS читаются только из `client`. Если `logCreator` не передан, подключается
   * адаптер NFJS logger.
   *
   * @returns {import('kafkajs').KafkaConfig} Нормализованная конфигурация KafkaJS.
   */
  _buildClientConfig() {
    const client = this.config?.client || {};
    const brokers = normalizeBrokers(client.brokers || this.config?.brokers);

    /** @type {import('kafkajs').KafkaConfig} */
    const result = {
      clientId: client.clientId || this.config?.clientId || 'nfjs',
      brokers
    };

    if (client.ssl !== undefined) result.ssl = client.ssl;
    if (client.sasl !== undefined) result.sasl = client.sasl;
    if (client.connectionTimeout !== undefined) result.connectionTimeout = client.connectionTimeout;
    if (client.authenticationTimeout !== undefined) result.authenticationTimeout = client.authenticationTimeout;
    if (client.reauthenticationThreshold !== undefined) result.reauthenticationThreshold = client.reauthenticationThreshold;
    if (client.requestTimeout !== undefined) result.requestTimeout = client.requestTimeout;
    if (client.enforceRequestTimeout !== undefined) result.enforceRequestTimeout = client.enforceRequestTimeout;
    if (client.retry !== undefined) result.retry = client.retry;
    if (client.socketFactory !== undefined) result.socketFactory = client.socketFactory;
    if (client.logLevel !== undefined) result.logLevel = client.logLevel;
    if (client.logCreator !== undefined) result.logCreator = client.logCreator;

    if (result.logCreator === undefined) {
      result.logCreator = this._createKafkaJsLogCreator();
    }

    return result;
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
   * @returns {Promise<import('kafkajs').Admin>} Подключённый Admin client.
   */
  async _getAdmin() {
    const kafka = this._getRequiredClient();

    if (!this.admin) {
      this.admin = kafka.admin(this.config?.admin || {});
    }
    if (!this.adminConnected) {
      await this.admin.connect();
      this.adminConnected = true;
      this._log('debug', '[nf-kafka] admin connected');
    }

    return this.admin;
  }
}

export {
  KafkaTopicAdminManager
};
