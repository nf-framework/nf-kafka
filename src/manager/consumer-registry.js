import { KafkaProducerApiManager } from './producer-api.js';
import { KafkaConsumer } from '../consumer.js';
import { mergeKafkaClientConfig, normalizeHeaders, normalizeStringArray } from '../utils.js';

/**
 * @typedef {import('../models/consumer.js').KafkaConsumerHandler} KafkaConsumerHandler
 * @typedef {import('../models/consumer.js').KafkaConsumerHandlersInput} KafkaConsumerHandlersInput
 * @typedef {import('../models/consumer.js').KafkaRegisterHandlerOptions} KafkaRegisterHandlerOptions
 * @typedef {import('../models/consumer.js').KafkaConsumerDefinition} KafkaConsumerDefinition
 * @typedef {import('../models/consumer.js').KafkaRegisterConsumersOptions} KafkaRegisterConsumersOptions
 * @typedef {import('../models/consumer.js').KafkaConsumerRegistrationResult} KafkaConsumerRegistrationResult
 * @typedef {import('../models/consumer.js').KafkaModuleConsumersRegistration} KafkaModuleConsumersRegistration
 * @typedef {import('../models/consumer.js').KafkaModuleHandlers} KafkaModuleHandlers
 * @typedef {import('../models/consumer.js').KafkaCreateConsumerOptions} KafkaCreateConsumerOptions
 * @typedef {import('../models/consumer.js').KafkaGroupPauseResumeOptions} KafkaGroupPauseResumeOptions
 * @typedef {import('../models/consumer.js').KafkaGroupRestartOptions} KafkaGroupRestartOptions
 * @typedef {import('../models/consumer.js').KafkaGroupOperationResult} KafkaGroupOperationResult
 * @typedef {import('../models/consumer.js').KafkaRemoveConsumerOptions} KafkaRemoveConsumerOptions
 * @typedef {import('../models/consumer.js').KafkaHandleConsumerMessageOptions} KafkaHandleConsumerMessageOptions
 */

/**
 * Внутренний слой consumer registry, создания каналов и обработки сообщений.
 */
class KafkaConsumerRegistryManager extends KafkaProducerApiManager {
  /**
   * Регистрирует именованный прикладной handler.
   *
   * Имя приводится к строке и обрезается. Повторная регистрация запрещена, пока
   * вызывающий код явно не передаст `override: true`.
   *
   * @param {string} name Стабильное имя handler.
   * @param {KafkaConsumerHandler} handler Функция обработки сообщения.
   * @param {KafkaRegisterHandlerOptions} [options] Политика замены.
   * @returns {void} Регистрация сохраняется во внутренней карте обработчиков.
   * @throws {Error} При пустом имени, не-функции или конфликте регистрации.
   */
  registerConsumerHandler(name, handler, options = {}) {
    const preparedName = String(name || '').trim();
    if (!preparedName) {
      throw new Error('Kafka consumer handler name is required');
    }
    if (typeof handler !== 'function') {
      throw new Error(`Kafka consumer handler "${preparedName}" must be a function`);
    }
    const override = options.override === true;
    if (!override && this.consumerHandlers.has(preparedName)) {
      throw new Error(`Kafka consumer handler "${preparedName}" already registered`);
    }
    this.consumerHandlers.set(preparedName, handler);
    this._log('debug', '[nf-kafka] consumer handler registered', {
      handler: preparedName
    });
  }

  /**
   * Регистрирует карту либо массив именованных handlers.
   *
   * Одна политика `override` применяется ко всем элементам. При первой ошибке
   * выполнение прекращается; уже зарегистрированные до неё элементы сохраняются.
   *
   * @param {KafkaConsumerHandlersInput} [handlers] Карта `{name: handler}` либо массив `{name, handler}`.
   * @param {KafkaRegisterHandlerOptions} [options] Политика замены.
   * @returns {void} Все корректные обработчики сохраняются во внутренней карте.
   */
  registerConsumerHandlers(handlers = {}, options = {}) {
    if (Array.isArray(handlers)) {
      for (const item of handlers) {
        if (!item) {
          continue;
        }
        this.registerConsumerHandler(item.name, item.handler, options);
      }
      return;
    }
    for (const [name, handler] of Object.entries(handlers || {})) {
      this.registerConsumerHandler(name, handler, options);
    }
  }

  /**
   * Подготавливает менеджер и создаёт каналы по списку деклараций.
   *
   * @param {KafkaConsumerDefinition|KafkaConsumerDefinition[]} [definitions] Одна или несколько деклараций.
   * @param {KafkaRegisterConsumersOptions} [options] Возвращать ошибки по каждому каналу или прервать обработку на первой.
   * @returns {Promise<KafkaConsumerRegistrationResult>} Декларации, обработанные успешно, пропущенные и завершившиеся ошибкой.
   * @throws {Error} Ошибка инициализации или создания канала при `failFast: true`.
   */
  async registerConsumers(definitions = [], options = {}) {
    await this.init();
    this._assertClient();

    return this._registerConsumers(definitions, options);
  }

  /**
   * Регистрирует handlers NFJS-модуля и связанные consumer-декларации.
   *
   * Непустой явный `consumers` полностью заменяет декларации, выведенные из
   * `handlers.*.consumer`/`meta`. Пустой массив оставляет выведенные декларации.
   *
   * @param {KafkaModuleConsumersRegistration} [registration] Контракт регистрации модуля.
   * @returns {Promise<KafkaConsumerRegistrationResult>} Итог запуска деклараций.
   */
  async registerModuleConsumers(registration = {}) {
    const {
      handlers = {},
      consumers = [],
      overrideHandlers = false,
      failFast = undefined
    } = registration;
    const {
      handlerMap,
      derivedConsumers
    } = this._normalizeModuleConsumerRegistration(handlers);

    this.registerConsumerHandlers(handlerMap, {
      override: overrideHandlers
    });

    const consumerDefinitions = Array.isArray(consumers) && consumers.length > 0
      ? consumers
      : derivedConsumers;

    return this.registerConsumers(consumerDefinitions, {
      ...(failFast === undefined ? {} : { failFast: failFast === true })
    });
  }

  /**
   * Обрабатывает декларации после инициализации менеджера.
   *
   * Декларации с `enabled: false` попадают в `skipped`. Неизвестный обработчик или
   * ошибка создания канала попадают в `failed`. При `failFast` процедура прерывается на первой ошибке.
   *
   * @param {KafkaConsumerDefinition|KafkaConsumerDefinition[]} [definitions] Декларации.
   * @param {KafkaRegisterConsumersOptions} [options] Политика обработки ошибок.
   * @returns {Promise<KafkaConsumerRegistrationResult>} Сводный результат.
   * @throws {unknown} Повторно выбрасывает первую ошибку разрешения или запуска при включённом `failFast`.
   */
  async _registerConsumers(definitions = [], options = {}) {
    this._assertClient();

    const list = Array.isArray(definitions) ? definitions : [definitions];
    const failFast = options.failFast === true;
    /** @type {KafkaConsumerRegistrationResult} */
    const result = {
      started: [],
      skipped: [],
      failed: []
    };

    for (const definition of list) {
      if (!definition) {
        continue;
      }

      const consumerName = definition.name || null;
      if (definition.enabled === false) {
        result.skipped.push(consumerName);
        this._log('info', '[nf-kafka] consumer skipped (disabled)', {
          consumer: consumerName
        });
        continue;
      }

      const handlerRef = definition.handler || definition.name || null;
      const handler = this._resolveConsumerHandler(handlerRef, consumerName);
      if (!handler) {
        const error = new Error(`Kafka consumer handler "${handlerRef || ''}" is not registered`);
        result.failed.push({
          consumer: consumerName,
          error: error.message
        });
        this._log('error', '[nf-kafka] consumer handler resolve failed', {
          consumer: consumerName,
          handler: handlerRef,
          error
        });
        if (failFast) {
          throw error;
        }
        continue;
      }

      /** @type {KafkaCreateConsumerOptions} */
      const createOptions = {
        name: definition.name,
        groupId: definition.groupId,
        topics: definition.topics,
        parseJson: definition.parseJson,
        autoStart: definition.autoStart,
        autoConnect: definition.autoConnect,
        subscribe: definition.subscribe,
        run: definition.run,
        consumer: definition.consumer,
        handler
      };

      try {
        await this._createConsumerInternal(createOptions);
        result.started.push(consumerName);
      } catch (error) {
        const typedError = /** @type {{message: string}} */ (error);
        result.failed.push({
          consumer: consumerName,
          error: typedError.message
        });
        this._log('error', '[nf-kafka] consumer start failed', {
          consumer: consumerName,
          groupId: definition.groupId || null,
          topics: definition.topics || [],
          handler: typeof handlerRef === 'string' ? handlerRef : null,
          error
        });
        if (failFast) {
          throw error;
        }
      }
    }

    return result;
  }

  /**
   * Создаёт или возвращает именованный consumer-канал.
   *
   * @param {KafkaCreateConsumerOptions} [options] Настройки канала.
   * @returns {Promise<KafkaConsumer>} Consumer-обёртка менеджера.
   */
  async createConsumer(options = {}) {
    await this.init();
    this._assertClient();
    return this._createConsumerInternal(options);
  }

  /**
   * Создаёт consumer после выполненного `init`.
   *
   * Настройки `consumer`, `subscribe` и `run` собираются из `consumers.default`,
   * именованной конфигурации и аргумента метода. Для существующего канала `autoStart: true`
   * запускает чтение, а `autoConnect: true` открывает соединение.
   *
   * @param {KafkaCreateConsumerOptions} [options] Настройки создания.
   * @returns {Promise<KafkaConsumer>} Новый или существующий канал.
   * @throws {Error} Если не задан `groupId` либо KafkaJS отклонил создание, подключение, подписку или запуск.
   */
  async _createConsumerInternal(options = {}) {
    const name = options.name || `consumer-${this.consumers.size + 1}`;
    if (this.consumers.has(name)) {
      const existing = /** @type {KafkaConsumer} */ (this.consumers.get(name));
      if (options.autoStart === true) {
        await existing.start();
      } else if (options.autoConnect === true) {
        await existing.connect();
      }
      return existing;
    }

    const defaults = this.config?.consumers?.default || {};
    const named = this.config?.consumers?.[name] || {};

    const mergedConsumerOptions = mergeKafkaClientConfig(
      defaults.consumer,
      named.consumer,
      options.consumer
    );
    const kafkaJsConsumerOptions = /** @type {Record<string, unknown>} */ (
      mergedConsumerOptions.kafkaJS || {}
    );
    const groupIdValue = options.groupId
      || kafkaJsConsumerOptions.groupId
      || named.groupId
      || defaults.groupId;
    if (typeof groupIdValue !== 'string' || groupIdValue.trim().length === 0) {
      throw new Error(`Kafka consumer "${name}" requires groupId`);
    }
    const groupId = groupIdValue.trim();
    kafkaJsConsumerOptions.groupId = groupId;
    if (this.usesDefaultKafkaJsLogger && kafkaJsConsumerOptions.logger === undefined) {
      kafkaJsConsumerOptions.logger = this._createKafkaJsLogger();
    }
    mergedConsumerOptions.kafkaJS = kafkaJsConsumerOptions;
    const consumerOptions = /** @type {import('@confluentinc/kafka-javascript').KafkaJS.ConsumerConstructorConfig} */ (
      mergedConsumerOptions
    );

    const subscribeOptions = {
      ...(defaults.subscribe || {}),
      ...(named.subscribe || {}),
      ...(options.subscribe || {})
    };
    const runOptions = {
      ...(defaults.run || {}),
      ...(named.run || {}),
      ...(options.run || {})
    };
    const topics = normalizeStringArray(options.topics || named.topics || defaults.topics);
    const parseJson = typeof options.parseJson === 'boolean'
      ? options.parseJson
      : (typeof named.parseJson === 'boolean' ? named.parseJson : (typeof defaults.parseJson === 'boolean' ? defaults.parseJson : true));
    const handler = options.handler || named.handler;

    const kafka = this._getRequiredClient();
    const createConsumer = () => kafka.consumer(consumerOptions);
    const consumer = createConsumer();

    const channel = new KafkaConsumer({
      manager: /** @type {import('../manager.js').KafkaManager} */ (/** @type {unknown} */ (this)),
      name,
      consumer,
      createConsumer,
      groupId,
      topics,
      handler,
      parseJson,
      subscribeOptions,
      runOptions
    });
    this.consumers.set(name, channel);

    const autoStart = options.autoStart === true
      || (options.autoStart === undefined && named.autoStart === true)
      || (options.autoStart === undefined && named.autoStart === undefined && defaults.autoStart === true);
    const autoConnect = options.autoConnect === true
      || (options.autoConnect === undefined && named.autoConnect === true)
      || (options.autoConnect === undefined && named.autoConnect === undefined && defaults.autoConnect === true);

    if (autoStart) {
      await channel.start();
    } else if (autoConnect) {
      await channel.connect();
    }

    return channel;
  }

  /**
   * Возвращает consumer из локального реестра.
   *
   * @param {string} name Имя consumer.
   * @returns {KafkaConsumer|null} Канал либо `null`, если он не создавался.
   */
  getConsumer(name) {
    return this.consumers.get(name) || null;
  }

  /**
   * Возвращает все локальные consumer указанной Kafka-группы.
   *
   * @param {string} groupId Непустой group id.
   * @returns {KafkaConsumer[]} Новый массив подходящих каналов.
   * @throws {Error} Если group id отсутствует или пуст.
   */
  getConsumersByGroup(groupId) {
    if (groupId === undefined || groupId === null || String(groupId).trim().length === 0) {
      throw new Error('Kafka groupId is required');
    }
    const preparedGroupId = String(groupId).trim();
    return Array
      .from(this.consumers.values())
      .filter((consumer) => String(consumer.groupId) === preparedGroupId);
  }

  /**
   * Ставит на паузу локальные consumer группы.
   *
   * @param {string} groupId Идентификатор consumer group Kafka.
   * @param {KafkaGroupPauseResumeOptions} [options] Ограничение топиков и running-состояния.
   * @returns {Promise<KafkaGroupOperationResult>} Количество найденных и обработанных каналов.
   */
  async pauseGroup(groupId, options = {}) {
    const consumers = this.getConsumersByGroup(groupId);
    const topics = options.topics;
    const onlyRunning = options.onlyRunning !== false;
    let affected = 0;

    for (const consumer of consumers) {
      if (onlyRunning && !consumer.running) {
        continue;
      }
      await consumer.pause(topics || consumer.topics);
      affected += 1;
    }

    this._log('info', '[nf-kafka] group paused', {
      groupId: String(groupId),
      affected,
      total: consumers.length
    });

    return {
      groupId: String(groupId),
      affected,
      total: consumers.length
    };
  }

  /**
   * Возобновляет локальные consumer группы.
   *
   * @param {string} groupId Идентификатор consumer group Kafka.
   * @param {KafkaGroupPauseResumeOptions} [options] Ограничение топиков и running-состояния.
   * @returns {Promise<KafkaGroupOperationResult>} Количество найденных и обработанных каналов.
   */
  async resumeGroup(groupId, options = {}) {
    const consumers = this.getConsumersByGroup(groupId);
    const topics = options.topics;
    const onlyRunning = options.onlyRunning !== false;
    let affected = 0;

    for (const consumer of consumers) {
      if (onlyRunning && !consumer.running) {
        continue;
      }
      await consumer.resume(topics || consumer.pausedTopics || consumer.topics);
      affected += 1;
    }

    this._log('info', '[nf-kafka] group resumed', {
      groupId: String(groupId),
      affected,
      total: consumers.length
    });

    return {
      groupId: String(groupId),
      affected,
      total: consumers.length
    };
  }

  /**
   * Последовательно перезапускает запущенные consumer группы.
   *
   * @param {string} groupId Идентификатор consumer group Kafka.
   * @param {KafkaGroupRestartOptions} [options] Разрешение запуска остановленных каналов.
   * @returns {Promise<KafkaGroupOperationResult>} Итог с отражённым `restartStopped`.
   */
  async restartGroup(groupId, options = {}) {
    const consumers = this.getConsumersByGroup(groupId);
    const restartStopped = options.restartStopped === true;
    let affected = 0;

    for (const consumer of consumers) {
      if (consumer.running) {
        await consumer.restart();
        affected += 1;
        continue;
      }
      if (restartStopped) {
        await consumer.start();
        affected += 1;
      }
    }

    this._log('info', '[nf-kafka] group restarted', {
      groupId: String(groupId),
      affected,
      total: consumers.length,
      restartStopped
    });

    return {
      groupId: String(groupId),
      affected,
      total: consumers.length,
      restartStopped
    };
  }

  /**
   * Удаляет consumer из локального реестра.
   *
   * @param {string} name Имя consumer.
   * @param {KafkaRemoveConsumerOptions} [options] Отключать ли канал до удаления.
   * @returns {Promise<void>} Завершается после удаления consumer-а из локального реестра.
   */
  async removeConsumer(name, { disconnect = true } = {}) {
    const consumer = this.getConsumer(name);
    if (!consumer) {
      return;
    }
    if (disconnect) {
      await consumer.disconnect();
    }
    this.consumers.delete(name);
  }

  /**
   * Останавливает все запущенные consumer, продолжая после отдельных ошибок.
   *
   * @returns {Promise<void>} Завершается после попытки остановить каждый зарегистрированный consumer.
   */
  async stopConsumers() {
    for (const consumer of this.consumers.values()) {
      try {
        await consumer.stop();
      } catch (error) {
        this._log('error', '[nf-kafka] failed to stop consumer', {
          consumer: consumer.name,
          error
        });
      }
    }
  }

  /**
   * Останавливает и отключает все consumer, продолжая после отдельных ошибок.
   *
   * @returns {Promise<void>} Завершается после попытки отключить каждый зарегистрированный consumer.
   */
  async disconnectConsumers() {
    for (const consumer of this.consumers.values()) {
      try {
        await consumer.disconnect();
      } catch (error) {
        this._log('error', '[nf-kafka] failed to disconnect consumer', {
          consumer: consumer.name,
          error
        });
      }
    }
  }

  /**
   * Готовит контекст сообщения, разбирает значение и передаёт его обработчику.
   *
   * Ошибка JSON-разбора передаётся в `onParseError`. Сбой обработчика или
   * `beforeHandle`/`afterHandle` передаётся в `onError`. Ошибки самих функций
   * `onParseError` и `onError` журналируются, чтобы сохранить исходную ошибку.
   *
   * @param {KafkaHandleConsumerMessageOptions} options Сообщение SDK, параметры канала и обработчик.
   * @returns {Promise<unknown>} Результат обработчика после этапа `afterHandle`.
   * @throws {unknown} Ошибка JSON-разбора, интерцептора или прикладного обработчика.
   */
  async _handleConsumerMessage({
    consumerName,
    groupId,
    parseJson,
    handler,
    topic,
    partition,
    message,
    heartbeat,
    pause
  }) {
    const valueText = message?.value ? message.value.toString('utf8') : null;
    /** @type {import('../models/consumer.js').KafkaConsumerMessageContext<unknown, unknown>} */
    const payloadContext = {
      manager: /** @type {import('../manager.js').KafkaManager} */ (/** @type {unknown} */ (this)),
      consumerName,
      groupId,
      topic,
      partition,
      message,
      key: message?.key ? message.key.toString('utf8') : null,
      headers: normalizeHeaders(message?.headers),
      timestamp: message?.timestamp || null,
      heartbeat,
      pause,
      rawValue: valueText,
      payload: valueText,
      result: null,
      error: null,
      metadata: {}
    };

    if (parseJson !== false && valueText !== null) {
      try {
        payloadContext.payload = JSON.parse(valueText);
      } catch (error) {
        payloadContext.error = error;
        await this._runConsumerStage('onParseError', payloadContext, true);
        throw error;
      }
    }

    try {
      const stageContext = /** @type {import('../models/consumer.js').KafkaConsumerMessageContext} */ (payloadContext);
      await this._runConsumerStage('beforeHandle', stageContext);
      /**
       * Проверяет разрешённый handler и выполняет его с разобранным payload и полным контекстом сообщения.
       *
       * @returns {Promise<unknown>} Результат прикладного обработчика после ожидания promise-like значения.
       * @throws {Error} Если consumer запущен без функции-обработчика.
       */
      const executeHandler = async () => {
        if (typeof handler !== 'function') {
          throw new Error(`Kafka consumer "${consumerName}" has no handler`);
        }
        return handler(payloadContext.payload, payloadContext);
      };
      const runWithContext = payloadContext.metadata.runWithContext;
      if (typeof runWithContext === 'function') {
        payloadContext.result = await runWithContext(executeHandler, payloadContext);
      } else {
        payloadContext.result = await executeHandler();
      }
      await this._runConsumerStage('afterHandle', stageContext);
      return payloadContext.result;
    } catch (error) {
      payloadContext.error = error;
      await this._runConsumerStage(
        'onError',
        /** @type {import('../models/consumer.js').KafkaConsumerMessageContext} */ (payloadContext),
        true
      );
      throw error;
    }
  }

  /**
   * Разрешает handler-функцию из прямой ссылки или локального реестра.
   *
   * @param {import('../models/consumer.js').KafkaConsumerHandlerReference|null} handlerRef Функция или имя.
   * @param {string|null} [consumerName] Имя consumer для диагностики.
   * @returns {KafkaConsumerHandler|null} Найденная функция либо `null`.
   */
  _resolveConsumerHandler(handlerRef, consumerName = null) {
    if (typeof handlerRef === 'function') {
      return handlerRef;
    }
    const preparedRef = String(handlerRef || '').trim();
    if (!preparedRef) {
      return null;
    }
    const handler = this.consumerHandlers.get(preparedRef);
    if (!handler) {
      this._log('warn', '[nf-kafka] consumer handler is not registered', {
        consumer: consumerName,
        handler: preparedRef
      });
      return null;
    }
    return handler;
  }

  /**
   * Разбирает краткую module registration в handler map и consumer definitions.
   *
   * @param {KafkaModuleHandlers} [handlers] Карта функций или расширенных описаний.
   * @returns {import('../models/consumer.js').KafkaNormalizedModuleRegistration} Нормализованный контракт.
   * @throws {Error} Если расширенное описание не содержит функции `handler`, `fn` или `execute`.
   */
  _normalizeModuleConsumerRegistration(handlers = {}) {
    /** @type {Record<string, KafkaConsumerHandler>} */
    const handlerMap = {};
    /** @type {KafkaConsumerDefinition[]} */
    const derivedConsumers = [];

    for (const [name, definition] of Object.entries(handlers || {})) {
      if (!name || typeof name !== 'string') {
        continue;
      }

      if (typeof definition === 'function') {
        handlerMap[name] = definition;
        continue;
      }

      const objectDefinition = definition && typeof definition === 'object'
        ? definition
        : null;
      if (!objectDefinition) {
        continue;
      }

      const handlerFn = objectDefinition.handler
        || objectDefinition.fn
        || objectDefinition.execute;
      if (typeof handlerFn !== 'function') {
        throw new Error(`Kafka module handler "${name}" must provide function handler/fn/execute`);
      }

      handlerMap[name] = handlerFn;

      const consumerMeta = objectDefinition.consumer || objectDefinition.meta || null;
      if (consumerMeta && typeof consumerMeta === 'object') {
        derivedConsumers.push({
          name,
          ...consumerMeta
        });
      }
    }

    return {
      handlerMap,
      derivedConsumers
    };
  }
}

export {
  KafkaConsumerRegistryManager
};
