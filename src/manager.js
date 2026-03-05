import { Kafka } from 'kafkajs';
import {
  normalizeBrokers,
  normalizeHeaders,
  normalizeStringArray,
  serializeMessageValue
} from './utils.js';
import { KafkaProducer } from './producer.js';
import { KafkaConsumer } from './consumer.js';
import {
  createConsumerInterceptorEntry,
  createProducerInterceptorEntry,
  runConsumerInterceptors,
  runProducerInterceptors
} from './interceptors.js';

class KafkaManager {
  constructor({ config = {}, logger, api }) {
    this.config = config || {};
    this.logger = logger;
    this.kafkaJsLogger = typeof logger?.scope === 'function'
      ? logger.scope('kafkajs')
      : logger;
    this.api = api;

    this.initialized = false;
    this.kafka = null;
    this.admin = null;
    this.adminConnected = false;
    this.clientConfig = null;

    this.producers = new Map();
    this.consumers = new Map();
    this.consumerHandlers = new Map();
    this.hookConsumers = [];
    this.hookConsumersFailFast = false;

    this.producerInterceptors = [];
    this.consumerInterceptors = [];
    this.interceptorId = 1;
    this.ensuredTopics = new Set();

    this.processListenersAttached = false;
  }

  async init() {
    if (this.initialized) {
      return;
    }

    this.clientConfig = this._buildClientConfig();
    if (this.clientConfig.brokers.length > 0) {
      this.kafka = new Kafka(this.clientConfig);
      this._log('info', '[nf-kafka] manager initialized', {
        clientId: this.clientConfig.clientId,
        brokers: this.clientConfig.brokers
      });
    } else {
      this._log('warn', '[nf-kafka] manager initialized in passive mode (brokers are not configured)');
    }

    await this._loadHookInterceptors();
    await this._ensureConfiguredTopics();
    await this._loadHookConsumers();

    if (this.config.autoShutdown !== false) {
      this._attachProcessListeners();
    }

    this.initialized = true;
  }

  getClient() {
    this._assertClient();
    return this.kafka;
  }

  createInterceptorRegistry() {
    return {
      addProducerInterceptor: (interceptor, options) => this.registerProducerInterceptor(interceptor, options),
      addConsumerInterceptor: (interceptor, options) => this.registerConsumerInterceptor(interceptor, options)
    };
  }

  registerProducerInterceptor(interceptor, options = {}) {
    const normalized = createProducerInterceptorEntry(interceptor, options, this.interceptorId++);
    this.producerInterceptors.push(normalized);
    return () => {
      const index = this.producerInterceptors.findIndex((item) => item.id === normalized.id);
      if (index !== -1) {
        this.producerInterceptors.splice(index, 1);
      }
    };
  }

  registerConsumerInterceptor(interceptor, options = {}) {
    const normalized = createConsumerInterceptorEntry(interceptor, options, this.interceptorId++);
    this.consumerInterceptors.push(normalized);
    return () => {
      const index = this.consumerInterceptors.findIndex((item) => item.id === normalized.id);
      if (index !== -1) {
        this.consumerInterceptors.splice(index, 1);
      }
    };
  }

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

  async registerConsumers(definitions = [], options = {}) {
    await this.init();
    this._assertClient();

    return this._registerConsumers(definitions, options);
  }

  async registerModuleConsumers({
    handlers = {},
    consumers = [],
    overrideHandlers = false,
    failFast = undefined
  } = {}) {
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

  createConsumerRegistry() {
    return {
      addConsumer: (definition, options = {}) => this._addHookConsumer(definition, options),
      addConsumers: (definitions, options = {}) => this._addHookConsumers(definitions, options),
      addHandler: (name, handler, options = {}) => this.registerConsumerHandler(name, handler, options),
      addHandlers: (handlers, options = {}) => this.registerConsumerHandlers(handlers, options)
    };
  }

  async _registerConsumers(definitions = [], options = {}) {
    this._assertClient();

    const list = Array.isArray(definitions) ? definitions : [definitions];
    const failFast = options.failFast === true;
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
        result.failed.push({
          consumer: consumerName,
          error: error.message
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

  async createProducer(name = 'default', options = {}) {
    await this.init();
    this._assertClient();

    if (this.producers.has(name)) {
      const existing = this.producers.get(name);
      if (options.autoConnect === true) {
        await existing.connect();
      }
      return existing;
    }

    const producerOptions = {
      ...(this.config?.producers?.default || {}),
      ...(this.config?.producers?.[name] || {}),
      ...(options?.producer || {})
    };
    const autoConnect = options.autoConnect !== false;

    const producer = this.kafka.producer(producerOptions);
    const channel = new KafkaProducer({
      manager: this,
      name,
      producer,
      autoConnect
    });
    this.producers.set(name, channel);

    if (autoConnect) {
      await channel.connect();
    }

    return channel;
  }

  async getProducer(name = 'default') {
    return this.createProducer(name, {
      autoConnect: true
    });
  }

  async send(params = {}) {
    const producerName = params.producer || params.producerName || 'default';
    const request = this._normalizeProducerRequest(params);
    await this.ensureTopics([request.topic]);
    const producer = await this.getProducer(producerName);

    const context = {
      manager: this,
      producerName,
      producer,
      topic: request.topic,
      messages: request.messages,
      request,
      response: null,
      error: null,
      metadata: {}
    };

    try {
      await this._runProducerStage('beforeSend', context);
      context.response = await producer._sendRaw(context.request);
      await this._runProducerStage('afterSend', context);
      return context.response;
    } catch (error) {
      context.error = error;
      await this._runProducerStage('onError', context, true);
      throw error;
    }
  }

  async createConsumer(options = {}) {
    await this.init();
    this._assertClient();
    return this._createConsumerInternal(options);
  }

  async _createConsumerInternal(options = {}) {
    const name = options.name || `consumer-${this.consumers.size + 1}`;
    if (this.consumers.has(name)) {
      const existing = this.consumers.get(name);
      if (options.autoStart === true) {
        await existing.start();
      } else if (options.autoConnect === true) {
        await existing.connect();
      }
      return existing;
    }

    const defaults = this.config?.consumers?.default || {};
    const named = this.config?.consumers?.[name] || {};

    const groupId = options.groupId || named.groupId || defaults.groupId;
    if (!groupId) {
      throw new Error(`Kafka consumer "${name}" requires groupId`);
    }

    const consumerOptions = {
      ...(defaults.consumer || {}),
      ...(named.consumer || {}),
      ...(options.consumer || {})
    };
    delete consumerOptions.groupId;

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
    await this.ensureTopics(topics);
    const parseJson = typeof options.parseJson === 'boolean'
      ? options.parseJson
      : (typeof named.parseJson === 'boolean' ? named.parseJson : (typeof defaults.parseJson === 'boolean' ? defaults.parseJson : true));
    const handler = options.handler || named.handler;

    const consumer = this.kafka.consumer({
      groupId,
      ...consumerOptions
    });

    const channel = new KafkaConsumer({
      manager: this,
      name,
      consumer,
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

  getConsumer(name) {
    return this.consumers.get(name) || null;
  }

  getConsumersByGroup(groupId) {
    if (groupId === undefined || groupId === null || String(groupId).trim().length === 0) {
      throw new Error('Kafka groupId is required');
    }
    const preparedGroupId = String(groupId).trim();
    return Array
      .from(this.consumers.values())
      .filter((consumer) => String(consumer.groupId) === preparedGroupId);
  }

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

  async disconnectProducers() {
    for (const producer of this.producers.values()) {
      try {
        await producer.disconnect();
      } catch (error) {
        this._log('error', '[nf-kafka] failed to disconnect producer', {
          producer: producer.name,
          error
        });
      }
    }
  }

  async close() {
    await this.disconnectConsumers();
    await this.disconnectProducers();
    await this.disconnectAdmin();
  }

  async disconnectAdmin() {
    if (!this.admin || !this.adminConnected) {
      return;
    }

    await this.admin.disconnect();
    this.adminConnected = false;
  }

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
    const payloadContext = {
      manager: this,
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
      await this._runConsumerStage('beforeHandle', payloadContext);
      const executeHandler = async () => {
        if (typeof handler !== 'function') {
          throw new Error(`Kafka consumer "${consumerName}" has no handler`);
        }
        return handler(payloadContext.payload, payloadContext);
      };
      const runWithContext = payloadContext?.metadata?.runWithContext;
      if (typeof runWithContext === 'function') {
        payloadContext.result = await runWithContext(executeHandler, payloadContext);
      } else {
        payloadContext.result = await executeHandler();
      }
      await this._runConsumerStage('afterHandle', payloadContext);
      return payloadContext.result;
    } catch (error) {
      payloadContext.error = error;
      await this._runConsumerStage('onError', payloadContext, true);
      throw error;
    }
  }

  _buildClientConfig() {
    const client = this.config?.client || {};
    const brokers = normalizeBrokers(client.brokers || this.config?.brokers);

    const result = {
      clientId: client.clientId || this.config?.clientId || 'nfjs',
      brokers
    };

    const passthrough = [
      'ssl',
      'sasl',
      'connectionTimeout',
      'authenticationTimeout',
      'reauthenticationThreshold',
      'requestTimeout',
      'enforceRequestTimeout',
      'retry',
      'socketFactory',
      'logLevel',
      'logCreator'
    ];
    passthrough.forEach((key) => {
      if (client[key] !== undefined) {
        result[key] = client[key];
      }
    });

    if (result.logCreator === undefined) {
      result.logCreator = this._createKafkaJsLogCreator();
    }

    return result;
  }

  _normalizeTopicDefinitions(topicsInput) {
    const list = Array.isArray(topicsInput) ? topicsInput : [topicsInput];
    const defaults = this.config?.topicDefaults || {};
    const defaultPartitions = Number.isInteger(defaults.numPartitions) && defaults.numPartitions > 0
      ? defaults.numPartitions
      : 1;
    const defaultReplication = Number.isInteger(defaults.replicationFactor) && defaults.replicationFactor > 0
      ? defaults.replicationFactor
      : 1;
    const defaultConfigEntries = Array.isArray(defaults.configEntries) ? defaults.configEntries : [];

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

      const numPartitions = Number.isInteger(itemObject.numPartitions) && itemObject.numPartitions > 0
        ? itemObject.numPartitions
        : defaultPartitions;
      const replicationFactor = Number.isInteger(itemObject.replicationFactor) && itemObject.replicationFactor > 0
        ? itemObject.replicationFactor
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

  _collectConfiguredTopics() {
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

  async _getAdmin() {
    this._assertClient();

    if (!this.admin) {
      this.admin = this.kafka.admin(this.config?.admin || {});
    }
    if (!this.adminConnected) {
      await this.admin.connect();
      this.adminConnected = true;
      this._log('debug', '[nf-kafka] admin connected');
    }

    return this.admin;
  }

  _assertClient() {
    if (!this.kafka) {
      throw new Error('Kafka client is not configured. Provide @nfjs/kafka.client.brokers');
    }
  }

  _normalizeProducerRequest(params) {
    const topic = params.topic;
    if (!topic || String(topic).trim().length === 0) {
      throw new Error('Kafka send requires "topic"');
    }

    const request = {
      topic: String(topic).trim()
    };

    if (Array.isArray(params.messages)) {
      request.messages = params.messages;
    } else {
      const sourceValue = params.value !== undefined ? params.value : params.payload;
      const value = serializeMessageValue(sourceValue, params.json !== false);
      const message = {};
      if (params.key !== undefined) {
        message.key = serializeMessageValue(params.key, false);
      }
      if (value !== undefined) {
        message.value = value;
      }
      if (params.headers !== undefined) {
        message.headers = params.headers;
      }
      if (params.partition !== undefined) {
        message.partition = params.partition;
      }
      if (params.timestamp !== undefined) {
        message.timestamp = params.timestamp;
      }
      request.messages = [message];
    }

    if (params.acks !== undefined) {
      request.acks = params.acks;
    }
    if (params.timeout !== undefined) {
      request.timeout = params.timeout;
    }
    if (params.compression !== undefined) {
      request.compression = params.compression;
    }

    return request;
  }

  async _runProducerStage(stage, context, swallowErrors = false) {
    await runProducerInterceptors({
      stage,
      entries: this.producerInterceptors,
      context,
      log: this._log.bind(this),
      swallowErrors
    });
  }

  async _runConsumerStage(stage, context, swallowErrors = false) {
    await runConsumerInterceptors({
      stage,
      entries: this.consumerInterceptors,
      context,
      log: this._log.bind(this),
      swallowErrors
    });
  }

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

  async _loadHookInterceptors() {
    if (!this.api?.processHooks) {
      return;
    }

    const registry = this.createInterceptorRegistry();
    await this.api.processHooks('kafkaInterceptors', this, registry);
    await this.api.processHooks('kafkaProducerInterceptors', this, registry);
    await this.api.processHooks('kafkaConsumerInterceptors', this, registry);

    this._log('debug', '[nf-kafka] interceptors loaded from hooks', {
      producerInterceptors: this.producerInterceptors.length,
      consumerInterceptors: this.consumerInterceptors.length
    });
  }

  async _loadHookConsumers() {
    if (!this.api?.processHooks) {
      return;
    }

    const registry = this.createConsumerRegistry();
    await this.api.processHooks('kafkaConsumers', this, registry);

    if (this.hookConsumers.length === 0) {
      return;
    }

    const failFast = this.hookConsumersFailFast === true || this.config.hookConsumersFailFast === true;
    const result = await this._registerConsumers(this.hookConsumers, { failFast });
    this._log('info', '[nf-kafka] consumers loaded from hooks', {
      started: result.started.length,
      skipped: result.skipped.length,
      failed: result.failed.length,
      failFast
    });
  }

  _addHookConsumer(definition, options = {}) {
    if (!definition) {
      return;
    }
    this.hookConsumers.push(definition);
    if (options.failFast === true) {
      this.hookConsumersFailFast = true;
    }
  }

  _addHookConsumers(definitions = [], options = {}) {
    const list = Array.isArray(definitions) ? definitions : [definitions];
    for (const definition of list) {
      this._addHookConsumer(definition, options);
    }
  }

  _attachProcessListeners() {
    if (this.processListenersAttached) {
      return;
    }

    const shutdown = async (signal) => {
      this._log('info', '[nf-kafka] shutdown signal received', { signal });
      try {
        await this.close();
      } catch (error) {
        this._log('error', '[nf-kafka] shutdown close failed', { error });
      }
    };

    process.once('SIGINT', () => {
      shutdown('SIGINT').finally(() => process.exit(0));
    });
    process.once('SIGTERM', () => {
      shutdown('SIGTERM').finally(() => process.exit(0));
    });

    this.processListenersAttached = true;
  }

  _log(level, message, meta = undefined) {
    this.logger.log(level, message, meta);
  }

  _normalizeModuleConsumerRegistration(handlers = {}) {
    const handlerMap = {};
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

  _createKafkaJsLogCreator() {
    const levelMap = {
      ERROR: 'error',
      WARN: 'warn',
      INFO: 'info',
      DEBUG: 'debug'
    };

    return () => ({ namespace, label, log }) => {
      const normalizedLevel = levelMap[String(label || '').toUpperCase()] || 'info';
      const message = typeof log?.message === 'string' && log.message.length > 0
        ? `[kafkajs] ${log.message}`
        : '[kafkajs] log';
      const meta = {
        namespace: namespace || null,
        ...(log && typeof log === 'object' ? log : {})
      };
      delete meta.message;
      delete meta.logger;
      delete meta.timestamp;

      this.kafkaJsLogger.log(normalizedLevel, message, meta);
    };
  }
}

export {
  KafkaManager,
  KafkaProducer,
  KafkaConsumer
};
