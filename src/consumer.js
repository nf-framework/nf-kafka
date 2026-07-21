import { isObject, normalizeStringArray } from './utils.js';

/**
 * Именованная обёртка KafkaJS consumer с локальным lifecycle-состоянием.
 *
 * Класс управляет connect/subscribe/run/pause/resume/stop/disconnect и направляет
 * стандартный `eachMessage` в общий consumer pipeline менеджера. Пользовательские
 * KafkaJS `run.eachMessage` или `run.eachBatch` сохраняются без оборачивания.
 */
class KafkaConsumer {
  /**
   * Создаёт consumer-канал. Обычно вызывается `KafkaManager.createConsumer`.
   *
   * @param {import('./models/consumer.js').KafkaConsumerConstructorOptions} options Внутренние зависимости и нормализованные настройки.
   */
  constructor({
    manager,
    name,
    consumer,
    groupId,
    topics = [],
    handler,
    parseJson = true,
    subscribeOptions = {},
    runOptions = {}
  }) {
    /** Владеющий менеджер и consumer pipeline. */
    this.manager = manager;
    /** Локальное имя канала. */
    this.name = name;
    /** Низкоуровневый KafkaJS consumer. */
    this.consumer = consumer;
    /** Идентификатор consumer group Kafka. */
    this.groupId = groupId;
    /** @type {string[]} Нормализованные топики последней подписки. */
    this.topics = topics;
    /** @type {import('./models/consumer.js').KafkaConsumerHandler|undefined} Прикладной message handler. */
    this.handler = handler;
    /** Выполнять ли JSON.parse для UTF-8 значения. */
    this.parseJson = parseJson;
    /** Опции, добавляемые к каждой KafkaJS subscribe-операции. */
    this.subscribeOptions = subscribeOptions;
    /** Сохранённая конфигурация KafkaJS run. */
    this.runOptions = runOptions;
    /** Был ли consumer подключён через обёртку. */
    this.connected = false;
    /** Выполнена ли успешная подписка. */
    this.subscribed = false;
    /** Запущен ли KafkaJS processing loop. */
    this.running = false;
    /** Считает ли локальная обёртка consumer приостановленным. */
    this.paused = false;
    /** @type {string[]} Последний набор топиков, переданный в `pause`. */
    this.pausedTopics = [];
  }

  /**
   * Подключает KafkaJS consumer один раз.
   *
   * @returns {Promise<void>} Завершается после успешного подключения KafkaJS consumer-а.
   */
  async connect() {
    if (this.connected) {
      return;
    }
    await this.consumer.connect();
    this.connected = true;
    this.manager._log('debug', '[nf-kafka] consumer connected', {
      consumer: this.name,
      groupId: this.groupId
    });
  }

  /**
   * Подписывает consumer на каждый нормализованный топик последовательно.
   *
   * Метод сначала подключает consumer. Успешный набор заменяет `this.topics`;
   * KafkaJS subscribe вызывается отдельно для каждого имени.
   *
   * @param {import('./models/common.js').KafkaStringListInput} [topics=this.topics] Топик или массив топиков.
   * @param {import('./models/consumer.js').KafkaConsumerSubscribeOptions} [options=this.subscribeOptions] Опции каждой подписки.
   * @returns {Promise<void>} Завершается после подписки на все нормализованные топики.
   * @throws {Error} Если после нормализации нет ни одного топика.
   */
  async subscribe(topics = this.topics, options = this.subscribeOptions) {
    const preparedTopics = normalizeStringArray(topics);
    if (preparedTopics.length === 0) {
      throw new Error(`Kafka consumer "${this.name}" has no topics to subscribe`);
    }

    await this.connect();
    for (const topic of preparedTopics) {
      await this.consumer.subscribe({
        topic,
        ...(options || {})
      });
    }
    this.topics = preparedTopics;
    this.subscribed = true;
    this.manager._log('debug', '[nf-kafka] consumer subscribed', {
      consumer: this.name,
      groupId: this.groupId,
      topics: preparedTopics
    });
  }

  /**
   * Запускает processing loop consumer.
   *
   * Перед запуском можно заменить handler/parseJson и частично дополнить run config.
   * Если `run.eachMessage` и `run.eachBatch` отсутствуют, создаётся стандартный
   * `eachMessage`, направляющий сообщение в pipeline менеджера. Повторный вызов для
   * уже запущенного канала ничего не меняет.
   *
   * @param {import('./models/consumer.js').KafkaConsumerRunOptions} [options] Обновления перед запуском.
   * @returns {Promise<void>} Завершается после передачи обработчиков в processing loop KafkaJS.
   * @throws {Error} Если нет handler и пользовательского eachMessage/eachBatch.
   */
  async run(options = {}) {
    const { handler, parseJson, run } = options;
    if (this.running) {
      return;
    }

    if (handler) {
      this.handler = handler;
    }
    if (typeof parseJson === 'boolean') {
      this.parseJson = parseJson;
    }
    if (isObject(run)) {
      this.runOptions = {
        ...this.runOptions,
        ...run
      };
    }

    if (!this.handler && !this.runOptions.eachMessage && !this.runOptions.eachBatch) {
      throw new Error(`Kafka consumer "${this.name}" requires handler or run.eachMessage/eachBatch`);
    }

    await this.connect();
    if (!this.subscribed) {
      await this.subscribe(this.topics, this.subscribeOptions);
    }

    const runOptions = {
      ...this.runOptions
    };

    if (!runOptions.eachMessage && !runOptions.eachBatch) {
      runOptions.eachMessage = async (params) => {
        await this.manager._handleConsumerMessage({
          consumerName: this.name,
          groupId: this.groupId,
          parseJson: this.parseJson,
          handler: /** @type {import('./models/consumer.js').KafkaConsumerHandler} */ (this.handler),
          ...params
        });
      };
    }

    await this.consumer.run(runOptions);
    this.running = true;
    this.manager._log('info', '[nf-kafka] consumer started', {
      consumer: this.name,
      groupId: this.groupId,
      topics: this.topics
    });
  }

  /**
   * Краткий алиас `run()` без изменения сохранённых настроек.
   *
   * @returns {Promise<void>} Завершается после запуска processing loop с сохранёнными настройками.
   */
  async start() {
    await this.run();
  }

  /**
   * Приостанавливает выбранные топики запущенного consumer.
   *
   * Для незапущенного consumer или пустого списка метод ничего не делает.
   * Партиции не задаются: KafkaJS приостанавливает все назначенные партиции топика.
   *
   * @param {import('./models/common.js').KafkaStringListInput} [topics=this.topics] Топики паузы.
   * @returns {Promise<void>} Завершается после приостановки выбранных топиков.
   */
  async pause(topics = this.topics) {
    if (!this.running) {
      return;
    }

    const preparedTopics = normalizeStringArray(topics);
    if (preparedTopics.length === 0) {
      return;
    }

    this.consumer.pause(preparedTopics.map((topic) => ({ topic })));
    this.paused = true;
    this.pausedTopics = preparedTopics;

    this.manager._log('info', '[nf-kafka] consumer paused', {
      consumer: this.name,
      groupId: this.groupId,
      topics: preparedTopics
    });
  }

  /**
   * Возобновляет выбранные топики запущенного consumer.
   *
   * По умолчанию используется последний набор паузы, а при его отсутствии —
   * текущая подписка. После успешного вызова локальный набор паузы очищается.
   *
   * @param {import('./models/common.js').KafkaStringListInput} [topics] Топики возобновления.
   * @returns {Promise<void>} Завершается после возобновления выбранных топиков.
   */
  async resume(topics = this.pausedTopics.length > 0 ? this.pausedTopics : this.topics) {
    if (!this.running) {
      return;
    }

    const preparedTopics = normalizeStringArray(topics);
    if (preparedTopics.length === 0) {
      return;
    }

    this.consumer.resume(preparedTopics.map((topic) => ({ topic })));
    this.paused = false;
    this.pausedTopics = [];

    this.manager._log('info', '[nf-kafka] consumer resumed', {
      consumer: this.name,
      groupId: this.groupId,
      topics: preparedTopics
    });
  }

  /**
   * Останавливает запущенный loop и запускает его снова с сохранёнными настройками.
   *
   * @returns {Promise<void>} Завершается после остановки и повторного запуска processing loop.
   */
  async restart() {
    if (this.running) {
      await this.stop();
    }
    await this.run();
  }

  /**
   * Останавливает processing loop, сохраняя подключение и подписку.
   *
   * @returns {Promise<void>} Завершается после остановки processing loop.
   */
  async stop() {
    if (!this.running) {
      return;
    }
    await this.consumer.stop();
    this.running = false;
    this.paused = false;
    this.pausedTopics = [];
    this.manager._log('info', '[nf-kafka] consumer stopped', {
      consumer: this.name,
      groupId: this.groupId
    });
  }

  /**
   * Останавливает loop при необходимости и отключает KafkaJS consumer.
   *
   * После отключения сбрасываются флаги подключения, подписки и паузы; имя,
   * group id, topics, handler и run options сохраняются для повторного запуска.
   *
   * @returns {Promise<void>} Завершается после остановки и отключения KafkaJS consumer-а.
   */
  async disconnect() {
    if (this.running) {
      await this.stop();
    }
    if (!this.connected) {
      return;
    }
    await this.consumer.disconnect();
    this.connected = false;
    this.subscribed = false;
    this.paused = false;
    this.pausedTopics = [];
    this.manager._log('debug', '[nf-kafka] consumer disconnected', {
      consumer: this.name,
      groupId: this.groupId
    });
  }
}

export {
  KafkaConsumer
};
