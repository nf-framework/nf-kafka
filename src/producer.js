/**
 * Именованная обёртка KafkaJS producer, принадлежащая одному `KafkaManager`.
 *
 * Канал хранит локальное состояние подключения и направляет публичные отправки
 * обратно менеджеру, чтобы сообщения прошли topic ensure, сериализацию и общий
 * producer interceptor pipeline.
 */
class KafkaProducer {
  /**
   * Создаёт producer-канал. Обычно вызывается `KafkaManager.createProducer`.
   *
   * @param {import('./models/producer.js').KafkaProducerConstructorOptions} options Внутренние зависимости канала.
   */
  constructor({ manager, name, producer, createProducer, autoConnect = true }) {
    /** Владеющий менеджер и общий pipeline. */
    this.manager = manager;
    /** Стабильное имя канала в реестре менеджера. */
    this.name = name;
    /** @type {import('@confluentinc/kafka-javascript').KafkaJS.Producer|null} Низкоуровневый Confluent producer. */
    this.producer = producer;
    /** Фабрика нового одноразового низкоуровневого producer. */
    this.createProducer = createProducer;
    /** Настройка автоматического подключения перед raw-отправкой. */
    this.autoConnect = autoConnect;
    /** Подключался ли KafkaJS producer через эту обёртку. */
    this.connected = false;
  }

  /**
   * Подключает текущий Confluent producer один раз.
   *
   * После `disconnect` создаётся новый низкоуровневый экземпляр: Confluent client
   * разрешает вызывать `connect()` только один раз для каждого producer object.
   *
   * @returns {Promise<void>} Завершается после успешного подключения KafkaJS producer-а.
   */
  async connect() {
    if (this.connected) {
      return;
    }
    if (!this.producer) {
      this.producer = this.createProducer();
    }
    try {
      await this.producer.connect();
      this.connected = true;
    } catch (error) {
      this.producer = null;
      this.connected = false;
      throw error;
    }
    this.manager._log('debug', '[nf-kafka] producer connected', {
      producer: this.name
    });
  }

  /**
   * Отключает producer, если он был подключён этой обёрткой.
   *
   * @returns {Promise<void>} Завершается после отключения KafkaJS producer-а либо немедленно, если подключения не было.
   */
  async disconnect() {
    if (!this.connected) {
      return;
    }
    const producer = this.producer;
    if (!producer) {
      this.connected = false;
      return;
    }
    try {
      await producer.disconnect();
    } finally {
      this.producer = null;
      this.connected = false;
    }
    this.manager._log('debug', '[nf-kafka] producer disconnected', {
      producer: this.name
    });
  }

  /**
   * Отправляет сообщение через pipeline менеджера от имени текущего producer.
   *
   * Переданное в `params.producer` значение намеренно заменяется именем канала.
   *
   * @param {import('./models/producer.js').KafkaSendParams} params Параметры отправки.
   * @returns {Promise<import('./models/producer.js').KafkaProducerResponse>} Метаданные KafkaJS.
   */
  async send(params) {
    return this.manager.send({
      ...params,
      producer: this.name
    });
  }

  /**
   * Отправляет сообщение с принудительно включённой JSON-сериализацией.
   *
   * Готовый массив `messages` по общему контракту остаётся без дополнительной
   * сериализации; флаг влияет только на одиночные `value`/`payload`.
   *
   * @param {import('./models/producer.js').KafkaSendParams} params Параметры отправки.
   * @returns {Promise<import('./models/producer.js').KafkaProducerResponse>} Метаданные KafkaJS.
   */
  async sendJSON(params) {
    return this.manager.send({
      ...params,
      producer: this.name,
      json: true
    });
  }

  /**
   * Выполняет низкоуровневую отправку после producer interceptors.
   *
   * Отключённый канал подключается независимо от `autoConnect`; это сохраняет
   * гарантию, что явная отправка никогда не выполняется через disconnected client.
   *
   * @param {import('./models/producer.js').KafkaProducerRequest} request Готовый KafkaJS record.
   * @returns {Promise<import('./models/producer.js').KafkaProducerResponse>} Метаданные записи.
   */
  async _sendRaw(request) {
    if (this.autoConnect || !this.connected) {
      await this.connect();
    }
    return /** @type {import('@confluentinc/kafka-javascript').KafkaJS.Producer} */ (this.producer).send(request);
  }
}

export {
  KafkaProducer
};
