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
  constructor({ manager, name, producer, autoConnect = true }) {
    /** Владеющий менеджер и общий pipeline. */
    this.manager = manager;
    /** Стабильное имя канала в реестре менеджера. */
    this.name = name;
    /** Низкоуровневый KafkaJS producer. */
    this.producer = producer;
    /** Настройка автоматического подключения перед raw-отправкой. */
    this.autoConnect = autoConnect;
    /** Подключался ли KafkaJS producer через эту обёртку. */
    this.connected = false;
  }

  /**
   * Подключает KafkaJS producer один раз.
   *
   * @returns {Promise<void>} Завершается после успешного подключения KafkaJS producer-а.
   */
  async connect() {
    if (this.connected) {
      return;
    }
    await this.producer.connect();
    this.connected = true;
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
    await this.producer.disconnect();
    this.connected = false;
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
    return this.producer.send(request);
  }
}

export {
  KafkaProducer
};
