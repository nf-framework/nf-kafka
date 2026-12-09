import { KafkaTopicAdminManager } from './topic-admin.js';
import { KafkaProducer } from '../producer.js';
import { mergeKafkaClientConfig, serializeMessageValue } from '../utils.js';

/**
 * @typedef {import('../models/producer.js').KafkaCreateProducerOptions} KafkaCreateProducerOptions
 * @typedef {import('../models/producer.js').KafkaSendParams} KafkaSendParams
 * @typedef {import('../models/producer.js').KafkaProducerRequest} KafkaProducerRequest
 * @typedef {import('../models/producer.js').KafkaProducerResponse} KafkaProducerResponse
 * @typedef {import('../models/producer.js').KafkaProducerContext} KafkaProducerContext
 */

/**
 * Внутренний слой producer registry, сериализации и producer pipeline.
 */
class KafkaProducerApiManager extends KafkaTopicAdminManager {
  /**
   * Создаёт или возвращает именованный producer-канал.
   *
   * Настройки объединяются в порядке: `producers.default`, именованный preset,
   * `options.producer`. Повторный вызов с тем же именем не меняет настройки уже
   * созданного канала; он может только подключить его при `autoConnect: true`.
   *
   * @param {string} [name='default'] Имя канала в локальном реестре.
   * @param {KafkaCreateProducerOptions} [options] Настройки создания и подключения.
   * @returns {Promise<KafkaProducer>} Producer-обёртка менеджера.
   */
  async createProducer(name = 'default', options = {}) {
    await this.init();
    const kafka = this._getRequiredClient();

    if (this.producers.has(name)) {
      const existing = /** @type {KafkaProducer} */ (this.producers.get(name));
      if (options.autoConnect === true) {
        await existing.connect();
      }
      return existing;
    }

    const producerOptions = /** @type {import('@confluentinc/kafka-javascript').KafkaJS.ProducerConstructorConfig} */ (
      mergeKafkaClientConfig(
        this.config?.producers?.default,
        this.config?.producers?.[name],
        options?.producer
      )
    );
    if (this.usesDefaultKafkaJsLogger && producerOptions.kafkaJS?.logger === undefined) {
      producerOptions.kafkaJS = {
        ...(producerOptions.kafkaJS || {}),
        logger: this._createKafkaJsLogger()
      };
    }
    const autoConnect = options.autoConnect !== false;

    const createProducer = () => kafka.producer(producerOptions);
    const producer = createProducer();
    const channel = new KafkaProducer({
      manager: /** @type {import('../manager.js').KafkaManager} */ (/** @type {unknown} */ (this)),
      name,
      producer,
      createProducer,
      autoConnect
    });
    this.producers.set(name, channel);

    if (autoConnect) {
      await channel.connect();
    }

    return channel;
  }

  /**
   * Возвращает подключённый именованный producer.
   *
   * При первом обращении канал создаётся с `autoConnect: true`.
   *
   * @param {string} [name='default'] Имя producer.
   * @returns {Promise<KafkaProducer>} Подключённый канал.
   */
  async getProducer(name = 'default') {
    return this.createProducer(name, {
      autoConnect: true
    });
  }

  /**
   * Нормализует и отправляет одно или несколько сообщений.
   *
   * Перед producer pipeline проверяется исходный топик через `ensureTopics`.
   * Интерцепторы выполняются в порядке регистрации. Ошибка отправки записывается
   * в context, передаётся `onError`-интерцепторам с подавлением их собственных
   * ошибок и затем повторно выбрасывается без обёртки.
   *
   * @param {KafkaSendParams} params Параметры топика, сообщения и producer.
   * @returns {Promise<KafkaProducerResponse>} Метаданные записанных партиций.
   * @throws {unknown} Повторно выбрасывает ошибку проверки топика, interceptor-а или отправки Confluent client.
   */
  async send(params = /** @type {KafkaSendParams} */ ({})) {
    const producerName = params.producer || params.producerName || 'default';
    const request = this._normalizeProducerRequest(params);
    await this.ensureTopics([request.topic]);
    const producer = await this.getProducer(producerName);

    /** @type {KafkaProducerContext} */
    const context = {
      manager: /** @type {import('../manager.js').KafkaManager} */ (/** @type {unknown} */ (this)),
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

  /**
   * Отключает все созданные producer-каналы.
   *
   * Ошибка одного канала логируется и не мешает закрыть остальные. Каналы остаются
   * в реестре и могут подключиться снова при следующей отправке.
   *
   * @returns {Promise<void>} Завершается после попытки отключить каждый созданный producer.
   */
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

  /**
   * Преобразует публичные параметры отправки в KafkaJS `ProducerRecord`.
   *
   * Готовый `messages` используется без изменений. Для одиночного сообщения
   * `value` имеет приоритет над `payload`; Buffer и строки сохраняются, Uint8Array
   * превращается в Buffer, остальные значения сериализуются утилитой модуля.
   *
   * @param {KafkaSendParams} params Публичный send contract.
   * @returns {KafkaProducerRequest} Запрос KafkaJS.
   * @throws {Error} Если `topic` отсутствует или пуст после trim.
   */
  _normalizeProducerRequest(params) {
    const topic = params.topic;
    if (!topic || String(topic).trim().length === 0) {
      throw new Error('Kafka send requires "topic"');
    }
    for (const option of ['acks', 'compression', 'timeout']) {
      if (Object.prototype.hasOwnProperty.call(params, option)) {
        throw new Error(`Kafka send option "${option}" must be configured at producers.<name>.kafkaJS.${option} for @confluentinc/kafka-javascript`);
      }
    }

    /** @type {KafkaProducerRequest} */
    const request = {
      topic: String(topic).trim(),
      messages: []
    };

    if (Array.isArray(params.messages)) {
      request.messages = params.messages;
    } else {
      const sourceValue = params.value !== undefined ? params.value : params.payload;
      const value = serializeMessageValue(sourceValue, params.json !== false);
      /** @type {Partial<import('@confluentinc/kafka-javascript').KafkaJS.Message>} */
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
      request.messages = [/** @type {import('@confluentinc/kafka-javascript').KafkaJS.Message} */ (message)];
    }

    return request;
  }
}

export {
  KafkaProducerApiManager
};
