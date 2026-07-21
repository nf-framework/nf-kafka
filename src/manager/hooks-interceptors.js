import { KafkaManagerBase } from './base.js';
import {
  createConsumerInterceptorEntry,
  createProducerInterceptorEntry,
  runConsumerInterceptors,
  runProducerInterceptors
} from '../interceptors.js';

/**
 * @typedef {import('../models/interceptor.js').KafkaProducerInterceptor} KafkaProducerInterceptor
 * @typedef {import('../models/interceptor.js').KafkaProducerInterceptorOptions} KafkaProducerInterceptorOptions
 * @typedef {import('../models/interceptor.js').KafkaProducerInterceptorStage} KafkaProducerInterceptorStage
 * @typedef {import('../models/interceptor.js').KafkaProducerContextPatch} KafkaProducerContextPatch
 * @typedef {import('../models/interceptor.js').KafkaConsumerInterceptor} KafkaConsumerInterceptor
 * @typedef {import('../models/interceptor.js').KafkaConsumerInterceptorOptions} KafkaConsumerInterceptorOptions
 * @typedef {import('../models/interceptor.js').KafkaConsumerInterceptorStage} KafkaConsumerInterceptorStage
 * @typedef {import('../models/common.js').KafkaRegistrationDisposer} KafkaRegistrationDisposer
 */

/**
 * Внутренний слой реестров и выполнения producer/consumer interceptors.
 */
class KafkaHooksInterceptorsManager extends KafkaManagerBase {
  /**
   * Создаёт facade для NFJS hooks регистрации интерцепторов.
   *
   * @returns {import('../models/interceptor.js').KafkaInterceptorRegistry} Реестр, привязанный к текущему manager-у.
   */
  createInterceptorRegistry() {
    return {
      /**
       * Регистрирует producer interceptor в текущем менеджере.
       *
       * @param {KafkaProducerInterceptor} interceptor Объект стадий либо сокращённый callback `beforeSend`.
       * @param {KafkaProducerInterceptorOptions} [options] Фильтры и параметры регистрации.
       * @returns {KafkaRegistrationDisposer} Функция удаления именно этой регистрации.
       */
      addProducerInterceptor: (interceptor, options) => this.registerProducerInterceptor(interceptor, options),
      /**
       * Регистрирует consumer interceptor в текущем менеджере.
       *
       * @param {KafkaConsumerInterceptor} interceptor Объект стадий либо сокращённый callback `beforeHandle`.
       * @param {KafkaConsumerInterceptorOptions} [options] Фильтры и параметры регистрации.
       * @returns {KafkaRegistrationDisposer} Функция удаления именно этой регистрации.
       */
      addConsumerInterceptor: (interceptor, options) => this.registerConsumerInterceptor(interceptor, options)
    };
  }

  /**
   * Добавляет producer interceptor в конец pipeline.
   *
   * Порядок регистрации является порядком выполнения. Возвращённая функция удаляет
   * только эту запись и безопасна при повторном вызове.
   *
   * @param {KafkaProducerInterceptor} interceptor Объект hooks либо сокращённый `beforeSend` callback.
   * @param {KafkaProducerInterceptorOptions} [options] Фильтры, имеющие приоритет над полями interceptor.
   * @returns {KafkaRegistrationDisposer} Функция отмены регистрации.
   */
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

  /**
   * Добавляет consumer interceptor в конец pipeline.
   *
   * @param {KafkaConsumerInterceptor} interceptor Объект hooks либо сокращённый `beforeHandle` callback.
   * @param {KafkaConsumerInterceptorOptions} [options] Фильтры регистрации.
   * @returns {KafkaRegistrationDisposer} Функция отмены регистрации.
   */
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

  /**
   * Выполняет один этап producer pipeline.
   *
   * @param {KafkaProducerInterceptorStage} stage Имя этапа.
   * @param {import('../models/producer.js').KafkaProducerContext} context Изменяемый контекст отправки.
   * @param {boolean} [swallowErrors] Подавлять ошибки интерцепторов после логирования.
   * @returns {Promise<void>} Завершается после выполнения выбранной producer-стадии.
   */
  async _runProducerStage(stage, context, swallowErrors = false) {
    await runProducerInterceptors({
      stage,
      entries: this.producerInterceptors,
      context,
      log: this._log.bind(this),
      swallowErrors
    });
  }

  /**
   * Выполняет один этап consumer pipeline.
   *
   * @param {KafkaConsumerInterceptorStage} stage Имя этапа.
   * @param {import('../models/consumer.js').KafkaConsumerMessageContext} context Изменяемый контекст сообщения.
   * @param {boolean} [swallowErrors] Подавлять ошибки интерцепторов после логирования.
   * @returns {Promise<void>} Завершается после выполнения выбранной consumer-стадии.
   */
  async _runConsumerStage(stage, context, swallowErrors = false) {
    await runConsumerInterceptors({
      stage,
      entries: this.consumerInterceptors,
      context,
      log: this._log.bind(this),
      swallowErrors
    });
  }

  /**
   * Выполняет NFJS hooks, которые расширяют producer/consumer pipeline.
   *
   * Hooks вызываются последовательно в фиксированном порядке: общий, producer,
   * consumer. При отсутствии `api.processHooks` метод ничего не делает.
   *
   * @returns {Promise<void>} Завершается после обработки NFJS hooks либо немедленно при отсутствии hook API.
   */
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

  /**
   * Создаёт KafkaJS `logCreator`, перенаправляющий записи в NFJS logger.
   *
   * Служебные поля `message`, `logger` и `timestamp` удаляются из metadata, чтобы
   * не дублировать текст и внутренние объекты KafkaJS.
   *
   * @returns {import('kafkajs').logCreator} Фабрика KafkaJS logger callback.
   */
  _createKafkaJsLogCreator() {
    /** @type {Record<string, import('../models/common.js').KafkaLogLevel>} */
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
      /** @type {Record<string, unknown>} */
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
  KafkaHooksInterceptorsManager
};
