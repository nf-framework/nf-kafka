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
 * Регистрация интерцепторов отправки и потребления, вызов хуков NFJS и журналирование SDK.
 */
class KafkaHooksInterceptorsManager extends KafkaManagerBase {
  /**
   * Даёт хукам NFJS доступ к регистрации интерцепторов менеджера.
   *
   * @returns {import('../models/interceptor.js').KafkaInterceptorRegistry} Методы регистрации для текущего менеджера.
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
   * Добавляет интерцептор отправки в конец очереди вызова.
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
   * Добавляет интерцептор потребления в конец очереди вызова.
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
   * Вызывает интерцепторы на одном этапе отправки.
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
   * Вызывает интерцепторы на одном этапе обработки сообщения.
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
   * @returns {Promise<void>} Завершается после регистрации интерцепторов из доступных хуков NFJS.
   * @throws {unknown} Ошибка выполнения хука, из-за которой инициализация менеджера прерывается.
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
   * Создаёт Confluent KafkaJS-compatible logger, перенаправляющий записи в NFJS.
   *
   * Адаптер поддерживает `namespace` и `setLogLevel`, потому что Confluent client
   * использует logger-объект вместо KafkaJS `logCreator`. Числовые уровни следуют
   * `KafkaJS.logLevel`: `0` отключает вывод, `4` разрешает debug.
   *
   * @returns {import('@confluentinc/kafka-javascript').KafkaJS.Logger} Logger для `client.kafkaJS.logger`.
   */
  _createKafkaJsLogger() {
    /**
     * Создаёт адаптер журналирования для указанной области SDK.
     *
     * @param {import('../models/common.js').KafkaLogger} logger NFJS logger текущей области.
     * @param {string|null} namespace Диагностическое пространство имён.
     * @param {number} initialLevel Начальный уровень Confluent.
     * @returns {import('@confluentinc/kafka-javascript').KafkaJS.Logger} Адаптер области.
     */
    const createAdapter = (logger, namespace, initialLevel) => {
      let currentLevel = initialLevel;
      /**
       * Записывает сообщение, если текущий Confluent log level разрешает его.
       *
       * @param {number} severity Числовой уровень Confluent.
       * @param {import('../models/common.js').KafkaLogLevel} level Уровень NFJS.
       * @param {string} message Текст сообщения.
       * @param {object} [extra] Метаданные Confluent.
       * @returns {void} Запись передаётся внешнему logger-у.
       */
      const write = (severity, level, message, extra) => {
        if (currentLevel < severity) {
          return;
        }
        logger.log(level, `[confluent-kafka] ${message}`, {
          ...(namespace ? { namespace } : {}),
          ...(extra || {})
        });
      };

      return {
        info: (message, extra) => write(3, 'info', message, extra),
        error: (message, extra) => write(1, 'error', message, extra),
        warn: (message, extra) => write(2, 'warn', message, extra),
        debug: (message, extra) => write(4, 'debug', message, extra),
        namespace: (childNamespace, logLevel = currentLevel) => {
          const preparedNamespace = namespace
            ? `${namespace}:${childNamespace}`
            : childNamespace;
          const childLogger = typeof logger.scope === 'function'
            ? logger.scope(childNamespace)
            : logger;
          return createAdapter(childLogger, preparedNamespace, logLevel);
        },
        setLogLevel: (logLevel) => {
          currentLevel = logLevel;
        }
      };
    };

    return createAdapter(this.kafkaJsLogger, null, 3);
  }
}

export {
  KafkaHooksInterceptorsManager
};
