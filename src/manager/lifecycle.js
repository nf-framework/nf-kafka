import { KafkaJS } from '@confluentinc/kafka-javascript';
import { KafkaConsumerRegistryManager } from './consumer-registry.js';

const { Kafka } = KafkaJS;

/**
 * Финальный внутренний слой инициализации, NFJS consumer hooks и shutdown lifecycle.
 */
class KafkaLifecycleManager extends KafkaConsumerRegistryManager {
  /**
   * Инициализирует менеджер один раз.
   *
   * Порядок является частью lifecycle-контракта: создаётся Confluent client или
   * пассивный режим, загружаются interceptors, проверяются configured topics,
   * загружаются consumer hooks, затем устанавливаются process listeners.
   * Повторный вызов после успешного завершения ничего не делает.
   *
   * @returns {Promise<void>} Завершается после подготовки client-а, hooks, топиков и auto-start consumers.
   */
  async init() {
    if (this.initialized) {
      return;
    }

    this.clientConfig = this._buildClientConfig();
    if (this._hasConfiguredClient()) {
      this.kafka = new Kafka(this.clientConfig);
      const kafkaJS = this.clientConfig.kafkaJS;
      this._log('info', '[nf-kafka] manager initialized', {
        clientId: kafkaJS?.clientId || this.clientConfig['client.id'] || 'rdkafka',
        brokers: kafkaJS?.brokers || this.clientConfig['bootstrap.servers']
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

  /**
   * Закрывает все созданные Confluent Kafka-ресурсы.
   *
   * Сначала отключаются consumer, затем producer, затем Admin client. Реестры и
   * флаг `initialized` сохраняются. Обёртки пересоздают одноразовые низкоуровневые
   * Confluent clients при следующем подключении.
   *
   * @returns {Promise<void>} Завершается после остановки и отключения всех созданных ресурсов.
   */
  async close() {
    await this.disconnectConsumers();
    await this.disconnectProducers();
    await this.disconnectAdmin();
  }

  /**
   * Выполняет hook `kafkaConsumers` и запускает собранные декларации.
   *
   * Итоговый fail-fast включается глобальной конфигурацией либо любой add-операцией
   * registry. При пустой очереди Kafka client не запрашивается.
   *
   * @returns {Promise<void>} Завершается после регистрации и запуска накопленных hook-деклараций.
   */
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

  /**
   * Один раз устанавливает graceful shutdown handlers процесса.
   *
   * На `SIGINT` и `SIGTERM` менеджер пытается закрыть ресурсы, логирует ошибку
   * закрытия и в любом случае завершает процесс с кодом `0`, как в исходном
   * lifecycle-контракте пакета.
   *
   * @returns {void} Обработчики сигналов сохраняются непосредственно в объекте `process`.
   */
  _attachProcessListeners() {
    if (this.processListenersAttached) {
      return;
    }

    /**
     * Закрывает Kafka-ресурсы после получения сигнала завершения процесса.
     *
     * @param {'SIGINT'|'SIGTERM'} signal Полученный системный сигнал.
     * @returns {Promise<void>} Завершается после попытки закрыть ресурсы manager-а.
     */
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
}

export {
  KafkaLifecycleManager
};
