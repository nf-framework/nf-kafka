import { KafkaJS } from '@confluentinc/kafka-javascript';
import { KafkaConsumerRegistryManager } from './consumer-registry.js';

const { Kafka } = KafkaJS;

/**
 * Инициализация клиента и закрытие ресурсов по вызову приложения.
 */
class KafkaLifecycleManager extends KafkaConsumerRegistryManager {
  /**
   * Инициализирует менеджер один раз.
   *
   * Настраивает Confluent client и загружает перехватчики приложения.
   * Повторный вызов после успешного завершения ничего не делает.
   *
   * @returns {Promise<void>} Завершается после подготовки клиента и перехватчиков.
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
}

export {
  KafkaLifecycleManager
};
