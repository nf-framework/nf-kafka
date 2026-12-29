import { KafkaJS } from '@confluentinc/kafka-javascript';
import { KafkaConsumerRegistryManager } from './consumer-registry.js';

const { Kafka } = KafkaJS;

/**
 * Подготовка клиента и закрытие каналов по вызову приложения.
 */
class KafkaLifecycleManager extends KafkaConsumerRegistryManager {
  /**
   * Инициализирует менеджер один раз.
   *
   * Подготавливает конфигурацию, при наличии адресов брокеров создаёт клиент
   * Confluent и загружает интерцепторы из хуков NFJS. Соединения открывают сами каналы.
   *
   * @returns {Promise<void>} Завершается после подготовки клиента и перехватчиков.
   * @throws {Error} Конфигурация клиента или регистрация интерцепторов завершилась ошибкой.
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
   * Сначала отключаются consumer, затем producer и Admin-клиент. Ошибки отключения
   * отдельных каналов записываются в журнал. Зарегистрированные каналы могут
   * создать новые низкоуровневые клиенты при следующем использовании.
   *
   * @returns {Promise<void>} Завершается после остановки и отключения всех созданных ресурсов.
   * @throws {Error} Admin-клиент не удалось отключить.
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
