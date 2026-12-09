import { api, config } from '@nfjs/core';
import { getLogger } from '@nfjs/logger';
import { KafkaManager } from './src/manager.js';
import { setKafkaInternal } from './src/runtime.js';

/**
 * Порядок загрузки NFJS-модуля.
 *
 * Kafka инициализируется после logger, потому что собственные lifecycle-сообщения
 * и Confluent logger adapter требуют готовый `@nfjs/logger`.
 *
 * @type {import('./src/models/config.js').KafkaNfModuleMeta}
 */
const meta = {
  require: {
    after: ['@nfjs/logger']
  }
};

/**
 * Инициализирует singleton KafkaManager в NFJS runtime.
 *
 * Конфигурация читается из секции `@nfjs/kafka`. Singleton публикуется только после
 * успешного `manager.init`, поэтому прикладной `getKafka()` не увидит частично
 * инициализированный экземпляр.
 *
 * @returns {Promise<void>} Завершается после инициализации manager-а и публикации package-local singleton.
 */
async function init() {
  const moduleConfig = /** @type {import('./src/models/config.js').KafkaModuleConfig} */ (
    config?.['@nfjs/kafka'] || {}
  );
  const baseLogger = getLogger('kafka');

  const instance = new KafkaManager({
    config: moduleConfig,
    logger: baseLogger,
    api
  });
  await instance.init();
  setKafkaInternal(instance);
}

export {
  meta,
  init
};
