import { api, config } from '@nfjs/core';
import { getLogger } from '@nfjs/logger';
import { KafkaManager } from './src/manager.js';
import { setKafkaInternal } from './src/runtime.js';

const meta = {
  require: {
    after: ['@nfjs/logger']
  }
};

async function init() {
  const moduleConfig = config?.['@nfjs/kafka'] || {};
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
