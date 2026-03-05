let kafka = null;

function setKafkaInternal(instance) {
  kafka = instance || null;
}

function getKafka() {
  if (!kafka) {
    throw new Error('@nfjs/kafka is not initialized');
  }
  return kafka;
}

export {
  setKafkaInternal,
  getKafka
};
