class KafkaProducer {
  constructor({ manager, name, producer, autoConnect = true }) {
    this.manager = manager;
    this.name = name;
    this.producer = producer;
    this.autoConnect = autoConnect;
    this.connected = false;
  }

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

  async send(params) {
    return this.manager.send({
      ...params,
      producer: this.name
    });
  }

  async sendJSON(params) {
    return this.manager.send({
      ...params,
      producer: this.name,
      json: true
    });
  }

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
