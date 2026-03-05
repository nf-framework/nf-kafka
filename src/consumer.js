import { isObject, normalizeStringArray } from './utils.js';

class KafkaConsumer {
  constructor({
    manager,
    name,
    consumer,
    groupId,
    topics = [],
    handler,
    parseJson = true,
    subscribeOptions = {},
    runOptions = {}
  }) {
    this.manager = manager;
    this.name = name;
    this.consumer = consumer;
    this.groupId = groupId;
    this.topics = topics;
    this.handler = handler;
    this.parseJson = parseJson;
    this.subscribeOptions = subscribeOptions;
    this.runOptions = runOptions;
    this.connected = false;
    this.subscribed = false;
    this.running = false;
    this.paused = false;
    this.pausedTopics = [];
  }

  async connect() {
    if (this.connected) {
      return;
    }
    await this.consumer.connect();
    this.connected = true;
    this.manager._log('debug', '[nf-kafka] consumer connected', {
      consumer: this.name,
      groupId: this.groupId
    });
  }

  async subscribe(topics = this.topics, options = this.subscribeOptions) {
    const preparedTopics = normalizeStringArray(topics);
    if (preparedTopics.length === 0) {
      throw new Error(`Kafka consumer "${this.name}" has no topics to subscribe`);
    }

    await this.connect();
    for (const topic of preparedTopics) {
      await this.consumer.subscribe({
        topic,
        ...(options || {})
      });
    }
    this.topics = preparedTopics;
    this.subscribed = true;
    this.manager._log('debug', '[nf-kafka] consumer subscribed', {
      consumer: this.name,
      groupId: this.groupId,
      topics: preparedTopics
    });
  }

  async run({ handler, parseJson, run } = {}) {
    if (this.running) {
      return;
    }

    if (handler) {
      this.handler = handler;
    }
    if (typeof parseJson === 'boolean') {
      this.parseJson = parseJson;
    }
    if (isObject(run)) {
      this.runOptions = {
        ...this.runOptions,
        ...run
      };
    }

    if (!this.handler && !this.runOptions.eachMessage && !this.runOptions.eachBatch) {
      throw new Error(`Kafka consumer "${this.name}" requires handler or run.eachMessage/eachBatch`);
    }

    await this.connect();
    if (!this.subscribed) {
      await this.subscribe(this.topics, this.subscribeOptions);
    }

    const runOptions = {
      ...this.runOptions
    };

    if (!runOptions.eachMessage && !runOptions.eachBatch) {
      runOptions.eachMessage = async (params) => this.manager._handleConsumerMessage({
        consumerName: this.name,
        groupId: this.groupId,
        parseJson: this.parseJson,
        handler: this.handler,
        ...params
      });
    }

    await this.consumer.run(runOptions);
    this.running = true;
    this.manager._log('info', '[nf-kafka] consumer started', {
      consumer: this.name,
      groupId: this.groupId,
      topics: this.topics
    });
  }

  async start() {
    await this.run();
  }

  async pause(topics = this.topics) {
    if (!this.running) {
      return;
    }

    const preparedTopics = normalizeStringArray(topics);
    if (preparedTopics.length === 0) {
      return;
    }

    this.consumer.pause(preparedTopics.map((topic) => ({ topic })));
    this.paused = true;
    this.pausedTopics = preparedTopics;

    this.manager._log('info', '[nf-kafka] consumer paused', {
      consumer: this.name,
      groupId: this.groupId,
      topics: preparedTopics
    });
  }

  async resume(topics = this.pausedTopics.length > 0 ? this.pausedTopics : this.topics) {
    if (!this.running) {
      return;
    }

    const preparedTopics = normalizeStringArray(topics);
    if (preparedTopics.length === 0) {
      return;
    }

    this.consumer.resume(preparedTopics.map((topic) => ({ topic })));
    this.paused = false;
    this.pausedTopics = [];

    this.manager._log('info', '[nf-kafka] consumer resumed', {
      consumer: this.name,
      groupId: this.groupId,
      topics: preparedTopics
    });
  }

  async restart() {
    if (this.running) {
      await this.stop();
    }
    await this.run();
  }

  async stop() {
    if (!this.running) {
      return;
    }
    await this.consumer.stop();
    this.running = false;
    this.paused = false;
    this.pausedTopics = [];
    this.manager._log('info', '[nf-kafka] consumer stopped', {
      consumer: this.name,
      groupId: this.groupId
    });
  }

  async disconnect() {
    if (this.running) {
      await this.stop();
    }
    if (!this.connected) {
      return;
    }
    await this.consumer.disconnect();
    this.connected = false;
    this.subscribed = false;
    this.paused = false;
    this.pausedTopics = [];
    this.manager._log('debug', '[nf-kafka] consumer disconnected', {
      consumer: this.name,
      groupId: this.groupId
    });
  }
}

export {
  KafkaConsumer
};
