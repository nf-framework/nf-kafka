/**
 * Конфигурация Confluent client в формате NFJS-модуля.
 *
 * KafkaJS-совместимые поля помещаются в `kafkaJS`, нативные поля `librdkafka`
 * остаются на верхнем уровне. Адреса брокеров задаются массивом `kafkaJS.brokers`
 * или строкой `bootstrap.servers`. При отсутствии адресов менеджер работает в пассивном режиме.
 *
 * @typedef {Omit<import('@confluentinc/kafka-javascript').KafkaJS.CommonConstructorConfig, 'kafkaJS'> & {
 *   kafkaJS?: Omit<import('@confluentinc/kafka-javascript').KafkaJS.KafkaConfig, 'brokers'> & {
 *     brokers?: string[]
 *   }
 * }} KafkaClientConfigInput
 */

/**
 * Именованная конфигурация consumer.
 *
 * Поля совпадают с параметрами `createConsumer`. Проверка топиков через `ensureTopics`
 * использует общие `topicDefaults` модуля.
 *
 * @typedef {import('./consumer.js').KafkaCreateConsumerOptions & {
 *   topicDefaults?: import('./topic.js').KafkaTopicDefaults
 * }} KafkaConsumerPreset
 */

/**
 * Конфигурация, которую приложение передаёт в `initKafka`.
 *
 * @typedef {object} KafkaModuleConfig
 * @property {KafkaClientConfigInput} [client] Общие KafkaJS-compatible и нативные настройки Confluent client.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.AdminConstructorConfig} [admin] Настройки Confluent Admin client.
 * @property {Record<string, import('@confluentinc/kafka-javascript').KafkaJS.ProducerConstructorConfig>} [producers] Настройки `default` и именованных producer.
 * @property {Record<string, KafkaConsumerPreset>} [consumers] Настройки `default` и именованных consumer.
 * @property {import('./topic.js').KafkaTopicDefaults} [topicDefaults] Значения создания топиков по умолчанию.
 */

/**
 * Параметры конструктора `KafkaManager`.
 *
 * @typedef {object} KafkaManagerOptions
 * @property {KafkaModuleConfig} [config] Конфигурация модуля.
 * @property {import('./common.js').KafkaLogger} logger NFJS-логгер.
 * @property {import('./common.js').KafkaHookApi} [api] API обработки NFJS hooks.
 */

export {};
