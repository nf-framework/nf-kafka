/**
 * Конфигурация Confluent client в формате NFJS-модуля.
 *
 * KafkaJS-совместимые поля помещаются в `kafkaJS`, нативные поля `librdkafka`
 * остаются на верхнем уровне. `kafkaJS.brokers` опционально только для пассивного
 * режима и должно быть массивом непустых строк. Альтернатива — нативная строка
 * `bootstrap.servers` на верхнем уровне.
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
 * Это тот же набор, что у `createConsumer`, дополненный `topicDefaults`, которые
 * используются при предварительном создании топиков из конфигурации.
 *
 * @typedef {import('./consumer.js').KafkaCreateConsumerOptions & {
 *   topicDefaults?: import('./topic.js').KafkaTopicDefaults
 * }} KafkaConsumerPreset
 */

/**
 * Полная конфигурация `@nfjs/kafka` из `config.json`.
 *
 * Модель описывает уже загруженный модуль. Его загрузкой управляет
 * `@nfjs/core.modules.disabled`, поэтому отдельного lifecycle-флага здесь нет.
 *
 * @typedef {object} KafkaModuleConfig
 * @property {KafkaClientConfigInput} [client] Общие KafkaJS-compatible и нативные настройки Confluent client.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.AdminConstructorConfig} [admin] Настройки Confluent Admin client.
 * @property {Record<string, import('@confluentinc/kafka-javascript').KafkaJS.ProducerConstructorConfig>} [producers] Настройки `default` и именованных producer.
 * @property {Record<string, KafkaConsumerPreset>} [consumers] Настройки `default` и именованных consumer.
 * @property {import('./topic.js').KafkaTopicInput[]} [topics] Топики для предварительной проверки/создания.
 * @property {import('./topic.js').KafkaTopicDefaults} [topicDefaults] Значения создания топиков по умолчанию.
 * @property {boolean} [autoCreateTopics] Проверять и создавать отсутствующие топики.
 * @property {boolean} [autoCreateTopicsFailFast] Прерывать инициализацию при ошибке предварительного создания.
 * @property {boolean} [hookConsumersFailFast] Прерывать инициализацию при первой ошибке consumer из hook.
 * @property {boolean} [autoShutdown] Подписаться на `SIGINT`/`SIGTERM`; по умолчанию включено.
 */

/**
 * Параметры конструктора `KafkaManager`.
 *
 * @typedef {object} KafkaManagerOptions
 * @property {KafkaModuleConfig} [config] Конфигурация модуля.
 * @property {import('./common.js').KafkaLogger} logger NFJS-логгер.
 * @property {import('./common.js').KafkaHookApi} [api] API обработки NFJS hooks.
 */

/**
 * Metadata загрузки NFJS-модуля.
 *
 * @typedef {object} KafkaNfModuleMeta
 * @property {{after: string[]}} require Порядок относительно других NFJS-модулей.
 */

export {};
