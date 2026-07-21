/**
 * KafkaJS client config в формате NFJS-модуля.
 *
 * В отличие от чистого KafkaJS поле `brokers` опционально: без брокеров менеджер
 * запускается в пассивном режиме. Помимо массива допускается строка с адресами,
 * разделёнными запятыми; функция-discovery KafkaJS текущим runtime не поддерживается.
 *
 * @typedef {Omit<import('kafkajs').KafkaConfig, 'brokers'> & {
 *   brokers?: import('./common.js').KafkaStringListInput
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
 * @property {KafkaClientConfigInput} [client] Основная конфигурация клиента KafkaJS.
 * @property {import('./common.js').KafkaStringListInput} [brokers] Корневой совместимый алиас `client.brokers`.
 * @property {string} [clientId] Корневой совместимый алиас `client.clientId`.
 * @property {import('kafkajs').AdminConfig} [admin] Настройки KafkaJS Admin client.
 * @property {Record<string, import('kafkajs').ProducerConfig>} [producers] Настройки `default` и именованных producer.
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
