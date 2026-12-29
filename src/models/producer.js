/**
 * Опции создания именованного producer-канала.
 *
 * @typedef {object} KafkaCreateProducerOptions
 * @property {boolean} [autoConnect] Подключить producer сразу. Для нового producer значение по умолчанию — `true`; для существующего канала подключение выполняется только при явном `true`.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.ProducerConstructorConfig} [producer] KafkaJS-compatible блок `kafkaJS` и нативные настройки, перекрывающие presets.
 */

/**
 * Параметры конструктора публичной обёртки `KafkaProducer`.
 * Обычно объект создаёт `KafkaManager.createProducer`, а не прикладной код.
 *
 * @typedef {object} KafkaProducerConstructorOptions
 * @property {import('../manager.js').KafkaManager} manager Владеющий менеджер.
 * @property {string} name Имя producer в реестре менеджера.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.Producer} producer Первый низкоуровневый Confluent producer.
 * @property {() => import('@confluentinc/kafka-javascript').KafkaJS.Producer} createProducer Фабрика для повторного подключения после disconnect.
 * @property {boolean} [autoConnect] Режим автоматического подключения канала. Явная отправка при необходимости подключает его.
 */

/**
 * Параметры отправки сообщения через `KafkaManager.send`.
 *
 * Можно передать готовый массив KafkaJS `messages` либо поля одного сообщения.
 * При наличии `messages` одиночные `value`, `payload`, `key`, `headers`, `partition`
 * и `timestamp` не используются. `value` имеет приоритет над совместимым алиасом
 * `payload`. Объекты сериализуются в JSON, если `json` явно не равен `false`.
 *
 * @typedef {object} KafkaSendParams
 * @property {string} topic Имя Kafka-топика; пустое значение приводит к ошибке.
 * @property {string} [producer] Имя producer-канала.
 * @property {string} [producerName] Совместимый алиас имени producer; используется, если `producer` не задан.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.Message[]} [messages] Готовые сообщения KafkaJS без дополнительной сериализации.
 * @property {unknown} [value] Значение одиночного сообщения.
 * @property {unknown} [payload] Совместимый алиас `value`.
 * @property {unknown} [key] Ключ одиночного сообщения; сериализуется без JSON.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.IHeaders} [headers] Заголовки одиночного сообщения.
 * @property {number} [partition] Явный номер партиции.
 * @property {string} [timestamp] Timestamp сообщения в формате KafkaJS.
 * @property {boolean} [json] Использовать JSON для нестрокового значения; по умолчанию `true`.
 */

/**
 * Нормализованный запрос низкоуровневому producer.
 *
 * @typedef {import('@confluentinc/kafka-javascript').KafkaJS.ProducerRecord} KafkaProducerRequest
 */

/**
 * Метаданные записанных партиций, возвращаемые KafkaJS.
 *
 * @typedef {import('@confluentinc/kafka-javascript').KafkaJS.RecordMetadata[]} KafkaProducerResponse
 */

/**
 * Изменяемый контекст producer pipeline.
 *
 * `beforeSend` может менять объект напрямую или вернуть частичное обновление.
 * После отправки `response` содержит метаданные KafkaJS. При ошибке исходное
 * исключение помещается в `error`, затем вызываются `onError`-интерцепторы.
 *
 * @typedef {object} KafkaProducerContext
 * @property {import('../manager.js').KafkaManager} manager Менеджер, выполняющий отправку.
 * @property {string} producerName Имя producer-канала.
 * @property {import('../producer.js').KafkaProducer} producer Обёртка producer.
 * @property {string} topic Текущее имя топика.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.Message[]} messages Текущий массив сообщений.
 * @property {KafkaProducerRequest} request Полный запрос KafkaJS.
 * @property {KafkaProducerResponse|null} response Ответ после успешной отправки.
 * @property {unknown|null} error Ошибка текущего pipeline либо `null`.
 * @property {Record<string, unknown>} metadata Свободные технические данные совместных интерцепторов.
 */

export {};
