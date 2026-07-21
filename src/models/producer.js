/**
 * Опции создания именованного producer-канала.
 *
 * @typedef {object} KafkaCreateProducerOptions
 * @property {boolean} [autoConnect] Подключить producer сразу. Для нового producer значение по умолчанию — `true`; для существующего канала подключение выполняется только при явном `true`.
 * @property {import('kafkajs').ProducerConfig} [producer] Настройки KafkaJS, перекрывающие `config.producers.default` и настройки именованного producer.
 */

/**
 * Параметры конструктора публичной обёртки `KafkaProducer`.
 * Обычно объект создаёт `KafkaManager.createProducer`, а не прикладной код.
 *
 * @typedef {object} KafkaProducerConstructorOptions
 * @property {import('../manager.js').KafkaManager} manager Владеющий менеджер.
 * @property {string} name Имя producer в реестре менеджера.
 * @property {import('kafkajs').Producer} producer Низкоуровневый KafkaJS producer.
 * @property {boolean} [autoConnect] Разрешить автоматическое подключение перед отправкой.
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
 * @property {import('kafkajs').Message[]} [messages] Готовые сообщения KafkaJS без дополнительной сериализации.
 * @property {unknown} [value] Значение одиночного сообщения.
 * @property {unknown} [payload] Совместимый алиас `value`.
 * @property {unknown} [key] Ключ одиночного сообщения; сериализуется без JSON.
 * @property {import('kafkajs').IHeaders} [headers] Заголовки одиночного сообщения.
 * @property {number} [partition] Явный номер партиции.
 * @property {string} [timestamp] Timestamp сообщения в формате KafkaJS.
 * @property {boolean} [json] Использовать JSON для нестрокового значения; по умолчанию `true`.
 * @property {number} [acks] Требуемое число подтверждений Kafka.
 * @property {number} [timeout] Тайм-аут отправки в миллисекундах.
 * @property {import('kafkajs').CompressionTypes} [compression] Алгоритм сжатия KafkaJS.
 */

/**
 * Нормализованный запрос низкоуровневому producer.
 *
 * @typedef {import('kafkajs').ProducerRecord} KafkaProducerRequest
 */

/**
 * Метаданные записанных партиций, возвращаемые KafkaJS.
 *
 * @typedef {import('kafkajs').RecordMetadata[]} KafkaProducerResponse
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
 * @property {import('kafkajs').Message[]} messages Текущий массив сообщений.
 * @property {KafkaProducerRequest} request Полный запрос KafkaJS.
 * @property {KafkaProducerResponse|null} response Ответ после успешной отправки.
 * @property {unknown|null} error Ошибка текущего pipeline либо `null`.
 * @property {Record<string, unknown>} metadata Свободные технические данные совместных интерцепторов.
 */

export {};
