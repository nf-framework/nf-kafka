/**
 * Параметр конфигурации Kafka-топика.
 *
 * Значение приводится к строке при нормализации. `null` и `undefined` превращаются
 * в пустую строку, как это делает существующий runtime-контракт модуля.
 *
 * @typedef {object} KafkaTopicConfigEntryInput
 * @property {string} name Имя настройки Kafka.
 * @property {unknown} [value] Значение настройки до строковой нормализации.
 */

/**
 * Объектное описание топика на входе публичного `ensureTopics` или конфигурации.
 *
 * Каноническое поле — `topic`; `name` поддерживается существующим runtime как
 * совместимый алиас. Некорректные положительные значения числа партиций и фактора
 * репликации заменяются значениями из `topicDefaults`.
 *
 * @typedef {object} KafkaTopicDefinitionInput
 * @property {string} [topic] Каноническое имя топика.
 * @property {string} [name] Совместимый алиас имени топика.
 * @property {number} [numPartitions] Положительное целое число партиций.
 * @property {number} [replicationFactor] Положительный целый фактор репликации.
 * @property {KafkaTopicConfigEntryInput[]} [configEntries] Настройки создаваемого топика.
 */

/**
 * Допустимое краткое или полное описание одного топика.
 *
 * @typedef {string|KafkaTopicDefinitionInput} KafkaTopicInput
 */

/**
 * Вход `ensureTopics`: один топик либо массив описаний.
 *
 * @typedef {KafkaTopicInput|KafkaTopicInput[]} KafkaTopicsInput
 */

/**
 * Значения создания топика по умолчанию.
 *
 * @typedef {object} KafkaTopicDefaults
 * @property {number} [numPartitions] Число партиций; runtime использует `1`, если значение отсутствует или некорректно.
 * @property {number} [replicationFactor] Фактор репликации; runtime использует `1`, если значение отсутствует или некорректно.
 * @property {KafkaTopicConfigEntryInput[]} [configEntries] Настройки, добавляемые топику без собственного списка.
 */

/**
 * Нормализованное описание, которое передаётся KafkaJS Admin API.
 *
 * @typedef {object} KafkaNormalizedTopicDefinition
 * @property {string} topic Непустое имя топика без окружающих пробелов.
 * @property {number} numPartitions Положительное целое число партиций.
 * @property {number} replicationFactor Положительный целый фактор репликации.
 * @property {Array<{name: string, value: string}>} configEntries Строковые параметры Kafka.
 */

/**
 * Опции проверки и создания топиков.
 *
 * @typedef {object} KafkaEnsureTopicsOptions
 * @property {boolean} [force] Игнорировать локальный кэш уже проверенных имён и снова запросить Kafka Admin API.
 */

/**
 * Результат проверки топиков.
 *
 * При отключённом `autoCreateTopics` устанавливается `skipped`. Если все имена уже
 * были проверены текущим менеджером и `force` не задан, устанавливается `cached`.
 * В обоих случаях `created` и `existing` остаются массивами строк.
 *
 * @typedef {object} KafkaEnsureTopicsResult
 * @property {string[]} created Топики, созданные текущим вызовом.
 * @property {string[]} existing Топики, уже существовавшие либо найденные в локальном кэше.
 * @property {boolean} [skipped] Проверка пропущена, потому что автосоздание отключено.
 * @property {boolean} [cached] Kafka Admin API не вызывался, потому что все имена уже проверены.
 */

export {};
