/**
 * Уровни, которые Kafka-модуль передаёт логгеру NFJS.
 *
 * @typedef {'error'|'warn'|'info'|'debug'} KafkaLogLevel
 */

/**
 * Минимальный контракт логгера, необходимый Kafka-модулю.
 *
 * Через `log` проходят сообщения менеджера и клиента Confluent. При наличии `scope`
 * клиентские сообщения передаются в дочернюю область логгера.
 *
 * @typedef {object} KafkaLogger
 * @property {(level: KafkaLogLevel, message: string, metadata?: unknown) => void} log Записывает сообщение с необязательными структурированными метаданными.
 * @property {(scope: string) => KafkaLogger} [scope] Создаёт логгер для вложенной области.
 */

/**
 * Контракт hook API из `@nfjs/core`, который реально использует модуль.
 *
 * Первый дополнительный аргумент — текущий `KafkaManager`, второй — registry,
 * через который расширяющий модуль регистрирует обработчики или интерцепторы.
 *
 * @typedef {object} KafkaHookApi
 * @property {(hookName: string, manager: unknown, registry: import('./interceptor.js').KafkaInterceptorRegistry) => void|Promise<void>} [processHooks] Вызывает хуки NFJS регистрации интерцепторов.
 */

/**
 * Функция отмены ранее выполненной регистрации интерцептора.
 * Повторный вызов безопасен и ничего не делает.
 *
 * @callback KafkaRegistrationDisposer
 * @returns {void} Регистрация удаляется на месте; отдельный результат не создаётся.
 */

/**
 * Строка или массив строк, принимаемые методами нормализации топиков.
 * Пустые элементы и пробелы удаляются до обращения к KafkaJS.
 *
 * @typedef {string|string[]} KafkaStringListInput
 */

export {};
