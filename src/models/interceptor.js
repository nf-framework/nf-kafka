/**
 * Этап producer pipeline.
 *
 * @typedef {'beforeSend'|'afterSend'|'onError'} KafkaProducerInterceptorStage
 */

/**
 * Этап consumer pipeline.
 *
 * @typedef {'beforeHandle'|'afterHandle'|'onError'|'onParseError'} KafkaConsumerInterceptorStage
 */

/**
 * Строковый фильтр: одно точное значение либо массив допустимых значений.
 *
 * @typedef {string|string[]} KafkaInterceptorStringFilter
 */

/**
 * Частичное обновление producer context, возвращаемое `beforeSend`.
 *
 * Runtime объединяет верхний уровень с контекстом, отдельно объединяет `request`
 * и синхронизирует верхнеуровневые `topic` и `messages`, если они возвращены.
 *
 * @typedef {Partial<import('./producer.js').KafkaProducerContext> & {
 *   request?: Partial<import('./producer.js').KafkaProducerRequest>,
 *   topic?: string,
 *   messages?: import('@confluentinc/kafka-javascript').KafkaJS.Message[]
 * }} KafkaProducerContextPatch
 */

/**
 * Producer interceptor в объектной форме.
 *
 * `onBeforeSend` и `onAfterSend` — совместимые алиасы. Возвращаемое значение
 * учитывается только у `beforeSend`; остальные hooks меняют контекст напрямую.
 *
 * @typedef {object} KafkaProducerInterceptorObject
 * @property {string} [name] Диагностическое имя.
 * @property {KafkaInterceptorStringFilter} [producer] Фильтр по имени producer.
 * @property {KafkaInterceptorStringFilter} [topic] Фильтр по топику.
 * @property {KafkaInterceptorStringFilter} [topics] Дополнительный фильтр по списку топиков.
 * @property {(context: import('./producer.js').KafkaProducerContext) => boolean} [match] Произвольный синхронный predicate.
 * @property {(context: import('./producer.js').KafkaProducerContext) => void|KafkaProducerContextPatch|Promise<void|KafkaProducerContextPatch>} [beforeSend] Hook до отправки.
 * @property {(context: import('./producer.js').KafkaProducerContext) => void|KafkaProducerContextPatch|Promise<void|KafkaProducerContextPatch>} [onBeforeSend] Алиас `beforeSend`.
 * @property {(context: import('./producer.js').KafkaProducerContext) => unknown|Promise<unknown>} [afterSend] Hook после успешной отправки.
 * @property {(context: import('./producer.js').KafkaProducerContext) => unknown|Promise<unknown>} [onAfterSend] Алиас `afterSend`.
 * @property {(context: import('./producer.js').KafkaProducerContext) => unknown|Promise<unknown>} [onError] Hook ошибки; его собственная ошибка подавляется менеджером.
 */

/**
 * Producer interceptor: объект либо сокращённая функция `beforeSend`.
 *
 * @typedef {KafkaProducerInterceptorObject|NonNullable<KafkaProducerInterceptorObject['beforeSend']>} KafkaProducerInterceptor
 */

/**
 * Фильтры, задаваемые отдельно при регистрации producer interceptor.
 * Они имеют приоритет над одноимёнными полями объекта interceptor.
 *
 * @typedef {object} KafkaProducerInterceptorOptions
 * @property {string} [name] Диагностическое имя.
 * @property {KafkaInterceptorStringFilter} [producer] Фильтр producer.
 * @property {KafkaInterceptorStringFilter} [topic] Фильтр одного/нескольких топиков.
 * @property {KafkaInterceptorStringFilter} [topics] Фильтр списка топиков.
 * @property {(context: import('./producer.js').KafkaProducerContext) => boolean} [match] Пользовательский predicate.
 */

/**
 * Нормализованная запись внутреннего реестра producer interceptors.
 *
 * @typedef {KafkaProducerInterceptorObject & {id: number, name: string}} KafkaProducerInterceptorEntry
 */

/**
 * Частичное обновление consumer context, возвращаемое `beforeHandle`.
 *
 * @typedef {Partial<import('./consumer.js').KafkaConsumerMessageContext>} KafkaConsumerContextPatch
 */

/**
 * Consumer interceptor в объектной форме.
 *
 * `onBeforeHandle` и `onAfterHandle` — совместимые алиасы. Результат учитывается
 * только у `beforeHandle`; `payload` при наличии заменяется даже значением `null`.
 *
 * @typedef {object} KafkaConsumerInterceptorObject
 * @property {string} [name] Диагностическое имя.
 * @property {KafkaInterceptorStringFilter} [consumer] Фильтр имени consumer.
 * @property {KafkaInterceptorStringFilter} [groupId] Фильтр Kafka group id.
 * @property {KafkaInterceptorStringFilter} [topic] Фильтр топика.
 * @property {KafkaInterceptorStringFilter} [topics] Дополнительный список топиков.
 * @property {(context: import('./consumer.js').KafkaConsumerMessageContext) => boolean} [match] Произвольный синхронный predicate.
 * @property {(context: import('./consumer.js').KafkaConsumerMessageContext) => void|KafkaConsumerContextPatch|Promise<void|KafkaConsumerContextPatch>} [beforeHandle] Hook перед handler.
 * @property {(context: import('./consumer.js').KafkaConsumerMessageContext) => void|KafkaConsumerContextPatch|Promise<void|KafkaConsumerContextPatch>} [onBeforeHandle] Алиас `beforeHandle`.
 * @property {(context: import('./consumer.js').KafkaConsumerMessageContext) => unknown|Promise<unknown>} [afterHandle] Hook после handler.
 * @property {(context: import('./consumer.js').KafkaConsumerMessageContext) => unknown|Promise<unknown>} [onAfterHandle] Алиас `afterHandle`.
 * @property {(context: import('./consumer.js').KafkaConsumerMessageContext) => unknown|Promise<unknown>} [onError] Hook ошибки handler или pipeline.
 * @property {(context: import('./consumer.js').KafkaConsumerMessageContext) => unknown|Promise<unknown>} [onParseError] Hook ошибки JSON-разбора.
 */

/**
 * Consumer interceptor: объект либо сокращённая функция `beforeHandle`.
 *
 * @typedef {KafkaConsumerInterceptorObject|NonNullable<KafkaConsumerInterceptorObject['beforeHandle']>} KafkaConsumerInterceptor
 */

/**
 * Фильтры отдельной регистрации consumer interceptor.
 *
 * @typedef {object} KafkaConsumerInterceptorOptions
 * @property {string} [name] Диагностическое имя.
 * @property {KafkaInterceptorStringFilter} [consumer] Фильтр consumer.
 * @property {KafkaInterceptorStringFilter} [groupId] Фильтр group id.
 * @property {KafkaInterceptorStringFilter} [topic] Фильтр топика.
 * @property {KafkaInterceptorStringFilter} [topics] Фильтр списка топиков.
 * @property {(context: import('./consumer.js').KafkaConsumerMessageContext) => boolean} [match] Пользовательский predicate.
 */

/**
 * Нормализованная запись внутреннего реестра consumer interceptors.
 *
 * @typedef {KafkaConsumerInterceptorObject & {id: number, name: string}} KafkaConsumerInterceptorEntry
 */

/**
 * Registry, передаваемый hooks регистрации интерцепторов.
 *
 * @typedef {object} KafkaInterceptorRegistry
 * @property {(interceptor: KafkaProducerInterceptor, options?: KafkaProducerInterceptorOptions) => import('./common.js').KafkaRegistrationDisposer} addProducerInterceptor Регистрирует producer interceptor.
 * @property {(interceptor: KafkaConsumerInterceptor, options?: KafkaConsumerInterceptorOptions) => import('./common.js').KafkaRegistrationDisposer} addConsumerInterceptor Регистрирует consumer interceptor.
 */

/**
 * Параметры внутреннего запуска producer interceptors.
 *
 * @typedef {object} KafkaRunProducerInterceptorsOptions
 * @property {KafkaProducerInterceptorStage} stage Текущий этап.
 * @property {KafkaProducerInterceptorEntry[]} entries Снимок/массив реестра.
 * @property {import('./producer.js').KafkaProducerContext} context Изменяемый контекст.
 * @property {(level: import('./common.js').KafkaLogLevel, message: string, metadata?: unknown) => void} log Функция диагностики.
 * @property {boolean} [swallowErrors] Подавлять ошибки hooks после логирования.
 */

/**
 * Параметры внутреннего запуска consumer interceptors.
 *
 * @typedef {object} KafkaRunConsumerInterceptorsOptions
 * @property {KafkaConsumerInterceptorStage} stage Текущий этап.
 * @property {KafkaConsumerInterceptorEntry[]} entries Снимок/массив реестра.
 * @property {import('./consumer.js').KafkaConsumerMessageContext} context Изменяемый контекст.
 * @property {(level: import('./common.js').KafkaLogLevel, message: string, metadata?: unknown) => void} log Функция диагностики.
 * @property {boolean} [swallowErrors] Подавлять ошибки hooks после логирования.
 */

export {};
