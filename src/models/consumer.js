/**
 * Контекст одного сообщения, передаваемый прикладному consumer handler.
 *
 * @template [TPayload=unknown]
 * @template [TResult=unknown]
 * @typedef {object} KafkaConsumerMessageContext
 * @property {import('../manager.js').KafkaManager} manager Менеджер, принявший сообщение.
 * @property {string} consumerName Имя consumer в локальном реестре.
 * @property {string} groupId Идентификатор consumer group Kafka.
 * @property {string} topic Топик полученного сообщения.
 * @property {number} partition Номер партиции.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.KafkaMessage} message Исходное сообщение KafkaJS.
 * @property {string|null} key UTF-8 представление ключа.
 * @property {Record<string, unknown>} headers Заголовки с Buffer-значениями, преобразованными в UTF-8 строки.
 * @property {string|null} timestamp Timestamp Kafka либо `null`.
 * @property {() => Promise<void>} heartbeat Совместимая функция heartbeat; Confluent управляет heartbeat автоматически.
 * @property {() => () => void} pause Функция паузы текущей партиции KafkaJS.
 * @property {string|null} rawValue Исходное UTF-8 значение до JSON-разбора.
 * @property {TPayload} payload Значение после JSON-разбора и `beforeHandle`-интерцепторов.
 * @property {TResult|null} result Результат handler после его выполнения.
 * @property {unknown|null} error Ошибка JSON-разбора, handler или pipeline.
 * @property {KafkaConsumerContextMetadata<TPayload, TResult>} metadata Технические данные и необязательная обёртка выполнения.
 */

/**
 * Метаданные consumer pipeline.
 *
 * `runWithContext` позволяет инфраструктурному интерцептору выполнить handler внутри
 * trace/tenant/request context. Функция получает отложенный вызов handler и полный
 * контекст сообщения; её результат становится `context.result`.
 *
 * @template [TPayload=unknown]
 * @template [TResult=unknown]
 * @typedef {Record<string, unknown> & {
 *   runWithContext?: (
 *     executeHandler: () => TResult|Promise<TResult>,
 *     context: KafkaConsumerMessageContext<TPayload, TResult>
 *   ) => TResult|Promise<TResult>
 * }} KafkaConsumerContextMetadata
 */

/**
 * Прикладной обработчик сообщения.
 *
 * @template [TPayload=unknown]
 * @template [TResult=unknown]
 * @callback KafkaConsumerHandler
 * @param {TPayload} payload Разобранное либо сырое значение сообщения.
 * @param {KafkaConsumerMessageContext<TPayload, TResult>} context Полный инфраструктурный контекст.
 * @returns {TResult|Promise<TResult>} Результат, доступный `afterHandle`-интерцепторам.
 */

/**
 * Опции вызова `KafkaConsumer.run` поверх KafkaJS run config.
 *
 * @typedef {object} KafkaConsumerRunOptions
 * @property {KafkaConsumerHandler} [handler] Новый handler для последующих сообщений.
 * @property {boolean} [parseJson] Включить или выключить JSON-разбор.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.ConsumerRunConfig} [run] Частичное обновление сохранённых настроек KafkaJS.
 */

/**
 * Опции подписки на список топиков.
 *
 * @typedef {object} KafkaConsumerSubscribeOptions
 * @property {boolean} [replace] Заменить текущую подписку вместо добавления топиков.
 */

/**
 * Низкоуровневая конфигурация Confluent consumer.
 *
 * `groupId` можно оставить в верхнем контракте `createConsumer`; менеджер поместит
 * его в `consumer.kafkaJS.groupId`. Остальные KafkaJS-compatible поля также
 * задаются внутри `kafkaJS`, нативные поля `librdkafka` — снаружи.
 *
 * @typedef {Omit<import('@confluentinc/kafka-javascript').KafkaJS.ConsumerConstructorConfig, 'kafkaJS'> & {
 *   kafkaJS?: Omit<import('@confluentinc/kafka-javascript').KafkaJS.ConsumerConfig, 'groupId'> & {
 *     groupId?: string
 *   }
 * }} KafkaConsumerClientConfig
 */

/**
 * Опции прямого создания consumer.
 *
 * `groupId`, `topics` и остальные поля могут дополняться настройками именованного
 * consumer и `consumers.default`. Handler здесь должен быть функцией; строковая
 * ссылка разрешена только в декларациях `registerConsumers`.
 *
 * @typedef {object} KafkaCreateConsumerOptions
 * @property {string} [name] Локальное имя; без него генерируется `consumer-N`.
 * @property {string} [groupId] Идентификатор consumer group Kafka.
 * @property {import('./common.js').KafkaStringListInput} [topics] Один топик или массив топиков.
 * @property {KafkaConsumerHandler} [handler] Прикладной обработчик каждого сообщения.
 * @property {boolean} [parseJson] Разбирать UTF-8 значение через `JSON.parse`; по умолчанию `true`.
 * @property {boolean} [autoStart] Подписать и запустить consumer сразу.
 * @property {boolean} [autoConnect] Только подключить consumer, если `autoStart` не включён.
 * @property {KafkaConsumerSubscribeOptions} [subscribe] Опции подписки Confluent.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.ConsumerRunConfig} [run] Только обработчики и concurrency-настройки processing loop.
 * @property {KafkaConsumerClientConfig} [consumer] KafkaJS-compatible блок и нативные настройки Confluent consumer.
 */

/**
 * Параметры конструктора публичной обёртки `KafkaConsumer`.
 *
 * @typedef {object} KafkaConsumerConstructorOptions
 * @property {import('../manager.js').KafkaManager} manager Владеющий менеджер.
 * @property {string} name Локальное имя consumer.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.Consumer} consumer Первый низкоуровневый Confluent consumer.
 * @property {() => import('@confluentinc/kafka-javascript').KafkaJS.Consumer} createConsumer Фабрика для повторного запуска после disconnect.
 * @property {string} groupId Идентификатор consumer group Kafka.
 * @property {string[]} [topics] Нормализованные топики.
 * @property {KafkaConsumerHandler} [handler] Прикладной handler.
 * @property {boolean} [parseJson] Флаг JSON-разбора.
 * @property {KafkaConsumerSubscribeOptions} [subscribeOptions] Сохранённые опции подписки.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.ConsumerRunConfig} [runOptions] Сохранённые опции KafkaJS run.
 */

/**
 * Ссылка на зарегистрированный handler либо сама функция.
 *
 * @typedef {string|KafkaConsumerHandler} KafkaConsumerHandlerReference
 */

/**
 * Декларация consumer для массовой регистрации и NFJS hook registry.
 *
 * @typedef {object} KafkaConsumerDefinition
 * @property {string} [name] Локальное имя consumer.
 * @property {boolean} [enabled] `false` пропускает декларацию и добавляет имя в `skipped`.
 * @property {KafkaConsumerHandlerReference} [handler] Имя заранее зарегистрированного handler либо функция.
 * @property {string} [groupId] Идентификатор consumer group Kafka.
 * @property {import('./common.js').KafkaStringListInput} [topics] Топики consumer.
 * @property {boolean} [parseJson] Флаг JSON-разбора.
 * @property {boolean} [autoStart] Запустить consumer после создания.
 * @property {boolean} [autoConnect] Подключить consumer без запуска.
 * @property {KafkaConsumerSubscribeOptions} [subscribe] Опции подписки.
 * @property {import('@confluentinc/kafka-javascript').KafkaJS.ConsumerRunConfig} [run] Опции цикла KafkaJS.
 * @property {KafkaConsumerClientConfig} [consumer] KafkaJS-compatible блок и нативные настройки Confluent consumer.
 */

/**
 * Элемент массивной формы `registerConsumerHandlers`.
 *
 * @typedef {object} KafkaNamedConsumerHandler
 * @property {string} name Имя handler в реестре.
 * @property {KafkaConsumerHandler} handler Функция handler.
 */

/**
 * Карта либо массив обработчиков для массовой регистрации.
 *
 * @typedef {Record<string, KafkaConsumerHandler>|KafkaNamedConsumerHandler[]} KafkaConsumerHandlersInput
 */

/**
 * Опции регистрации handler.
 *
 * @typedef {object} KafkaRegisterHandlerOptions
 * @property {boolean} [override] Разрешить заменить существующий handler с тем же именем.
 */

/**
 * Опции массового запуска деклараций.
 *
 * @typedef {object} KafkaRegisterConsumersOptions
 * @property {boolean} [failFast] Остановиться на первой ошибке вместо накопления `failed`.
 */

/**
 * Ошибка запуска одной декларации consumer.
 *
 * @typedef {object} KafkaConsumerRegistrationFailure
 * @property {string|null} consumer Имя consumer либо `null`, если имя отсутствовало.
 * @property {string} error Текст исходной ошибки.
 */

/**
 * Сводный результат массовой регистрации consumer.
 *
 * @typedef {object} KafkaConsumerRegistrationResult
 * @property {Array<string|null>} started Имена успешно созданных деклараций.
 * @property {Array<string|null>} skipped Имена деклараций с `enabled: false`.
 * @property {KafkaConsumerRegistrationFailure[]} failed Ошибки, накопленные при `failFast: false`.
 */

/**
 * Расширенная декларация handler для `registerModuleConsumers`.
 *
 * Функцию можно положить в `handler`, `fn` или `execute`. Вложенный `consumer`
 * является каноническим описанием автоматически выводимого consumer; `meta` —
 * совместимый алиас. Если передан отдельный непустой массив `consumers`, выведенные
 * декларации целиком заменяются им.
 *
 * @typedef {object} KafkaModuleHandlerDefinition
 * @property {KafkaConsumerHandler} [handler] Каноническая функция handler.
 * @property {KafkaConsumerHandler} [fn] Совместимый алиас функции.
 * @property {KafkaConsumerHandler} [execute] Совместимый алиас функции.
 * @property {KafkaConsumerDefinition} [consumer] Декларация автоматически создаваемого consumer.
 * @property {KafkaConsumerDefinition} [meta] Совместимый алиас декларации consumer.
 */

/**
 * Карта обработчиков одного NFJS-модуля.
 *
 * @typedef {Record<string, KafkaConsumerHandler|KafkaModuleHandlerDefinition>} KafkaModuleHandlers
 */

/**
 * Аргумент `registerModuleConsumers`.
 *
 * @typedef {object} KafkaModuleConsumersRegistration
 * @property {KafkaModuleHandlers} [handlers] Именованные handler и их необязательные consumer-описания.
 * @property {KafkaConsumerDefinition[]} [consumers] Явные декларации, заменяющие автоматически выведенные при непустом массиве.
 * @property {boolean} [overrideHandlers] Разрешить замену ранее зарегистрированных handler.
 * @property {boolean} [failFast] Остановить запуск при первой ошибке.
 */

/**
 * Нормализованный результат разбора module registration.
 *
 * @typedef {object} KafkaNormalizedModuleRegistration
 * @property {Record<string, KafkaConsumerHandler>} handlerMap Карта функций для регистрации.
 * @property {KafkaConsumerDefinition[]} derivedConsumers Автоматически выведенные consumer-декларации.
 */

/**
 * Registry, передаваемый расширениям через hook `kafkaConsumers`.
 *
 * @typedef {object} KafkaConsumerRegistry
 * @property {(definition: KafkaConsumerDefinition, options?: KafkaRegisterConsumersOptions) => void} addConsumer Добавляет одну отложенную декларацию.
 * @property {(definitions: KafkaConsumerDefinition|KafkaConsumerDefinition[], options?: KafkaRegisterConsumersOptions) => void} addConsumers Добавляет несколько деклараций.
 * @property {(name: string, handler: KafkaConsumerHandler, options?: KafkaRegisterHandlerOptions) => void} addHandler Регистрирует handler.
 * @property {(handlers: KafkaConsumerHandlersInput, options?: KafkaRegisterHandlerOptions) => void} addHandlers Регистрирует карту или массив handler.
 */

/**
 * Опции паузы или возобновления группы.
 *
 * @typedef {object} KafkaGroupPauseResumeOptions
 * @property {import('./common.js').KafkaStringListInput} [topics] Ограничить действие перечисленными топиками.
 * @property {boolean} [onlyRunning] Обрабатывать только запущенные consumer; по умолчанию `true`.
 */

/**
 * Опции перезапуска группы.
 *
 * @typedef {object} KafkaGroupRestartOptions
 * @property {boolean} [restartStopped] Запустить также остановленные consumer; по умолчанию `false`.
 */

/**
 * Результат операции над группой.
 *
 * @typedef {object} KafkaGroupOperationResult
 * @property {string} groupId Нормализованный group id.
 * @property {number} affected Количество consumer, для которых вызвано действие.
 * @property {number} total Общее количество локальных consumer этой группы.
 * @property {boolean} [restartStopped] Флаг включается в результат перезапуска.
 */

/**
 * Опции удаления consumer из локального реестра.
 *
 * @typedef {object} KafkaRemoveConsumerOptions
 * @property {boolean} [disconnect] Остановить и отключить consumer до удаления; по умолчанию `true`.
 */

/**
 * Аргумент внутренней обработки KafkaJS eachMessage.
 *
 * @typedef {import('@confluentinc/kafka-javascript').KafkaJS.EachMessagePayload & {
 *   consumerName: string,
 *   groupId: string,
 *   parseJson: boolean,
 *   handler: KafkaConsumerHandler
 * }} KafkaHandleConsumerMessageOptions
 */

export {};
