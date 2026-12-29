import { isObjectWithKeys, normalizeStringArray } from './utils.js';

/**
 * Нормализует сокращённую или объектную форму producer interceptor.
 *
 * Отдельные options имеют приоритет над фильтрами объекта. Алиасы
 * `onBeforeSend`/`onAfterSend` преобразуются в канонические stage hooks.
 *
 * @param {import('./models/interceptor.js').KafkaProducerInterceptor} interceptor Пользовательский interceptor.
 * @param {import('./models/interceptor.js').KafkaProducerInterceptorOptions} options Опции регистрации.
 * @param {number} id Уникальный идентификатор текущего менеджера.
 * @returns {import('./models/interceptor.js').KafkaProducerInterceptorEntry} Запись внутреннего реестра.
 */
function createProducerInterceptorEntry(interceptor, options, id) {
  const objectInterceptor = typeof interceptor === 'function' ? { beforeSend: interceptor } : (interceptor || {});
  return {
    id,
    name: options.name || objectInterceptor.name || 'producer-interceptor',
    producer: options.producer !== undefined ? options.producer : objectInterceptor.producer,
    topic: options.topic !== undefined ? options.topic : objectInterceptor.topic,
    topics: options.topics !== undefined ? options.topics : objectInterceptor.topics,
    match: options.match || objectInterceptor.match,
    beforeSend: objectInterceptor.beforeSend || objectInterceptor.onBeforeSend,
    afterSend: objectInterceptor.afterSend || objectInterceptor.onAfterSend,
    onError: objectInterceptor.onError
  };
}

/**
 * Нормализует сокращённую или объектную форму consumer interceptor.
 *
 * @param {import('./models/interceptor.js').KafkaConsumerInterceptor} interceptor Пользовательский interceptor.
 * @param {import('./models/interceptor.js').KafkaConsumerInterceptorOptions} options Опции регистрации.
 * @param {number} id Уникальный идентификатор текущего менеджера.
 * @returns {import('./models/interceptor.js').KafkaConsumerInterceptorEntry} Запись внутреннего реестра.
 */
function createConsumerInterceptorEntry(interceptor, options, id) {
  const objectInterceptor = typeof interceptor === 'function' ? { beforeHandle: interceptor } : (interceptor || {});
  return {
    id,
    name: options.name || objectInterceptor.name || 'consumer-interceptor',
    consumer: options.consumer !== undefined ? options.consumer : objectInterceptor.consumer,
    groupId: options.groupId !== undefined ? options.groupId : objectInterceptor.groupId,
    topic: options.topic !== undefined ? options.topic : objectInterceptor.topic,
    topics: options.topics !== undefined ? options.topics : objectInterceptor.topics,
    match: options.match || objectInterceptor.match,
    beforeHandle: objectInterceptor.beforeHandle || objectInterceptor.onBeforeHandle,
    afterHandle: objectInterceptor.afterHandle || objectInterceptor.onAfterHandle,
    onError: objectInterceptor.onError,
    onParseError: objectInterceptor.onParseError
  };
}

/**
 * Сопоставляет значение с точным фильтром. Фильтр без значения пропускает любой контекст.
 *
 * @param {import('./models/interceptor.js').KafkaInterceptorStringFilter|null|undefined} entryValue Фильтр записи.
 * @param {string} contextValue Значение текущего context.
 * @returns {boolean} Подходит ли значение.
 */
function matchByField(entryValue, contextValue) {
  if (entryValue === undefined || entryValue === null) {
    return true;
  }
  if (Array.isArray(entryValue)) {
    return entryValue.includes(contextValue);
  }
  return entryValue === contextValue;
}

/**
 * Проверяет имя канала, топик и пользовательское условие `match`.
 *
 * @param {import('./models/interceptor.js').KafkaProducerInterceptorEntry} entry Запись реестра.
 * @param {import('./models/producer.js').KafkaProducerContext} context Контекст отправки.
 * @returns {boolean} Нужно ли выполнять hook этой записи.
 */
function isProducerInterceptorMatched(entry, context) {
  if (!matchByField(entry.producer, context.producerName)) {
    return false;
  }
  if (!matchByField(entry.topic, context.topic)) {
    return false;
  }
  if (entry.topics !== undefined && !matchByField(normalizeStringArray(entry.topics), context.topic)) {
    return false;
  }
  if (typeof entry.match === 'function') {
    return !!entry.match(context);
  }
  return true;
}

/**
 * Проверяет канал чтения, группу, топик и пользовательское условие `match`.
 *
 * @param {import('./models/interceptor.js').KafkaConsumerInterceptorEntry} entry Запись реестра.
 * @param {import('./models/consumer.js').KafkaConsumerMessageContext} context Контекст сообщения.
 * @returns {boolean} Нужно ли выполнять hook.
 */
function isConsumerInterceptorMatched(entry, context) {
  if (!matchByField(entry.consumer, context.consumerName)) {
    return false;
  }
  if (!matchByField(entry.groupId, context.groupId)) {
    return false;
  }
  if (!matchByField(entry.topic, context.topic)) {
    return false;
  }
  if (entry.topics !== undefined && !matchByField(normalizeStringArray(entry.topics), context.topic)) {
    return false;
  }
  if (typeof entry.match === 'function') {
    return !!entry.match(context);
  }
  return true;
}

/**
 * Последовательно выполняет подходящие producer interceptors одного этапа.
 *
 * `beforeSend` может вернуть поля для обновления контекста. Если он возвращает
 * `topic` или `messages` отдельно, эти поля копируются и в запрос SDK.
 * `swallowErrors` управляет ошибками функций этапа. Ошибки фильтра `match` проходят наружу.
 *
 * @param {import('./models/interceptor.js').KafkaRunProducerInterceptorsOptions} options Параметры pipeline.
 * @returns {Promise<void>} Завершается после последовательного выполнения всех подходящих producer interceptors.
 * @throws {unknown} Повторно выбрасывает ошибку interceptor-а, когда `swallowErrors` отключён.
 */
async function runProducerInterceptors({ stage, entries, context, log, swallowErrors = false }) {
  for (const entry of entries) {
    if (!isProducerInterceptorMatched(entry, context)) {
      continue;
    }

    const hook = entry[stage];
    if (typeof hook !== 'function') {
      continue;
    }

    try {
      const result = await hook(context);
      if (stage === 'beforeSend' && isObjectWithKeys(result)) {
        const patch = /** @type {import('./models/interceptor.js').KafkaProducerContextPatch} */ (result);
        Object.assign(context, patch);
        if (isObjectWithKeys(patch.request)) {
          context.request = {
            ...context.request,
            ...patch.request
          };
        }
        if (patch.topic) {
          context.topic = patch.topic;
          context.request.topic = patch.topic;
        }
        if (Array.isArray(patch.messages)) {
          context.messages = patch.messages;
          context.request.messages = patch.messages;
        }
      }
    } catch (error) {
      log('error', '[nf-kafka] producer interceptor failed', {
        interceptor: entry.name,
        stage,
        error
      });
      if (!swallowErrors) {
        throw error;
      }
    }
  }
}

/**
 * Последовательно выполняет подходящие consumer interceptors одного этапа.
 *
 * `beforeHandle` может вернуть поля для обновления контекста. Собственное поле
 * `payload` заменяет значение и при `null`, `undefined` или `false`.
 * `swallowErrors` управляет ошибками функций этапа. Ошибки фильтра `match` проходят наружу.
 *
 * @param {import('./models/interceptor.js').KafkaRunConsumerInterceptorsOptions} options Параметры pipeline.
 * @returns {Promise<void>} Завершается после последовательного выполнения всех подходящих consumer interceptors.
 * @throws {unknown} Повторно выбрасывает ошибку interceptor-а, когда `swallowErrors` отключён.
 */
async function runConsumerInterceptors({ stage, entries, context, log, swallowErrors = false }) {
  for (const entry of entries) {
    if (!isConsumerInterceptorMatched(entry, context)) {
      continue;
    }

    const hook = entry[stage];
    if (typeof hook !== 'function') {
      continue;
    }

    try {
      const result = await hook(context);
      if (stage === 'beforeHandle' && isObjectWithKeys(result)) {
        const patch = /** @type {import('./models/interceptor.js').KafkaConsumerContextPatch} */ (result);
        Object.assign(context, patch);
        if (Object.prototype.hasOwnProperty.call(patch, 'payload')) {
          context.payload = patch.payload;
        }
      }
    } catch (error) {
      log('error', '[nf-kafka] consumer interceptor failed', {
        interceptor: entry.name,
        stage,
        error
      });
      if (!swallowErrors) {
        throw error;
      }
    }
  }
}

export {
  createProducerInterceptorEntry,
  createConsumerInterceptorEntry,
  runProducerInterceptors,
  runConsumerInterceptors
};
