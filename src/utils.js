/**
 * Проверяет, что значение является обычным непустым объектным контейнером,
 * исключая `null` и массивы.
 *
 * Проверка не ограничивает prototype: экземпляр класса также считается объектом.
 *
 * @param {unknown} value Проверяемое значение.
 * @returns {value is Record<string, unknown>} Результат проверки и type guard.
 */
function isObject(value) {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

/**
 * Проверяет объект и наличие хотя бы одного собственного перечисляемого ключа.
 *
 * Используется для отличения отсутствующего результата interceptor от частичного
 * обновления context.
 *
 * @param {unknown} value Проверяемое значение.
 * @returns {value is Record<string, unknown>} `true` для объекта с ключами.
 */
function isObjectWithKeys(value) {
  return isObject(value) && Object.keys(value).length > 0;
}

/**
 * Нормализует список Kafka brokers.
 *
 * Массивные элементы приводятся к строкам, строка разбивается по запятым. Во всех
 * случаях удаляются окружающие пробелы и пустые элементы. Остальные типы дают
 * пустой массив, переводящий менеджер в пассивный режим.
 *
 * @param {unknown} value Строка, массив или произвольное значение конфигурации.
 * @returns {string[]} Нормализованные адреса brokers.
 */
function normalizeBrokers(value) {
  if (Array.isArray(value)) {
    return value
      .map((item) => String(item || '').trim())
      .filter(Boolean);
  }
  if (typeof value === 'string') {
    return value
      .split(',')
      .map((item) => item.trim())
      .filter(Boolean);
  }
  return [];
}

/**
 * Нормализует один топик или массив топиков.
 *
 * В отличие от brokers строка не разбивается по запятым: одно строковое значение
 * всегда означает ровно один топик.
 *
 * @param {unknown} value Строка, массив или произвольное значение.
 * @returns {string[]} Непустые строки без окружающих пробелов.
 */
function normalizeStringArray(value) {
  if (Array.isArray(value)) {
    return value
      .map((item) => String(item || '').trim())
      .filter(Boolean);
  }
  if (typeof value === 'string' && value.trim().length > 0) {
    return [value.trim()];
  }
  return [];
}

/**
 * Готовит Kafka headers для прикладного consumer context.
 *
 * Buffer преобразуется в UTF-8 строку, массивы обрабатываются поэлементно,
 * `null`/`undefined` и уже готовые значения сохраняются. Исходный объект не
 * изменяется.
 *
 * @param {unknown} headers Заголовки KafkaJS либо произвольное значение.
 * @returns {Record<string, unknown>} Новый нормализованный объект заголовков.
 */
function normalizeHeaders(headers) {
  if (!isObject(headers)) {
    return {};
  }
  /** @type {Record<string, unknown>} */
  const result = {};
  for (const [key, value] of Object.entries(headers)) {
    if (value === null || value === undefined) {
      result[key] = value;
      continue;
    }
    if (Buffer.isBuffer(value)) {
      result[key] = value.toString('utf8');
      continue;
    }
    if (Array.isArray(value)) {
      result[key] = value.map((item) => (Buffer.isBuffer(item) ? item.toString('utf8') : item));
      continue;
    }
    result[key] = value;
  }
  return result;
}

/**
 * Сериализует ключ или значение исходящего Kafka-сообщения.
 *
 * `null` сохраняет tombstone-семантику Kafka, `undefined` означает отсутствие
 * поля, Buffer и строки передаются без копирования, Uint8Array превращается в
 * Buffer. Остальные значения сериализуются JSON по умолчанию либо через `String`,
 * когда `useJson === false`. Ошибки `JSON.stringify` проходят вызывающему коду.
 *
 * @param {unknown} value Исходное значение.
 * @param {boolean} [useJson] Разрешить JSON-сериализацию; выключается только явным `false`.
 * @returns {string|Buffer|null|undefined} Значение, совместимое с KafkaJS Message.
 */
function serializeMessageValue(value, useJson) {
  if (value === null) {
    return null;
  }
  if (value === undefined) {
    return undefined;
  }
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (typeof value === 'string') {
    return value;
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value);
  }
  if (useJson !== false) {
    return JSON.stringify(value);
  }
  return String(value);
}

export {
  isObject,
  isObjectWithKeys,
  normalizeBrokers,
  normalizeStringArray,
  normalizeHeaders,
  serializeMessageValue
};
