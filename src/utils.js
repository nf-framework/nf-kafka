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
 * Объединяет несколько конфигураций Confluent Kafka client.
 *
 * Нативные поля `librdkafka` объединяются на верхнем уровне, а KafkaJS-совместимый
 * блок `kafkaJS` — отдельно. Это сохраняет значения `kafkaJS` из default preset,
 * когда именованный preset или аргумент метода меняет только часть настроек.
 *
 * @param {...unknown} sources Конфигурационные слои от общих к частным.
 * @returns {Record<string, unknown>} Новый объединённый объект.
 * @throws {TypeError} Если слой или его `kafkaJS` не является объектом.
 */
function mergeKafkaClientConfig(...sources) {
  /** @type {Record<string, unknown>} */
  const result = {};
  /** @type {Record<string, unknown>|undefined} */
  let kafkaJS;

  for (const source of sources) {
    if (source === undefined || source === null) {
      continue;
    }
    if (!isObject(source)) {
      throw new TypeError('Kafka client configuration layer must be an object');
    }

    const { kafkaJS: sourceKafkaJS, ...nativeConfig } = source;
    Object.assign(result, nativeConfig);
    if (sourceKafkaJS !== undefined) {
      if (!isObject(sourceKafkaJS)) {
        throw new TypeError('Kafka client configuration "kafkaJS" must be an object');
      }
      kafkaJS = {
        ...(kafkaJS || {}),
        ...sourceKafkaJS
      };
    }
  }

  if (kafkaJS !== undefined) {
    result.kafkaJS = kafkaJS;
  }
  return result;
}

/**
 * Проверяет список bootstrap brokers KafkaJS-совместимого слоя.
 *
 * Confluent принимает только массив непустых строк. Функции discovery, строка с
 * запятыми и нестроковые элементы отклоняются без неявного преобразования.
 * Отсутствующее поле допустимо для пассивного NFJS-режима или нативного
 * `bootstrap.servers`.
 *
 * @param {unknown} brokers Настройка `client.kafkaJS.brokers`.
 * @returns {string[]} Исходные адреса с удалёнными окружающими пробелами.
 * @throws {TypeError} Если передан не массив непустых строк.
 */
function validateKafkaBrokers(brokers) {
  if (brokers === undefined) {
    return [];
  }
  if (!Array.isArray(brokers)) {
    throw new TypeError('Kafka client configuration "client.kafkaJS.brokers" must be an array of strings');
  }

  return brokers.map((broker, index) => {
    if (typeof broker !== 'string' || broker.trim().length === 0) {
      throw new TypeError(`Kafka broker at client.kafkaJS.brokers[${index}] must be a non-empty string`);
    }
    return broker.trim();
  });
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
  mergeKafkaClientConfig,
  validateKafkaBrokers,
  normalizeStringArray,
  normalizeHeaders,
  serializeMessageValue
};
