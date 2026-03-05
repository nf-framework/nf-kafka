function isObject(value) {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

function isObjectWithKeys(value) {
  return isObject(value) && Object.keys(value).length > 0;
}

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

function normalizeHeaders(headers) {
  if (!isObject(headers)) {
    return {};
  }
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
