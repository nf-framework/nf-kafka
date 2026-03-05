import { isObjectWithKeys, normalizeStringArray } from './utils.js';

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

function matchByField(entryValue, contextValue) {
  if (entryValue === undefined || entryValue === null) {
    return true;
  }
  if (Array.isArray(entryValue)) {
    return entryValue.includes(contextValue);
  }
  return entryValue === contextValue;
}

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
        Object.assign(context, result);
        if (isObjectWithKeys(result.request)) {
          context.request = {
            ...context.request,
            ...result.request
          };
        }
        if (result.topic) {
          context.topic = result.topic;
          context.request.topic = result.topic;
        }
        if (Array.isArray(result.messages)) {
          context.messages = result.messages;
          context.request.messages = result.messages;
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
        Object.assign(context, result);
        if (Object.prototype.hasOwnProperty.call(result, 'payload')) {
          context.payload = result.payload;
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
