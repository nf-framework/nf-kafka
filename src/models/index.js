/**
 * Публичная type-only точка входа JSDoc-моделей `@nfjs/kafka/models`.
 *
 * Модуль не создаёт runtime-объектов и не содержит побочных эффектов. Он нужен
 * VSCode, Zed и другим редакторам на базе TypeScript language service: прикладной
 * JavaScript может ссылаться на модели через
 * `import('@nfjs/kafka/models').KafkaModuleConfig`.
 */

export * from './common.js';
export * from './topic.js';
export * from './producer.js';
export * from './consumer.js';
export * from './interceptor.js';
export * from './config.js';
