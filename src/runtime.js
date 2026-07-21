/** @type {import('./manager.js').KafkaManager|null} Текущий singleton после успешного NFJS init. */
let kafka = null;

/**
 * Устанавливает внутренний singleton KafkaManager.
 *
 * Функция предназначена для `nf-module.js`. Falsy-значение очищает singleton,
 * сохраняя прежний runtime-контракт и возможность изолировать тестовый lifecycle.
 *
 * @param {import('./manager.js').KafkaManager|null|undefined} instance Новый экземпляр.
 * @returns {void} Package-local singleton обновляется без отдельного результата.
 */
function setKafkaInternal(instance) {
  kafka = instance || null;
}

/**
 * Возвращает инициализированный singleton `KafkaManager`.
 *
 * @returns {import('./manager.js').KafkaManager} Экземпляр, созданный NFJS-модулем.
 * @throws {Error} Если `@nfjs/kafka` ещё не прошёл `init`.
 */
function getKafka() {
  if (!kafka) {
    throw new Error('@nfjs/kafka is not initialized');
  }
  return kafka;
}

export {
  setKafkaInternal,
  getKafka
};
