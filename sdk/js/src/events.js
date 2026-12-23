/** A set of listeners for a fixed list of events. */
export class Emitter {
  /** @type {Map<string, Set<Function>>} */
  #listeners = new Map();

  /** @param {string[]} events The names of the events. */
  constructor(events) {
    for (const event of events) this.#listeners.set(event, new Set());
  }

  /**
   * Adds a listener.
   * @param {string} event The event's name.
   * @param {Function} fn Called with the event's arguments.
   * @returns {() => void} Removes the listener.
   */
  on(event, fn) {
    const set = this.#listeners.get(event);
    if (!set) throw new TypeError(`unknown event "${event}"`);
    if (typeof fn !== 'function') throw new TypeError('the listener is not a function');
    // Each call gets an entry of its own, so adding one function twice and
    // removing it once leaves the other in place.
    const entry = (...args) => fn(...args);
    set.add(entry);
    return () => {
      set.delete(entry);
    };
  }

  /**
   * Calls the event's listeners in the order they were added. A listener
   * that throws does not stop the others or the caller; its error is
   * thrown again on its own, as an uncaught one.
   * @param {string} event The event's name.
   * @param {...*} args Passed to each listener.
   */
  emit(event, ...args) {
    for (const fn of [...this.#listeners.get(event)]) {
      try {
        fn(...args);
      } catch (err) {
        queueMicrotask(() => {
          throw err;
        });
      }
    }
  }
}
