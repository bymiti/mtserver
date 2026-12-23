import { Emitter } from './events.js';

/** The key of the method through which the client hands a room its events. */
export const DELIVER = Symbol('deliver');

/**
 * A room the player is in. `Client.createRoom`, `joinRoom` and `quickJoin`
 * make one.
 *
 * Its events are kept until the first listener is added, and are then
 * delivered in order once the current code has finished. Add every listener
 * together, right after getting the room, and none misses what the game
 * sent while the player was joining.
 */
export class Room {
  #session;
  #forget;
  #events = new Emitter(['message', 'error', 'closed']);

  /** @type {Array<Array<*>>|null} The events kept so far; null once delivered. */
  #held = [];
  #flushing = false;

  /**
   * @param {import('./session.js').Session} session The player's session.
   * @param {number|bigint} id The room's ID.
   * @param {() => void} forget Called once the player has left.
   */
  constructor(session, id, forget) {
    /** @type {number|bigint} */
    this.id = id;
    this.#session = session;
    this.#forget = forget;
  }

  /**
   * Adds a listener for one of these events:
   *
   * - `message` with `{name, body}`, for a message from the room;
   * - `error` with an `MtError`, when a one-way message to the room failed;
   * - `closed` with `{reason}`, when the room closed or the session ended,
   *   but not when the player left.
   * @param {'message'|'error'|'closed'} event The event.
   * @param {(arg: *) => void} fn The listener.
   * @returns {() => void} Removes the listener.
   */
  on(event, fn) {
    const off = this.#events.on(event, fn);
    if (this.#held && !this.#flushing) {
      this.#flushing = true;
      queueMicrotask(() => {
        // A listener may cause more events, which join the end of the list.
        for (const args of this.#held) this.#events.emit(...args);
        this.#held = null;
      });
    }
    return off;
  }

  /**
   * Sends the room a request.
   * @param {string} name What it asks.
   * @param {*} [body] Its body.
   * @returns {Promise<*>} The body of the answer.
   */
  request(name, body) {
    return this.#session.request({ room: this.id }, name, body);
  }

  /**
   * Sends the room a one-way message.
   * @param {string} name What it is.
   * @param {*} [body] Its body.
   */
  send(name, body) {
    this.#session.send({ room: this.id }, name, body);
  }

  /**
   * Leaves the room.
   * @returns {Promise<void>} Settles once the server has taken the player out.
   */
  leave() {
    return this.#session.request({ room: this.id }, 'room.leave', null, {
      reply: () => this.#forget(),
      late: () => this.#forget(),
    });
  }

  /**
   * Gives the room an event.
   * @param {string} event The event.
   * @param {*} arg Its argument.
   */
  [DELIVER](event, arg) {
    if (this.#held) {
      this.#held.push([event, arg]);
    } else {
      this.#events.emit(event, arg);
    }
  }
}
