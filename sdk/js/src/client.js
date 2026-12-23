import { MtError } from './errors.js';
import { Emitter } from './events.js';
import { Kind, checkId } from './message.js';
import { DELIVER, Room } from './room.js';
import { Session, errorFrom, systemClock } from './session.js';
import { isPlainObject, uint } from './value.js';

/** The key of the method that makes a client's first connection. */
const OPEN = Symbol('open');

/** The key that holds a new room's settings among the game's options. */
const SETTINGS_KEY = 'room';

/**
 * How to make a room.
 * @typedef {object} RoomOptions
 * @property {*} [options] The game's own options. With any of the settings
 *   below it must be a plain object, whose key `room` is reserved.
 * @property {number} [capacity] The most players at once.
 * @property {string} [password] The password players need to join.
 * @property {object} [vars] The room's first variables.
 */

/**
 * A room just joined.
 * @typedef {object} Joined
 * @property {Room} room The room.
 * @property {*} joined The game's answer to the player's join.
 */

/**
 * A room in a list.
 * @typedef {object} RoomSummary
 * @property {number|bigint} room The room's ID.
 * @property {number} players How many players are in it.
 * @property {number} capacity The most players; 0 means no limit.
 * @property {boolean} locked Whether it has a password.
 * @property {string} owner The session ID of its owner.
 * @property {object} vars Its variables.
 */

/**
 * Builds the body of a `room.create` request.
 * @param {RoomOptions} room The options and settings.
 * @returns {*} The body, or undefined when there is nothing to say.
 */
function createBody({ options, capacity, password, vars }) {
  if (isPlainObject(options) && options[SETTINGS_KEY] !== undefined) {
    throw new TypeError(`the option "${SETTINGS_KEY}" is reserved for the room's settings`);
  }
  if (capacity === undefined && password === undefined && vars === undefined) return options;
  if (options !== undefined && options !== null && !isPlainObject(options)) {
    throw new TypeError('options must be a plain object when the room has settings');
  }
  const settings = { capacity: capacity === undefined ? undefined : uint(capacity), password, vars };
  return { ...options, [SETTINGS_KEY]: settings };
}

/** A session with a server. `connect` makes one. */
export class Client {
  #events = new Emitter(['state', 'message', 'error', 'close']);
  #session;

  /** @type {Map<number|bigint, Room>} The rooms the player is in. */
  #rooms = new Map();

  // A game may send a room's messages before the server answers the request
  // that joins it. While such a request is out, messages from rooms that
  // are not known yet are kept.
  #joining = 0;
  /** @type {import('./message.js').Message[]} */
  #early = [];

  /**
   * @param {string|URL} url The server's address.
   * @param {object} options What `connect` takes.
   * @param {import('./session.js').Clock} clock The time functions.
   */
  constructor(url, options, clock) {
    this.#session = new Session(
      url,
      options,
      {
        onState: (state) => this.#events.emit('state', state),
        onMessage: (m) => this.#route(m),
        onEnd: (reason, error) => this.#ended(reason, error),
      },
      clock,
    );
  }

  /** @returns {Promise<void>} Settles once the session has started. */
  [OPEN]() {
    return this.#session.open();
  }

  /** @returns {string} The session's ID, which names the player in games. */
  get session() {
    return this.#session.id;
  }

  /**
   * @returns {'open'|'resuming'|'closed'} `resuming` while the connection is
   *   lost: what is sent then waits, and goes out once it is back.
   */
  get state() {
    return this.#session.state;
  }

  /**
   * Adds a listener for one of these events:
   *
   * - `state` with the new state;
   * - `message` with `{target, name, body}`, for a message from the server
   *   itself, or from a room or game that no `Room` object stands for;
   * - `error` with an `MtError` and the target it came from, when a one-way
   *   message failed;
   * - `close` with `{reason, error}`, when the session has ended, with a
   *   null error when `close` ended it.
   * @param {'state'|'message'|'error'|'close'} event The event.
   * @param {(...args: *) => void} fn The listener.
   * @returns {() => void} Removes the listener.
   */
  on(event, fn) {
    return this.#events.on(event, fn);
  }

  /**
   * Sends a request. A request that times out may still reach its target.
   * @param {import('./message.js').Target} target null for the server,
   *   `{room: id}` or `{game: id}`.
   * @param {string} name What it asks.
   * @param {*} [body] Its body.
   * @returns {Promise<*>} The body of the answer.
   */
  request(target, name, body) {
    return this.#session.request(target, name, body);
  }

  /**
   * Sends a one-way message.
   * @param {import('./message.js').Target} target As for `request`.
   * @param {string} name What it is.
   * @param {*} [body] Its body.
   */
  send(target, name, body) {
    this.#session.send(target, name, body);
  }

  /**
   * Creates a room and joins it.
   * @param {number|bigint} game The game's ID.
   * @param {RoomOptions} [room] The game's options and the room's settings.
   * @returns {Promise<Joined>} The room.
   */
  async createRoom(game, room = {}) {
    return this.#join({ game }, 'room.create', createBody(room), roomInReply);
  }

  /**
   * Joins a room.
   * @param {number|bigint} id The room's ID.
   * @param {object} [options] How to join.
   * @param {string} [options.password] The room's password.
   * @param {*} [options.body] What to tell the game. With a password it must
   *   be a plain object, whose key `password` is reserved.
   * @returns {Promise<Joined>} The room.
   */
  async joinRoom(id, { password, body } = {}) {
    const room = checkId(id);
    if (isPlainObject(body) && body.password !== undefined) {
      throw new TypeError('the key "password" is reserved; pass the password beside the body');
    }
    if (password !== undefined) {
      if (body !== undefined && body !== null && !isPlainObject(body)) {
        throw new TypeError('body must be a plain object when there is a password');
      }
      body = { ...body, password };
    }
    return this.#join({ room }, 'room.join', body, (joined) => ({ room, joined }));
  }

  /**
   * Joins an open room of a game, or creates one when none fits.
   * @param {number|bigint} game The game's ID.
   * @param {object} [options] Which room to join.
   * @param {object} [options.filters] Variables the room must have.
   * @param {RoomOptions} [options.create] How to make a room when none
   *   fits; without it the request then fails with `not_found`.
   * @param {*} [options.join] What to tell the game when joining.
   * @returns {Promise<Joined>} The room.
   */
  async quickJoin(game, { filters, create, join } = {}) {
    // The server takes a null `create` for a missing one.
    const body = { filters, create: create && (createBody(create) ?? {}), join };
    return this.#join({ game }, 'room.quick_join', body, roomInReply);
  }

  /**
   * Lists a game's rooms in the order of their IDs.
   * @param {number|bigint} game The game's ID.
   * @param {object} [options] Which rooms.
   * @param {object} [options.filters] Variables the rooms must have.
   * @param {number|bigint} [options.after] Only rooms with a higher ID, to
   *   read the next page.
   * @param {number} [options.limit] The most rooms, up to 100; 50 when
   *   missing.
   * @returns {Promise<RoomSummary[]>} The rooms.
   */
  async listRooms(game, { filters, after, limit } = {}) {
    const reply = await this.#session.request({ game }, 'room.list', {
      filters,
      after: after === undefined ? undefined : uint(after),
      limit: limit === undefined ? undefined : uint(limit),
    });
    return reply.rooms;
  }

  /** Ends the session: the player leaves every room and cannot resume. */
  close() {
    this.#session.close();
  }

  /**
   * Sends a request that puts the player in a room.
   * @param {import('./message.js').Target} target The request's target.
   * @param {string} name The request's name.
   * @param {*} body The request's body.
   * @param {(reply: *) => {room: number|bigint, joined: *}} read Finds the
   *   room and the game's answer in the reply.
   * @returns {Promise<Joined>} The room.
   */
  #join(target, name, body, read) {
    this.#joining++;
    return this.#session.request(target, name, body, {
      reply: (reply) => {
        const { room, joined } = read(reply);
        return { room: this.#adopt(room), joined };
      },
      late: (reply) => this.#abandon(read(reply).room),
      done: () => this.#joinSettled(),
    });
  }

  /**
   * Makes the object for a room and hands it the messages kept for it.
   * @param {number|bigint} id The room's ID.
   * @returns {Room} The room.
   */
  #adopt(id) {
    const room = new Room(this.#session, id, () => {
      if (this.#rooms.get(id) === room) this.#rooms.delete(id);
    });
    this.#rooms.set(id, room);
    for (const m of this.#takeEarly(id)) this.#deliver(room, m);
    return room;
  }

  /**
   * Leaves a room whose join had already timed out for the caller, who
   * would otherwise stay in it without knowing.
   * @param {number|bigint} id The room's ID.
   */
  #abandon(id) {
    if (this.#rooms.has(id)) return;
    this.#takeEarly(id);
    this.#session.request({ room: id }, 'room.leave').catch(() => {});
  }

  /**
   * Takes out the messages kept for a room.
   * @param {number|bigint} id The room's ID.
   * @returns {import('./message.js').Message[]} The messages, in order.
   */
  #takeEarly(id) {
    const taken = this.#early.filter((m) => m.target.room === id);
    this.#early = this.#early.filter((m) => m.target.room !== id);
    return taken;
  }

  /** Counts one join as answered; after the last, nothing is kept. */
  #joinSettled() {
    this.#joining--;
    if (this.#joining > 0) return;
    const rest = this.#early;
    this.#early = [];
    if (this.state === 'closed') return;
    for (const m of rest) this.#emit(m);
  }

  /** @param {import('./message.js').Message} m A message or an unsolicited error. */
  #route(m) {
    const id = m.target?.room;
    const room = this.#rooms.get(id);
    if (room) {
      this.#deliver(room, m);
    } else if (id !== undefined && this.#joining > 0) {
      this.#early.push(m);
    } else {
      this.#emit(m);
    }
  }

  /**
   * Gives a message to its room.
   * @param {Room} room The room.
   * @param {import('./message.js').Message} m The message.
   */
  #deliver(room, m) {
    if (m.kind === Kind.ERROR) {
      room[DELIVER]('error', errorFrom(m));
    } else if (m.name === 'room.closed') {
      if (this.#rooms.get(room.id) === room) this.#rooms.delete(room.id);
      room[DELIVER]('closed', { reason: m.body?.reason ?? '' });
    } else {
      room[DELIVER]('message', { name: m.name, body: m.body });
    }
  }

  /** @param {import('./message.js').Message} m A message for the client's own listeners. */
  #emit(m) {
    if (m.kind === Kind.ERROR) {
      this.#events.emit('error', errorFrom(m), m.target);
    } else {
      this.#events.emit('message', { target: m.target, name: m.name, body: m.body });
    }
  }

  /**
   * @param {string} reason Why the session ended.
   * @param {MtError|null} error The error, unless `close` ended it.
   */
  #ended(reason, error) {
    const rooms = [...this.#rooms.values()];
    this.#rooms.clear();
    for (const room of rooms) room[DELIVER]('closed', { reason: 'session_lost' });
    this.#events.emit('close', { reason, error });
  }
}

/**
 * Reads the reply to a request that creates or finds a room.
 * @param {*} reply The reply's body.
 * @returns {{room: number|bigint, joined: *}} The room's ID and the game's
 *   answer.
 */
function roomInReply(reply) {
  if (!isPlainObject(reply) || !(reply.room >= 1)) throw new MtError('bad_frame', 'the reply names no room');
  return { room: reply.room, joined: reply.joined ?? null };
}

/**
 * Connects to a server with the given time functions.
 * @param {string|URL} url The server's address.
 * @param {object} options What `connect` takes.
 * @param {import('./session.js').Clock} clock The time functions.
 * @returns {Promise<Client>} The client.
 */
export async function connectWithClock(url, options, clock) {
  const client = new Client(url, options, clock);
  await client[OPEN]();
  return client;
}

/**
 * Connects to a server and starts a session.
 * @param {string|URL} url The server's WebSocket address, such as
 *   `ws://localhost:7301`.
 * @param {object} [options] Settings.
 * @param {string} [options.client] The name and version of your program,
 *   for the server's operator.
 * @param {number} [options.maxFrame] The largest message to accept, in
 *   bytes; 1 MiB when missing.
 * @param {number} [options.requestTimeoutMs] How long to wait for an answer
 *   to a request or a handshake; 15 seconds when missing.
 * @param {typeof globalThis.WebSocket} [options.WebSocket] The WebSocket
 *   class to use in place of the global one.
 * @returns {Promise<Client>} The client, once the server has answered.
 */
export function connect(url, options = {}) {
  return connectWithClock(url, options, systemClock);
}
