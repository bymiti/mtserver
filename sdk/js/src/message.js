import { Reader, Writer, fromUtf8, malformed, readLastValue, uint, utf8, writeValue } from './value.js';

/** What a message is. */
export const Kind = Object.freeze({
  HELLO: 1,
  WELCOME: 2,
  RESUME: 3,
  RESUMED: 4,
  REQUEST: 5,
  REPLY: 6,
  MESSAGE: 7,
  ERROR: 8,
  PING: 9,
  PONG: 10,
  BYE: 11,
});

/** The longest message name, in bytes. */
export const MAX_NAME_LENGTH = 255;

const TARGET_NONE = 0;
const TARGET_ROOM = 1;
const TARGET_GAME = 2;

/**
 * Where a message goes, or where it came from: null for the server itself,
 * else a room or a game by its ID.
 * @typedef {null|{room: number|bigint}|{game: number|bigint}} Target
 */

/**
 * One message of the protocol.
 * @typedef {object} Message
 * @property {number} kind One of `Kind`.
 * @property {number|bigint} id Its number in the session, or 0.
 * @property {number|bigint} replyTo The request it answers, or 0.
 * @property {Target} target Its target.
 * @property {string} name Its name, or an empty string.
 * @property {*} body Its body, or null.
 */

/**
 * Reports whether messages of a kind carry a body only.
 * @param {number} kind One of `Kind`.
 * @returns {boolean} True for the handshake, heartbeats and bye.
 */
const isControl = (kind) => kind <= Kind.RESUMED || kind >= Kind.PING;

/**
 * Checks a message against the rules for its kind.
 * @param {Message} m The message.
 * @returns {string} What is wrong, or an empty string.
 */
function problemWith({ kind, id, replyTo, target, name }) {
  if (isControl(kind)) {
    return id === 0 && replyTo === 0 && target === null && name === '' ? '' : 'a control message carries only a body';
  }
  switch (kind) {
    case Kind.REQUEST:
    case Kind.MESSAGE:
      return id !== 0 && replyTo === 0 && name !== '' ? '' : 'a request or message needs an ID and a name and no reply ID';
    case Kind.REPLY:
      return id !== 0 && replyTo !== 0 && name === '' ? '' : 'a reply needs an ID and a reply ID and no name';
    default:
      return name === '' && (replyTo === 0 || id !== 0) ? '' : 'an error has no name, and needs an ID to answer a request';
  }
}

/**
 * Checks a room or game ID.
 * @param {*} id The ID.
 * @returns {number|bigint} The ID, as a Number when it is safe.
 */
export function checkId(id) {
  const v = uint(id).value;
  if (v < 1) throw new RangeError('room and game IDs start at 1');
  return v <= Number.MAX_SAFE_INTEGER ? Number(v) : v;
}

/**
 * Writes a target.
 * @param {Writer} w Where to write.
 * @param {Target|undefined} target The target.
 */
function writeTarget(w, target) {
  if (target === null || target === undefined) {
    w.byte(TARGET_NONE);
    return;
  }
  const isRoom = target.room !== undefined;
  if (isRoom === (target.game !== undefined)) {
    throw new TypeError('the target must be null, {room: id} or {game: id}');
  }
  w.byte(isRoom ? TARGET_ROOM : TARGET_GAME);
  w.varint(checkId(isRoom ? target.room : target.game));
}

/**
 * Encodes a message as a frame's payload.
 * @param {Partial<Message> & {kind: number}} message The message; fields
 *   left out are empty.
 * @returns {Uint8Array} The payload.
 */
export function encodeMessage({ kind, id = 0, replyTo = 0, target = null, name = '', body = null }) {
  if (typeof name !== 'string') throw new TypeError('the message name is not a string');
  const nameBytes = utf8(name);
  if (nameBytes.length > MAX_NAME_LENGTH) throw new RangeError(`the message name is longer than ${MAX_NAME_LENGTH} bytes`);
  const problem = problemWith({ kind, id, replyTo, target, name, body });
  if (problem) throw new TypeError(problem);
  const w = new Writer();
  w.byte(kind);
  w.varint(id);
  w.varint(replyTo);
  writeTarget(w, target);
  w.sized(nameBytes);
  writeValue(w, body);
  return w.bytes();
}

/**
 * Reads a target.
 * @param {Reader} r The input.
 * @returns {Target} The target.
 */
function readTarget(r) {
  const type = r.byte();
  if (type === TARGET_NONE) return null;
  if (type !== TARGET_ROOM && type !== TARGET_GAME) throw malformed(`unknown target type ${type}`);
  const id = r.varint();
  if (id === 0) throw malformed('a target has ID 0');
  return type === TARGET_ROOM ? { room: id } : { game: id };
}

/**
 * Decodes a frame's payload.
 * @param {Uint8Array} payload The payload.
 * @param {{typed?: boolean}} [options] `typed` is as for `decodeValue`, for
 *   the body.
 * @returns {Message} The message.
 */
export function decodeMessage(payload, { typed = false } = {}) {
  const r = new Reader(payload);
  const kind = r.byte();
  if (kind < Kind.HELLO || kind > Kind.BYE) throw malformed(`unknown message kind ${kind}`);
  const id = r.varint();
  const replyTo = r.varint();
  const target = readTarget(r);
  const nameBytes = r.sized();
  if (nameBytes.length > MAX_NAME_LENGTH) throw malformed('the message name is too long');
  const name = fromUtf8(nameBytes);
  const m = { kind, id, replyTo, target, name, body: readLastValue(r, typed) };
  const problem = problemWith(m);
  if (problem) throw malformed(problem);
  return m;
}
