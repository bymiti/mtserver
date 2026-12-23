import { MtError } from './errors.js';

/** The deepest nesting of arrays and maps; the outermost one is depth 1. */
export const MAX_DEPTH = 64;

/** The most values one encoded value may hold, itself included. */
export const MAX_VALUES = 65536;

const TAG_NULL = 0x00;
const TAG_FALSE = 0x01;
const TAG_TRUE = 0x02;
const TAG_INT = 0x03;
const TAG_UINT = 0x04;
const TAG_FLOAT32 = 0x05;
const TAG_FLOAT64 = 0x06;
const TAG_STRING = 0x07;
const TAG_BYTES = 0x08;
const TAG_ARRAY = 0x09;
const TAG_MAP = 0x0a;

const MIN_INT64 = -(2n ** 63n);
const MAX_INT64 = 2n ** 63n - 1n;
const MAX_UINT64 = 2n ** 64n - 1n;

const utf8Encoder = new TextEncoder();
// Without ignoreBOM the decoder would drop a leading U+FEFF from a string.
const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

/** A number with its wire type, made by `int`, `uint`, `f32` and `f64`. */
export class Typed {
  /**
   * @param {'int'|'uint'|'f32'|'f64'} type The wire type.
   * @param {number|bigint} value The number.
   */
  constructor(type, value) {
    this.type = type;
    this.value = value;
    Object.freeze(this);
  }
}

/**
 * Checks an integer against a range.
 * @param {string} type The wire type, for the error.
 * @param {number|bigint} v The integer.
 * @param {bigint} min Lowest value allowed.
 * @param {bigint} max Highest value allowed.
 * @returns {number|bigint} The integer, never negative zero.
 */
function checkInteger(type, v, min, max) {
  if (typeof v !== 'bigint') {
    if (typeof v !== 'number') throw new TypeError(`${type} needs a Number or a BigInt`);
    if (!Number.isSafeInteger(v)) {
      throw new RangeError(`${v} is not a safe integer; use a BigInt for large integers`);
    }
  }
  if (v < min || v > max) throw new RangeError(`${v} does not fit ${type}`);
  return v === 0 ? 0 : v;
}

/**
 * Encodes a number as a signed 64-bit integer.
 * @param {number|bigint} v An integer.
 * @returns {Typed} The typed number.
 */
export function int(v) {
  return new Typed('int', checkInteger('int', v, MIN_INT64, MAX_INT64));
}

/**
 * Encodes a number as an unsigned 64-bit integer.
 * @param {number|bigint} v An integer of at least 0.
 * @returns {Typed} The typed number.
 */
export function uint(v) {
  return new Typed('uint', checkInteger('uint', v, 0n, MAX_UINT64));
}

/**
 * Encodes a number as a 32-bit float, rounding it to the nearest one.
 * @param {number} v Any number.
 * @returns {Typed} The typed number.
 */
export function f32(v) {
  if (typeof v !== 'number') throw new TypeError('f32 needs a Number');
  return new Typed('f32', v);
}

/**
 * Encodes a number as a 64-bit float.
 * @param {number} v Any number.
 * @returns {Typed} The typed number.
 */
export function f64(v) {
  if (typeof v !== 'number') throw new TypeError('f64 needs a Number');
  return new Typed('f64', v);
}

/**
 * Reports whether v is an object that encodes as a map.
 * @param {*} v Any value.
 * @returns {boolean} True for an object literal or one without a prototype.
 */
export function isPlainObject(v) {
  if (typeof v !== 'object' || v === null || Array.isArray(v)) return false;
  const proto = Object.getPrototypeOf(v);
  // An object literal from another realm, such as an iframe, has that
  // realm's Object.prototype, the only prototype without one of its own.
  return proto === null || Object.getPrototypeOf(proto) === null;
}

const isBytes = (v) => ArrayBuffer.isView(v) && v[Symbol.toStringTag] === 'Uint8Array';

/**
 * Returns the UTF-8 bytes of a string.
 * @param {string} s The string.
 * @returns {Uint8Array} Its bytes.
 */
export function utf8(s) {
  if (!s.isWellFormed()) throw new TypeError('a string holds a lone surrogate, which UTF-8 cannot encode');
  return utf8Encoder.encode(s);
}

/**
 * Orders byte strings.
 * @param {Uint8Array} a One.
 * @param {Uint8Array} b The other.
 * @returns {number} Below, at or above 0 when a sorts before, with or after b.
 */
function compareBytes(a, b) {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

/** Builds an encoding in a buffer that grows as needed. */
export class Writer {
  #buf = new Uint8Array(256);
  #view = new DataView(this.#buf.buffer);
  #len = 0;

  /**
   * Makes room for n more bytes.
   * @param {number} n How many.
   * @returns {number} Where they start.
   */
  #reserve(n) {
    const at = this.#len;
    this.#len += n;
    if (this.#len > this.#buf.length) {
      const grown = new Uint8Array(Math.max(this.#len, this.#buf.length * 2));
      grown.set(this.#buf);
      this.#buf = grown;
      this.#view = new DataView(grown.buffer);
    }
    return at;
  }

  /** @param {number} b One byte. */
  byte(b) {
    const at = this.#reserve(1);
    this.#buf[at] = b;
  }

  /** @param {Uint8Array} b Bytes to copy. */
  raw(b) {
    const at = this.#reserve(b.length);
    this.#buf.set(b, at);
  }

  /** @param {Uint8Array} b Bytes to write after their length. */
  sized(b) {
    this.varint(b.length);
    this.raw(b);
  }

  /** @param {number|bigint} v An unsigned integer; a Number must be safe. */
  varint(v) {
    if (typeof v === 'bigint') {
      while (v > 0x7fn) {
        this.byte(Number(v & 0x7fn) | 0x80);
        v >>= 7n;
      }
      this.byte(Number(v));
      return;
    }
    while (v > 0x7f) {
      this.byte((v % 0x80) | 0x80);
      v = Math.floor(v / 0x80);
    }
    this.byte(v);
  }

  // Engines may keep the sign and payload bits a NaN was computed with.
  // Both float methods write the one standard NaN instead, so that equal
  // values encode to equal bytes.

  /** @param {number} v A number to write as a 32-bit float. */
  float32(v) {
    const at = this.#reserve(4);
    this.#view.setFloat32(at, Number.isNaN(v) ? NaN : v);
  }

  /** @param {number} v A number to write as a 64-bit float. */
  float64(v) {
    const at = this.#reserve(8);
    this.#view.setFloat64(at, Number.isNaN(v) ? NaN : v);
  }

  /** @returns {Uint8Array} A copy of what was written. */
  bytes() {
    return this.#buf.slice(0, this.#len);
  }
}

/** Encodes one value and keeps count of the values nested in it. */
class Encoder {
  #left = MAX_VALUES - 1;

  /** @param {Writer} w Where to write. */
  constructor(w) {
    this.w = w;
  }

  /**
   * Takes the values of one container from the limit.
   * @param {number} n How many it holds.
   * @param {number} depth The container's depth.
   */
  #enter(n, depth) {
    if (depth > MAX_DEPTH) throw new RangeError(`the value nests deeper than ${MAX_DEPTH} levels`);
    if (n > this.#left) throw new RangeError(`the value holds more than ${MAX_VALUES} values`);
    this.#left -= n;
  }

  /** @param {number|bigint} v An integer in the signed 64-bit range. */
  #int(v) {
    this.w.byte(TAG_INT);
    // Zigzag doubles the number, so a Number past half the safe range
    // needs a BigInt to stay exact.
    if (typeof v === 'number' && Math.abs(v) < 2 ** 52) {
      this.w.varint(v >= 0 ? v * 2 : v * -2 - 1);
      return;
    }
    const big = BigInt(v);
    this.w.varint(big >= 0n ? big * 2n : big * -2n - 1n);
  }

  /** @param {Typed} t A number with its type. */
  #typed(t) {
    switch (t.type) {
      case 'int':
        this.#int(t.value);
        return;
      case 'uint':
        this.w.byte(TAG_UINT);
        this.w.varint(t.value);
        return;
      case 'f32':
        this.w.byte(TAG_FLOAT32);
        this.w.float32(t.value);
        return;
      default:
        this.w.byte(TAG_FLOAT64);
        this.w.float64(t.value);
    }
  }

  /** @param {number} v Any Number. */
  #number(v) {
    if (!Number.isInteger(v) || Object.is(v, -0)) {
      this.w.byte(TAG_FLOAT64);
      this.w.float64(v);
      return;
    }
    if (!Number.isSafeInteger(v)) {
      throw new RangeError(`${v} is not a safe integer; use a BigInt, or f64 to send it as a float`);
    }
    this.#int(v);
  }

  /** @param {bigint} v Any BigInt. */
  #bigint(v) {
    if (v >= MIN_INT64 && v <= MAX_INT64) {
      this.#int(v);
    } else {
      this.#typed(uint(v));
    }
  }

  /**
   * @param {object} v A plain object.
   * @param {number} depth Its depth.
   */
  #map(v, depth) {
    const entries = [];
    for (const key of Object.keys(v)) {
      const value = v[key];
      if (value !== undefined) entries.push({ key: utf8(key), value });
    }
    this.#enter(entries.length, depth);
    entries.sort((a, b) => compareBytes(a.key, b.key));
    this.w.byte(TAG_MAP);
    this.w.varint(entries.length);
    for (const { key, value } of entries) {
      this.w.sized(key);
      this.value(value, depth);
    }
  }

  /**
   * @param {*} v The value.
   * @param {number} depth The depth of the container it is in, 0 for none.
   */
  value(v, depth) {
    switch (typeof v) {
      case 'boolean':
        this.w.byte(v ? TAG_TRUE : TAG_FALSE);
        return;
      case 'number':
        this.#number(v);
        return;
      case 'bigint':
        this.#bigint(v);
        return;
      case 'string':
        this.w.byte(TAG_STRING);
        this.w.sized(utf8(v));
        return;
      case 'object':
        break;
      default:
        throw new TypeError(`cannot encode a value of type ${typeof v}`);
    }
    if (v === null) {
      this.w.byte(TAG_NULL);
    } else if (v instanceof Typed) {
      this.#typed(v);
    } else if (isBytes(v)) {
      this.w.byte(TAG_BYTES);
      this.w.sized(v);
    } else if (Array.isArray(v)) {
      this.#enter(v.length, depth + 1);
      this.w.byte(TAG_ARRAY);
      this.w.varint(v.length);
      for (const el of v) this.value(el, depth + 1);
    } else if (isPlainObject(v)) {
      this.#map(v, depth + 1);
    } else {
      throw new TypeError(`cannot encode a ${v.constructor?.name ?? 'object'}; use a plain object, an array or a Uint8Array`);
    }
  }
}

/**
 * Writes the encoding of a value.
 * @param {Writer} w Where to write.
 * @param {*} v The value.
 */
export function writeValue(w, v) {
  new Encoder(w).value(v, 0);
}

/**
 * Encodes a value.
 *
 * An integer Number in the safe range becomes an int, and any other Number
 * a float64. A BigInt becomes an int, or a uint when it fits only that.
 * @param {*} v null, a boolean, a number, a string, a Uint8Array, an array
 *   or a plain object, nested to 64 levels.
 * @returns {Uint8Array} The encoding.
 */
export function encodeValue(v) {
  const w = new Writer();
  writeValue(w, v);
  return w.bytes();
}

/**
 * Returns the error for input that is not a valid encoding.
 * @param {string} problem What is wrong with it.
 * @returns {MtError} The error, with code `bad_frame`.
 */
export function malformed(problem) {
  return new MtError('bad_frame', `malformed input: ${problem}`);
}

/** Reads an encoding from start to end. */
export class Reader {
  #buf;
  #view;
  #off = 0;

  /** @param {Uint8Array} buf The input. */
  constructor(buf) {
    this.#buf = buf;
    this.#view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  /** @returns {number} How many bytes are left. */
  get left() {
    return this.#buf.length - this.#off;
  }

  /**
   * Moves past n bytes.
   * @param {number} n How many.
   * @returns {number} Where they start.
   */
  #take(n) {
    if (n > this.left) throw malformed('it ends too early');
    const at = this.#off;
    this.#off += n;
    return at;
  }

  /** @returns {number} The next byte. */
  byte() {
    return this.#buf[this.#take(1)];
  }

  /** @returns {number|bigint} An unsigned integer; a Number when it is safe. */
  varint() {
    let low = 0; // the first seven bytes, 49 bits, which a Number holds
    let high = 0n;
    for (let i = 0; ; i++) {
      const b = this.byte();
      if (i === 9 && b > 1) throw malformed('a varint overflows 64 bits');
      if (i < 7) {
        low += (b & 0x7f) * 2 ** (7 * i);
      } else {
        high |= BigInt(b & 0x7f) << BigInt(7 * i);
      }
      if (b < 0x80) {
        if (b === 0 && i > 0) throw malformed('a varint is not minimal');
        return high === 0n ? low : simplify(high + BigInt(low));
      }
    }
  }

  /** @returns {Uint8Array} Bytes after their length, not copied. */
  sized() {
    const n = this.varint();
    if (n > this.left) throw malformed('a length exceeds the input');
    const at = this.#take(n);
    return this.#buf.subarray(at, at + n);
  }

  /** @returns {number} A 32-bit float. */
  float32() {
    return this.#view.getFloat32(this.#take(4));
  }

  /** @returns {number} A 64-bit float. */
  float64() {
    return this.#view.getFloat64(this.#take(8));
  }
}

/**
 * Turns a BigInt into a Number when it is safe.
 * @param {bigint} v The integer.
 * @returns {number|bigint} The same integer.
 */
function simplify(v) {
  const n = Number(v);
  return Number.isSafeInteger(n) ? n : v;
}

/**
 * Decodes UTF-8.
 * @param {Uint8Array} b The bytes.
 * @returns {string} The string.
 */
export function fromUtf8(b) {
  try {
    return utf8Decoder.decode(b);
  } catch {
    throw malformed('a string is not valid UTF-8');
  }
}

/** Decodes one value and keeps count of the values nested in it. */
class Decoder {
  #left = MAX_VALUES - 1;

  /**
   * @param {Reader} r The input.
   * @param {boolean} typed Whether numbers come back as Typed.
   */
  constructor(r, typed) {
    this.r = r;
    this.typed = typed;
  }

  /**
   * @param {'int'|'uint'|'f32'|'f64'} type The wire type.
   * @param {number|bigint} v The number.
   * @returns {number|bigint|Typed} What the caller gets.
   */
  #number(type, v) {
    return this.typed ? new Typed(type, v) : v;
  }

  /** @returns {number|bigint} A signed integer. */
  #int() {
    const u = this.r.varint();
    if (typeof u === 'number') return u % 2 === 0 ? u / 2 : -(u + 1) / 2;
    return simplify(u % 2n === 0n ? u / 2n : -(u + 1n) / 2n);
  }

  /**
   * Reads a container's count and takes it from the limit before anything
   * is stored.
   * @param {number} depth The container's depth.
   * @returns {number} The count.
   */
  #enter(depth) {
    if (depth > MAX_DEPTH) throw malformed('it nests too deep');
    const n = this.r.varint();
    if (n > this.r.left) throw malformed('a count exceeds the input');
    if (n > this.#left) throw malformed('it holds too many values');
    this.#left -= n;
    return n;
  }

  /**
   * @param {number} depth The array's depth.
   * @returns {Array<*>} The array.
   */
  #array(depth) {
    const n = this.#enter(depth);
    const out = [];
    for (let i = 0; i < n; i++) out.push(this.value(depth));
    return out;
  }

  /**
   * @param {number} depth The map's depth.
   * @returns {object} The map.
   */
  #map(depth) {
    const n = this.#enter(depth);
    const out = {};
    let prev = null;
    for (let i = 0; i < n; i++) {
      const raw = this.r.sized();
      if (prev !== null && compareBytes(prev, raw) >= 0) throw malformed('map keys are not in ascending order');
      prev = raw;
      const key = fromUtf8(raw);
      const value = this.value(depth);
      if (key === '__proto__') {
        // Assigning it would set the object's prototype instead.
        Object.defineProperty(out, key, { value, writable: true, enumerable: true, configurable: true });
      } else {
        out[key] = value;
      }
    }
    return out;
  }

  /**
   * @param {number} depth The depth of the container it is in, 0 for none.
   * @returns {*} The value.
   */
  value(depth) {
    const tag = this.r.byte();
    switch (tag) {
      case TAG_NULL:
        return null;
      case TAG_FALSE:
        return false;
      case TAG_TRUE:
        return true;
      case TAG_INT:
        return this.#number('int', this.#int());
      case TAG_UINT:
        return this.#number('uint', this.r.varint());
      case TAG_FLOAT32:
        return this.#number('f32', this.r.float32());
      case TAG_FLOAT64:
        return this.#number('f64', this.r.float64());
      case TAG_STRING:
        return fromUtf8(this.r.sized());
      case TAG_BYTES:
        // Copied into a plain Uint8Array even when the input is a subclass,
        // such as Node's Buffer, whose slice would share its memory.
        return new Uint8Array(this.r.sized());
      case TAG_ARRAY:
        return this.#array(depth + 1);
      case TAG_MAP:
        return this.#map(depth + 1);
      default:
        throw malformed(`unknown value tag ${tag}`);
    }
  }
}

/**
 * Reads the value that fills the rest of the input.
 * @param {Reader} r The input.
 * @param {boolean} [typed] Whether numbers come back as Typed.
 * @returns {*} The value.
 */
export function readLastValue(r, typed = false) {
  const v = new Decoder(r, typed).value(0);
  if (r.left !== 0) throw malformed('there are bytes after the value');
  return v;
}

/**
 * Decodes a value. An integer becomes a Number when it is safe, else a
 * BigInt; both float types become a Number.
 * @param {Uint8Array} buf The encoding, with nothing after it.
 * @param {{typed?: boolean}} [options] With `typed`, every number comes
 *   back as what `int`, `uint`, `f32` and `f64` return, so its wire type is
 *   kept.
 * @returns {*} The value.
 */
export function decodeValue(buf, { typed = false } = {}) {
  return readLastValue(new Reader(buf), typed);
}
