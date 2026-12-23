import { readFileSync } from 'node:fs';

import { f32, f64, int, uint } from '../../src/index.js';
import { Typed } from '../../src/value.js';

/**
 * Reads one of the files that the Go tests read too. Their README describes
 * the format.
 * @param {string} name The file's name.
 * @returns {Array<{name: string, hex: string, value: *, invalid?: boolean}>} The cases.
 */
export function readVectors(name) {
  return JSON.parse(readFileSync(new URL(`../../../../testdata/vectors/${name}`, import.meta.url), 'utf8'));
}

export const fromHex = (hex) => new Uint8Array(Buffer.from(hex, 'hex'));
export const toHex = (bytes) => Buffer.from(bytes).toString('hex');

/** Turns a value as the files write it into one that encodes to its bytes. */
export function fromTagged(v) {
  if (v === null || typeof v !== 'object') return v;
  if (Array.isArray(v)) return v.map(fromTagged);
  const [[type, arg]] = Object.entries(v);
  switch (type) {
    case 'int':
      return int(BigInt(arg));
    case 'uint':
      return uint(BigInt(arg));
    case 'f32':
      return f32(Buffer.from(arg, 'hex').readFloatBE());
    case 'f64':
      return f64(Buffer.from(arg, 'hex').readDoubleBE());
    case 'bytes':
      return fromHex(arg);
    case 'map':
      return Object.fromEntries(Object.entries(arg).map(([k, el]) => [k, fromTagged(el)]));
    default:
      throw new Error(`unknown type ${type}`);
  }
}

/** Turns a decoded value, with its types kept, into the files' form. */
export function toTagged(v) {
  if (v instanceof Typed) {
    if (v.type === 'int' || v.type === 'uint') return { [v.type]: String(v.value) };
    const b = Buffer.alloc(v.type === 'f32' ? 4 : 8);
    if (v.type === 'f32') b.writeFloatBE(v.value);
    else b.writeDoubleBE(v.value);
    return { [v.type]: b.toString('hex') };
  }
  if (v === null || typeof v !== 'object') return v;
  if (Array.isArray(v)) return v.map(toTagged);
  if (v instanceof Uint8Array) return { bytes: toHex(v) };
  return { map: Object.fromEntries(Object.entries(v).map(([k, el]) => [k, toTagged(el)])) };
}
