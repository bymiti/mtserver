import assert from 'node:assert/strict';
import { test } from 'node:test';

import { f32, f64, int, uint } from '../src/index.js';
import { decodeMessage, encodeMessage } from '../src/message.js';
import { MAX_DEPTH, MAX_VALUES, decodeValue, encodeValue } from '../src/value.js';
import { fromHex, toHex, toTagged } from './support/vectors.js';

/** Encodes a value and returns what its types were on the wire. */
const wireForm = (v) => toTagged(decodeValue(encodeValue(v), { typed: true }));

test('a Number picks its wire type by its value', () => {
  assert.deepEqual(wireForm(3), { int: '3' });
  assert.deepEqual(wireForm(0), { int: '0' });
  assert.deepEqual(wireForm(Number.MAX_SAFE_INTEGER), { int: '9007199254740991' });
  assert.deepEqual(wireForm(Number.MIN_SAFE_INTEGER), { int: '-9007199254740991' });
  assert.deepEqual(wireForm(1.5), { f64: '3ff8000000000000' });
  assert.deepEqual(wireForm(-0), { f64: '8000000000000000' });
  assert.deepEqual(wireForm(NaN), { f64: '7ff8000000000000' });
  assert.deepEqual(wireForm(-Infinity), { f64: 'fff0000000000000' });
  for (const v of [2 ** 53, -(2 ** 53), 1e300]) assert.throws(() => encodeValue(v), RangeError);
});

test('a BigInt becomes an int, or a uint when only that holds it', () => {
  assert.deepEqual(wireForm(5n), { int: '5' });
  assert.deepEqual(wireForm(2n ** 63n - 1n), { int: '9223372036854775807' });
  assert.deepEqual(wireForm(-(2n ** 63n)), { int: '-9223372036854775808' });
  assert.deepEqual(wireForm(2n ** 63n), { uint: '9223372036854775808' });
  assert.throws(() => encodeValue(2n ** 64n), RangeError);
  assert.throws(() => encodeValue(-(2n ** 63n) - 1n), RangeError);
});

test('wrappers force a type and check the range', () => {
  assert.deepEqual(wireForm([int(1n), uint(1), f32(1.5), f64(3)]), [
    { int: '1' },
    { uint: '1' },
    { f32: '3fc00000' },
    { f64: '4008000000000000' },
  ]);
  assert.deepEqual(wireForm(uint(-0)), { uint: '0' });
  assert.throws(() => uint(-1), RangeError);
  assert.throws(() => uint(2n ** 64n), RangeError);
  assert.throws(() => int(2n ** 63n), RangeError);
  assert.throws(() => int(1.5), RangeError);
  assert.throws(() => int(2 ** 53), RangeError);
  assert.throws(() => int('1'), TypeError);
  assert.throws(() => f64(1n), TypeError);
  assert.throws(() => f32('1'), TypeError);
});

test('integers decode to a Number when it is safe, else to a BigInt', () => {
  for (const wrap of [int, uint]) {
    assert.equal(decodeValue(encodeValue(wrap(2n ** 53n - 1n))), 2 ** 53 - 1);
    assert.equal(decodeValue(encodeValue(wrap(2n ** 53n))), 2n ** 53n);
  }
  assert.equal(decodeValue(encodeValue(int(-(2n ** 53n) + 1n))), -(2 ** 53) + 1);
  assert.equal(decodeValue(encodeValue(int(-(2n ** 53n)))), -(2n ** 53n));
  assert.equal(decodeValue(encodeValue(f32(1.5))), 1.5);
});

test('plain objects skip undefined entries, and other objects are refused', () => {
  const bare = Object.assign(Object.create(null), { a: 1 });
  assert.deepEqual(decodeValue(encodeValue({ a: 1, b: undefined })), { a: 1 });
  assert.deepEqual(decodeValue(encodeValue(bare)), { a: 1 });
  class Point {}
  for (const v of [new Map(), new Date(), new Point(), new Uint16Array(1), new ArrayBuffer(1), undefined, [undefined], () => {}, Symbol('s')]) {
    assert.throws(() => encodeValue(v), TypeError);
  }
});

test('a decoded __proto__ key stays an ordinary key', () => {
  const v = decodeValue(encodeValue(JSON.parse('{"__proto__": {"admin": true}}')));
  assert.deepEqual(Object.keys(v), ['__proto__']);
  assert.equal(Object.getPrototypeOf(v), Object.prototype);
  assert.equal(v.admin, undefined);
});

test('lone surrogates are refused in strings and keys', () => {
  assert.throws(() => encodeValue('\ud800'), TypeError);
  assert.throws(() => encodeValue({ '\udc00': 1 }), TypeError);
});

test('depth is limited on both sides, cycles included', () => {
  const nest = (n) => {
    let v = null;
    for (let i = 0; i < n; i++) v = [v];
    return v;
  };
  encodeValue(nest(MAX_DEPTH));
  assert.throws(() => encodeValue(nest(MAX_DEPTH + 1)), RangeError);
  const cycle = {};
  cycle.self = cycle;
  assert.throws(() => encodeValue(cycle), RangeError);
});

test('the number of values is limited on both sides, across nested containers', () => {
  const most = new Array(MAX_VALUES - 1).fill(null);
  const encoded = encodeValue(most);
  assert.equal(decodeValue(encoded).length, MAX_VALUES - 1);
  assert.throws(() => encodeValue([...most, null]), RangeError);
  const half = new Array(MAX_VALUES / 2).fill(null);
  assert.throws(() => encodeValue([half, half]), RangeError);

  // The same arrays, written by hand because the encoder refuses them.
  const nulls = new Uint8Array(MAX_VALUES);
  const over = Uint8Array.of(0x09, 0x80, 0x80, 0x04, ...nulls);
  assert.throws(() => decodeValue(over), { code: 'bad_frame' });
  const encodedHalf = encodeValue(half);
  assert.throws(() => decodeValue(Uint8Array.of(0x09, 2, ...encodedHalf, ...encodedHalf)), { code: 'bad_frame' });
});

test('decoded bytes do not share memory with the input', () => {
  const input = Buffer.from('0802cafe', 'hex');
  const v = decodeValue(input);
  input[2] = 0;
  assert.equal(toHex(v), 'cafe');
  assert.equal(v.constructor, Uint8Array);
});

test('a decoder reads only its own part of a larger buffer', () => {
  assert.equal(decodeValue(fromHex('ffff063ff8000000000000ffff').subarray(2, 11)), 1.5);
});

test('messages are checked before they are encoded', () => {
  const request = { kind: 5, id: 1, name: 'x' };
  assert.equal(decodeMessage(encodeMessage({ ...request, target: { room: 7n } })).target.room, 7);
  assert.throws(() => encodeMessage({ ...request, name: '' }), TypeError);
  assert.throws(() => encodeMessage({ ...request, name: 5 }), TypeError);
  assert.throws(() => encodeMessage({ ...request, name: 'é'.repeat(128) }), RangeError);
  assert.throws(() => encodeMessage({ ...request, target: { room: 0 } }), RangeError);
  assert.throws(() => encodeMessage({ ...request, target: { room: 1, game: 1 } }), TypeError);
  assert.throws(() => encodeMessage({ ...request, target: 'lobby' }), TypeError);
});
