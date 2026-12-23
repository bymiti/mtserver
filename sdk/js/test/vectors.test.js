import assert from 'node:assert/strict';
import { test } from 'node:test';

import { decodeFrame, encodeFrame } from '../src/frame.js';
import { Kind, decodeMessage, encodeMessage } from '../src/message.js';
import { decodeValue, encodeValue } from '../src/value.js';
import { fromHex, fromTagged, readVectors, toHex, toTagged } from './support/vectors.js';

for (const c of readVectors('values.json')) {
  test(`value: ${c.name}`, () => {
    const bytes = fromHex(c.hex);
    if (c.invalid) {
      assert.throws(() => decodeValue(bytes), { name: 'MtError', code: 'bad_frame' });
      return;
    }
    const decoded = decodeValue(bytes, { typed: true });
    assert.deepEqual(toTagged(decoded), c.value);
    assert.equal(toHex(encodeValue(decoded)), c.hex);
    assert.equal(toHex(encodeValue(fromTagged(c.value))), c.hex);
  });
}

for (const c of readVectors('messages.json')) {
  test(`message: ${c.name}`, () => {
    const bytes = fromHex(c.hex);
    if (c.invalid) {
      assert.throws(() => decodeMessage(bytes), { name: 'MtError', code: 'bad_frame' });
      return;
    }
    const m = decodeMessage(bytes, { typed: true });
    const target = m.target && Object.fromEntries(Object.entries(m.target).map(([k, id]) => [k, String(id)]));
    assert.deepEqual(
      { kind: m.kind, id: String(m.id), reply_to: String(m.replyTo), target, name: m.name, body: toTagged(m.body) },
      { ...c.value, kind: Kind[c.value.kind.toUpperCase()] },
    );
    assert.equal(toHex(encodeMessage(m)), c.hex);
  });
}

for (const c of readVectors('frames.json')) {
  test(`frame: ${c.name}`, () => {
    const bytes = fromHex(c.hex);
    if (c.invalid) {
      assert.throws(() => decodeFrame(bytes), (err) => ['bad_frame', 'frame_too_large'].includes(err.code));
      return;
    }
    if (c.value.deflate) {
      assert.throws(() => decodeFrame(bytes), { name: 'MtError', code: 'unsupported_frame' });
      return;
    }
    assert.equal(toHex(decodeFrame(bytes)), c.value.payload);
    assert.equal(toHex(encodeFrame(fromHex(c.value.payload))), c.hex);
  });
}
