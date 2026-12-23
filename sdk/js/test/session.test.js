import assert from 'node:assert/strict';
import { test } from 'node:test';

import { uint } from '../src/index.js';
import { Kind } from '../src/message.js';
import { HEARTBEAT_MS, Harness, WINDOW_MS, ids, settle } from './support/fake-server.js';

const lost = (reason) => (err) => err.code === 'session_lost' && err.details.reason === reason;
const ofKind = (messages, kind) => messages.filter((m) => m.kind === kind);

test('connect says hello and resolves with the session', async () => {
  const h = await Harness.start({ client: 'game/1.0', maxFrame: 8192 });
  assert.deepEqual(h.hello.body, { client: 'game/1.0', max_frame: 8192, versions: [1] });
  assert.equal(h.client.session, 's1');
  assert.equal(h.client.state, 'open');
  h.client.close();
  assert.equal(h.clock.waiting, 0);
});

test('connect fails with the server’s error, a lost connection or silence', async () => {
  let h = new Harness();
  let promise = h.dial();
  h.socket.accept();
  h.socket.message({ kind: Kind.ERROR, body: { code: 'rate_limited', message: 'full' } });
  await assert.rejects(promise, { code: 'rate_limited', message: 'full' });
  assert.equal(h.clock.waiting, 0);

  h = new Harness();
  promise = h.dial();
  h.socket.drop();
  await assert.rejects(promise, { code: 'connection_failed', details: { closeCode: 1006 } });
  h.clock.advance(WINDOW_MS);
  assert.equal(h.sockets.length, 1, 'a failed first connection is not retried');

  h = new Harness();
  promise = h.dial({ requestTimeoutMs: 3000 });
  h.clock.advance(3000);
  await assert.rejects(promise, { code: 'timeout' });
  assert.ok(h.socket.closed);
});

test('connect refuses bad options', async () => {
  for (const options of [
    { maxFrame: 100 },
    { maxFrame: 2 ** 25 },
    { requestTimeoutMs: 0 },
    { client: 'x'.repeat(256) },
    { WebSocket: null },
  ]) {
    await assert.rejects(new Harness().dial(options), (err) => err instanceof RangeError || err instanceof TypeError);
  }
});

test('requests are numbered from 1 and settle with their own answers', async () => {
  const h = await Harness.start();
  const first = h.client.request(null, 'a', { x: 1 });
  const second = h.client.request({ game: 1 }, 'b');
  const [a, b] = h.socket.take();
  assert.deepEqual([a.id, b.id], [1, 2]);
  assert.deepEqual(b.target, { game: 1 });
  h.reply(b, 'two');
  h.refuse(a, 'forbidden');
  assert.equal(await second, 'two');
  await assert.rejects(first, { name: 'MtError', code: 'forbidden' });
});

test('messages sent during a drop go out after resumed, in order, without those the server has', async () => {
  const h = await Harness.start();
  const answer = h.client.request(null, 'one');
  h.client.send(null, 'two');
  h.client.send(null, 'three');
  const [one] = h.socket.take();
  h.push({ kind: Kind.MESSAGE, name: 'hi' });
  const old = h.socket;
  old.drop();
  assert.equal(h.client.state, 'resuming');
  h.client.send(null, 'four');
  assert.deepEqual(old.take(), [], 'nothing goes to a lost connection');

  h.clock.advance(249);
  assert.equal(h.sockets.length, 1);
  h.clock.advance(1);
  assert.equal(h.sockets.length, 2);
  h.client.send(null, 'five');
  h.socket.accept();
  const [resume, ...early] = h.socket.take();
  assert.deepEqual(early, [], 'only resume may be sent before resumed');
  assert.equal(resume.kind, Kind.RESUME);
  assert.deepEqual(resume.body, {
    versions: [1],
    max_frame: 1048576,
    session: 's1',
    token: new Uint8Array(16).fill(1),
    last_received: 1,
  });
  h.client.send(null, 'six');
  assert.deepEqual(h.socket.take(), []);

  h.socket.message({ kind: Kind.RESUMED, body: { ...h.welcomeBody, token: new Uint8Array(16).fill(2), last_received: uint(2) } });
  const resent = h.socket.take();
  assert.deepEqual(ids(resent), [3, 4, 5, 6]);
  assert.deepEqual(resent.map((m) => m.name), ['three', 'four', 'five', 'six']);
  assert.equal(h.client.state, 'open');

  h.reply(one, 'late');
  assert.equal(await answer, 'late', 'a request survives the resume');
  h.client.send(null, 'seven');
  assert.deepEqual(ids(h.socket.take()), [7]);
});

test('each resume uses the newest token the client has read', async () => {
  const h = await Harness.start();
  h.socket.drop();
  h.clock.advance(250);
  h.socket.accept();
  assert.equal(h.socket.take()[0].body.token[0], 1);
  h.socket.drop(); // before resumed arrives, so the old token stays
  h.clock.advance(500);
  assert.equal(h.resume(0, 2).body.token[0], 1);
  h.socket.drop();
  h.clock.advance(250);
  assert.equal(h.resume(0, 3).body.token[0], 2);
});

test('events of a connection that was given up on are ignored', async () => {
  const h = await Harness.start();
  const old = h.socket;
  old.drop();
  h.clock.advance(250);
  h.resume(0);
  old.message({ kind: Kind.MESSAGE, id: 1, name: 'stale' });
  old.drop();
  assert.equal(h.client.state, 'open');
  assert.equal(h.events.filter(([e]) => e === 'message').length, 0);
});

test('a duplicate message is ignored, and a gap drops the connection to resume', async () => {
  const h = await Harness.start();
  const send = (id, name) => h.socket.message({ kind: Kind.MESSAGE, id, name });
  const names = () => h.events.filter(([e]) => e === 'message').map(([, m]) => m.name);
  send(1, 'a');
  send(1, 'a again');
  send(2, 'b');
  assert.deepEqual(names(), ['a', 'b']);
  assert.equal(h.client.state, 'open');

  send(4, 'd');
  assert.deepEqual(names(), ['a', 'b']);
  assert.equal(h.client.state, 'resuming');
  assert.ok(h.socket.closed);
  h.clock.advance(250);
  assert.equal(h.resume(0).body.last_received, 2);
  send(3, 'c');
  send(4, 'd');
  assert.deepEqual(names(), ['a', 'b', 'c', 'd']);
});

test('a bye that allows it is followed by a resume at once', async () => {
  const h = await Harness.start();
  h.client.send(null, 'kept');
  h.socket.message({ kind: Kind.BYE, body: { reason: 'shutdown', resume: true } });
  assert.equal(h.sockets.length, 2, 'no wait before connecting');
  assert.equal(h.client.state, 'resuming');
  h.resume(0);
  assert.deepEqual(ids(h.socket.take()), [1]);
  assert.deepEqual(h.events, [['state', 'resuming'], ['state', 'open']]);
});

test('a bye without resume ends the session', async () => {
  const h = await Harness.start();
  const pending = h.client.request(null, 'x');
  h.socket.message({ kind: Kind.BYE, body: { reason: 'overflow' } });
  await assert.rejects(pending, lost('overflow'));
  assert.equal(h.client.state, 'closed');
  const [event, { reason, error }] = h.events.at(-1);
  assert.deepEqual([event, reason, error.code], ['close', 'overflow', 'session_lost']);
  assert.throws(() => h.client.send(null, 'y'), { code: 'session_lost' });
  await assert.rejects(h.client.request(null, 'y'), { code: 'session_lost' });
  h.clock.advance(WINDOW_MS);
  assert.equal(h.sockets.length, 1, 'no new session is started');
  assert.equal(h.clock.waiting, 0);
});

test('resume_rejected ends the session', async () => {
  const h = await Harness.start();
  const pending = h.client.request(null, 'x');
  h.socket.drop();
  h.clock.advance(250);
  h.socket.accept();
  h.socket.message({ kind: Kind.ERROR, body: { code: 'resume_rejected' } });
  await assert.rejects(pending, lost('resume_rejected'));
  assert.equal(h.events.at(-1)[1].reason, 'resume_rejected');
  h.clock.advance(WINDOW_MS);
  assert.equal(h.sockets.length, 2);
  assert.equal(h.clock.waiting, 0);
});

test('a resume that fails for another reason is tried again', async () => {
  const h = await Harness.start();
  h.socket.drop();
  h.clock.advance(250);
  h.socket.accept();
  h.socket.message({ kind: Kind.ERROR, body: { code: 'internal' } });
  assert.equal(h.client.state, 'resuming');
  h.clock.advance(500);
  h.resume(0);
  assert.equal(h.client.state, 'open');
});

test('reconnecting backs off from 250 ms to 5 s until the window has passed', async () => {
  const h = await Harness.start({ requestTimeoutMs: 2 * WINDOW_MS });
  const pending = h.client.request(null, 'x');
  const start = h.clock.now();
  h.socket.drop();
  const waits = [];
  let last = start;
  for (let known = 1; h.client.state === 'resuming'; h.clock.advance(10)) {
    if (h.sockets.length > known) {
      known = h.sockets.length;
      waits.push(h.clock.now() - last);
      last = h.clock.now();
      h.socket.drop();
    }
  }
  assert.deepEqual(waits.slice(0, 7), [250, 500, 1000, 2000, 4000, 5000, 5000]);
  assert.ok(Math.abs(h.clock.now() - start - WINDOW_MS) <= 20);
  await assert.rejects(pending, lost('resume_window_expired'));
  assert.equal(h.clock.waiting, 0);
});

test('a message over the server’s limit fails locally and takes no ID', async () => {
  const h = await Harness.start();
  const body = new Uint8Array(65536);
  assert.throws(() => h.client.send(null, 'big', body), { code: 'frame_too_large' });
  await assert.rejects(h.client.request(null, 'big', body), { code: 'frame_too_large' });
  assert.throws(() => h.client.send(null, 'bad', new Map()), TypeError);
  assert.deepEqual(h.socket.take(), []);
  h.client.send(null, 'small');
  assert.deepEqual(ids(h.socket.take()), [1]);
});

test('close code 1009 ends the session instead of resending the message', async () => {
  const h = await Harness.start();
  const pending = h.client.request(null, 'big');
  h.socket.drop(1009);
  await assert.rejects(pending, { code: 'frame_too_large' });
  assert.equal(h.client.state, 'closed');
  assert.equal(h.events.at(-1)[1].error.code, 'frame_too_large');
  h.clock.advance(WINDOW_MS);
  assert.equal(h.sockets.length, 1);
});

test('a message too large for the server resumed on is not resent', async () => {
  const h = await Harness.start();
  h.client.send(null, 'big', new Uint8Array(10000));
  h.socket.drop();
  h.clock.advance(250);
  h.welcomeBody.max_frame = uint(4096);
  h.resume(0);
  assert.equal(h.client.state, 'closed');
  assert.equal(ofKind(h.socket.take(), Kind.MESSAGE).length, 0);
  assert.equal(h.events.at(-1)[1].reason, 'frame_too_large');
});

test('unacknowledged sends are limited to 4 MiB', async () => {
  const h = await Harness.start();
  const body = new Uint8Array(60000);
  let sent = 0;
  assert.throws(
    () => {
      for (; sent < 100; sent++) h.client.send(null, 'x', body);
    },
    { code: 'backpressure' },
  );
  assert.equal(sent, Math.floor(4194304 / 60015));
  assert.ok(ofKind(h.socket.take(), Kind.PING).length >= 3, 'the client asks for acknowledgements as it sends');
  h.socket.message({ kind: Kind.PONG, body: { last_received: uint(sent) } });
  h.client.send(null, 'x', body);
  assert.deepEqual(ids(h.socket.take()), [sent + 1]);
});

test('a large replay is acknowledged without waiting for the next heartbeat', async () => {
  const h = await Harness.start();
  h.socket.drop();
  const body = new Uint8Array(60000);
  const held = Math.floor(4194304 / 60015);
  for (let i = 0; i < held; i++) h.client.send(null, 'x', body);
  assert.throws(() => h.client.send(null, 'x', body), { code: 'backpressure' });
  h.clock.advance(250);
  h.resume(0);
  const resent = h.socket.take();
  assert.deepEqual(ids(ofKind(resent, Kind.MESSAGE)), Array.from({ length: held }, (_, i) => i + 1));
  assert.equal(ofKind(resent, Kind.PING).length, 3, 'one ping for each MiB');
});

test('a server ping is answered with a pong that acknowledges what arrived', async () => {
  const h = await Harness.start();
  h.push({ kind: Kind.MESSAGE, name: 'a' });
  h.socket.message({ kind: Kind.PING, body: { last_received: uint(0) } });
  const [pong] = h.socket.take();
  assert.equal(pong.kind, Kind.PONG);
  assert.deepEqual(pong.body, { last_received: 1 });
});

test('the client pings every 0.8 heartbeats and drops a server silent for 2.5', async () => {
  const h = await Harness.start();
  h.clock.advance(0.8 * HEARTBEAT_MS - 1);
  assert.deepEqual(h.socket.take(), []);
  h.clock.advance(1);
  assert.deepEqual(h.socket.take().map((m) => m.kind), [Kind.PING]);
  h.socket.message({ kind: Kind.PONG, body: { last_received: uint(0) } });

  h.clock.advance(2.5 * HEARTBEAT_MS - 1);
  assert.equal(ofKind(h.socket.take(), Kind.PING).length, 3);
  assert.equal(h.client.state, 'open');
  h.clock.advance(1);
  assert.equal(h.client.state, 'resuming');
  assert.ok(h.sockets[0].closed);
});

test('a busy server is acknowledged after 256 messages or 1 MiB', async () => {
  const h = await Harness.start();
  for (let i = 0; i < 255; i++) h.push({ kind: Kind.MESSAGE, name: 'x' });
  assert.deepEqual(h.socket.take(), []);
  h.push({ kind: Kind.MESSAGE, name: 'x' });
  const [ping] = h.socket.take();
  assert.deepEqual([ping.kind, ping.body], [Kind.PING, { last_received: 256 }]);

  const body = new Uint8Array(300000);
  for (let i = 0; i < 3; i++) h.push({ kind: Kind.MESSAGE, name: 'x', body });
  assert.deepEqual(h.socket.take(), []);
  h.push({ kind: Kind.MESSAGE, name: 'x', body });
  assert.deepEqual(h.socket.take().map((m) => m.kind), [Kind.PING]);
});

test('with timers stalled in a hidden tab, a received message makes a due ping go out', async () => {
  const h = await Harness.start();
  h.clock.stall(0.8 * HEARTBEAT_MS - 1);
  h.push({ kind: Kind.MESSAGE, name: 'a' });
  assert.deepEqual(h.socket.take(), []);
  h.clock.stall(1);
  h.push({ kind: Kind.MESSAGE, name: 'b' });
  assert.deepEqual(h.socket.take().map((m) => m.kind), [Kind.PING]);
});

test('a timer that runs late pings and gives the server time to answer', async () => {
  const h = await Harness.start();
  h.clock.stall(2.7 * HEARTBEAT_MS);
  h.clock.advance(0);
  assert.equal(h.client.state, 'open');
  assert.deepEqual(h.socket.take().map((m) => m.kind), [Kind.PING]);
  h.clock.advance(HEARTBEAT_MS - 1);
  assert.equal(h.client.state, 'open');
  h.clock.advance(1);
  assert.equal(h.client.state, 'resuming');
});

test('a request times out on its own, and its late answer is ignored', async () => {
  const h = await Harness.start({ requestTimeoutMs: 1000 });
  const slow = h.client.request(null, 'slow');
  const [request] = h.socket.take();
  h.clock.advance(1000);
  await assert.rejects(slow, { code: 'timeout' });
  h.reply(request, 'late');
  assert.equal(h.client.state, 'open');
});

test('input that cannot be decoded ends the session', async () => {
  const cases = [
    ['bad_frame', 'text'],
    ['bad_frame', Uint8Array.of(0, 0, 0, 1, 0, 0xff)],
    ['unsupported_frame', Uint8Array.of(0, 0, 0, 2, 1, 3, 0)],
    ['frame_too_large', Uint8Array.of(0, 0xff, 0, 0, 0)],
  ];
  for (const [reason, data] of cases) {
    const h = await Harness.start();
    const pending = h.client.request(null, 'x');
    h.socket.take();
    h.socket.raw(data);
    await assert.rejects(pending, { code: reason === 'bad_frame' ? 'session_lost' : reason });
    assert.equal(h.events.at(-1)[1].reason, reason);
    assert.deepEqual(h.socket.take().map((m) => [m.kind, m.body]), [[Kind.BYE, { resume: false }]]);
    assert.ok(h.socket.closed);
  }
});

test('the server cannot acknowledge what was never sent', async () => {
  const h = await Harness.start();
  h.socket.message({ kind: Kind.PONG, body: { last_received: uint(1) } });
  assert.equal(h.client.state, 'closed');
});

test('a fatal error from the server ends the session, and an unknown code does not', async () => {
  const h = await Harness.start();
  h.socket.message({ kind: Kind.ERROR, body: { code: 'new_code' } });
  assert.equal(h.client.state, 'open');
  assert.equal(h.events.at(-1)[1].code, 'new_code');
  h.socket.message({ kind: Kind.ERROR, body: { code: 'protocol_violation' } });
  assert.equal(h.client.state, 'closed');
  assert.equal(h.events.at(-1)[1].reason, 'protocol_violation');
});

test('a request from the server is refused with not_found', async () => {
  const h = await Harness.start();
  const id = h.push({ kind: Kind.REQUEST, name: 'who' });
  const [answer] = h.socket.take();
  assert.deepEqual([answer.kind, answer.id, answer.replyTo, answer.body.code], [Kind.ERROR, 1, id, 'not_found']);
});

test('close says bye, fails pending requests and reports no error', async () => {
  const h = await Harness.start();
  const pending = h.client.request(null, 'x');
  h.socket.take();
  h.client.close();
  h.client.close();
  await assert.rejects(pending, lost('closed'));
  assert.deepEqual(h.socket.take().map((m) => m.kind), [Kind.BYE]);
  assert.ok(h.socket.closed);
  assert.deepEqual(h.events, [['state', 'closed'], ['close', { reason: 'closed', error: null }]]);
});

test('closing from a state listener stops the resume', async () => {
  const h = await Harness.start();
  h.client.on('state', (state) => {
    if (state === 'resuming') h.client.close();
  });
  h.socket.drop();
  await settle();
  assert.equal(h.client.state, 'closed');
  assert.equal(h.clock.waiting, 0);
});
