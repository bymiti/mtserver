import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Kind } from '../src/message.js';
import { Harness, settle } from './support/fake-server.js';

const inRoom = (room, name, body) => ({ kind: Kind.MESSAGE, target: { room }, name, body });

/** Records a room's events. */
function record(room) {
  const events = [];
  for (const event of ['message', 'error', 'closed']) room.on(event, (arg) => events.push([event, arg]));
  return events;
}

/** Creates room 7. */
async function createRoom(h) {
  const promise = h.client.createRoom(1);
  h.reply(h.socket.take().at(-1), { room: 7, joined: null });
  return (await promise).room;
}

test('createRoom puts the settings beside the game’s options', async () => {
  const h = await Harness.start();
  const promise = h.client.createRoom(1, { options: { map: 'x' }, capacity: 2, password: 'p', vars: { open: true } });
  const [request] = h.socket.take();
  assert.equal(request.name, 'room.create');
  assert.deepEqual(request.target, { game: 1 });
  assert.deepEqual(request.body, { map: 'x', room: { capacity: 2, password: 'p', vars: { open: true } } });
  h.reply(request, { room: 7, joined: { mark: 'X' } });
  const { room, joined } = await promise;
  assert.equal(room.id, 7);
  assert.deepEqual(joined, { mark: 'X' });

  h.client.createRoom(1).catch(() => {});
  h.client.createRoom(1, { options: [1] }).catch(() => {});
  assert.deepEqual(h.socket.take().map((m) => m.body), [null, [1]]);
  await assert.rejects(h.client.createRoom(1, { options: { room: 1 } }), TypeError);
  await assert.rejects(h.client.createRoom(1, { options: [1], capacity: 2 }), TypeError);
  await assert.rejects(h.client.createRoom(1, { capacity: -1 }), RangeError);
  assert.deepEqual(h.socket.take(), []);
});

test('joinRoom sends the body with the password in it', async () => {
  const h = await Harness.start();
  const promise = h.client.joinRoom(7, { password: 'p', body: { token: 't' } });
  const [request] = h.socket.take();
  assert.deepEqual([request.name, request.target], ['room.join', { room: 7 }]);
  assert.deepEqual(request.body, { token: 't', password: 'p' });
  h.reply(request, 'welcome');
  const { room, joined } = await promise;
  assert.deepEqual([room.id, joined], [7, 'welcome']);

  h.client.joinRoom(8, { body: [1] }).catch(() => {});
  h.client.joinRoom(9).catch(() => {});
  assert.deepEqual(h.socket.take().map((m) => m.body), [[1], null]);
  await assert.rejects(h.client.joinRoom(7, { password: 'p', body: [1] }), TypeError);
  await assert.rejects(h.client.joinRoom(7, { body: { password: 'p' } }), TypeError);
  await assert.rejects(h.client.joinRoom(0), RangeError);
});

test('quickJoin and listRooms send what they are given', async () => {
  const h = await Harness.start();
  h.client.quickJoin(1, { filters: { mode: 'duel' }, create: { capacity: 2 }, join: { token: 't' } }).catch(() => {});
  h.client.quickJoin(1, { create: {} }).catch(() => {});
  h.client.quickJoin(1).catch(() => {});
  const list = h.client.listRooms(1, { filters: { mode: 'duel' }, after: 5, limit: 10 });
  const requests = h.socket.take();
  assert.deepEqual(requests.map((m) => m.body), [
    { filters: { mode: 'duel' }, create: { room: { capacity: 2 } }, join: { token: 't' } },
    { create: {} },
    {},
    { filters: { mode: 'duel' }, after: 5, limit: 10 },
  ]);
  h.reply(requests[3], { rooms: [{ room: 6 }] });
  assert.deepEqual(await list, [{ room: 6 }]);
});

test('what a game sends during the join reaches the room’s first listeners, in order', async () => {
  const h = await Harness.start();
  const promise = h.client.createRoom(1);
  const [request] = h.socket.take();
  h.push(inRoom(7, 'start', 1));
  h.push({ kind: Kind.ERROR, target: { room: 7 }, body: { code: 'internal' } });
  h.push(inRoom(8, 'other'));
  h.reply(request, { room: 7, joined: null });
  h.push(inRoom(7, 'after', 2));
  const { room } = await promise;
  await settle();
  h.push(inRoom(7, 'before listening', 3));

  const events = record(room);
  assert.deepEqual(events, [], 'not from inside on()');
  h.push(inRoom(7, 'while waiting', 4));
  await settle();
  h.push(inRoom(7, 'live', 5));
  assert.deepEqual(
    events.map(([event, arg]) => [event, arg.name === 'MtError' ? arg.code : arg.name]),
    [
      ['message', 'start'],
      ['error', 'internal'],
      ['message', 'after'],
      ['message', 'before listening'],
      ['message', 'while waiting'],
      ['message', 'live'],
    ],
  );
  assert.deepEqual(
    h.events.filter(([event]) => event === 'message').map(([, m]) => [m.target, m.name]),
    [[{ room: 8 }, 'other']],
    'a room that no join led to goes to the client',
  );
});

test('a room that closed while the player was joining says so', async () => {
  const h = await Harness.start();
  const promise = h.client.joinRoom(7);
  const [request] = h.socket.take();
  h.reply(request, null);
  h.push(inRoom(7, 'room.closed', { reason: 'game_lost' }));
  const events = record((await promise).room);
  await settle();
  assert.deepEqual(events, [['closed', { reason: 'game_lost' }]]);
});

test('messages for no known room go to the client, and so do those from the server', async () => {
  const h = await Harness.start();
  h.push({ kind: Kind.MESSAGE, name: 'user.message', body: { player: 's2', body: 'hi' } });
  h.push(inRoom(9, 'x'));
  h.push({ kind: Kind.ERROR, target: { room: 9 }, body: { code: 'not_found' } });
  assert.deepEqual(h.events.slice(0, 2), [
    ['message', { target: null, name: 'user.message', body: { player: 's2', body: 'hi' } }],
    ['message', { target: { room: 9 }, name: 'x', body: null }],
  ]);
  assert.equal(h.events[2][1].code, 'not_found');
});

test('a room sends to itself, and leave takes it off the client', async () => {
  const h = await Harness.start();
  const room = await createRoom(h);
  const events = record(room);
  room.send('wave');
  const move = room.request('move', { cell: 4 });
  const [wave, request] = h.socket.take();
  assert.deepEqual([wave.kind, wave.target, wave.name], [Kind.MESSAGE, { room: 7 }, 'wave']);
  h.reply(request, 'ok');
  assert.equal(await move, 'ok');

  const left = room.leave();
  const [leave] = h.socket.take();
  assert.equal(leave.name, 'room.leave');
  h.reply(leave, null);
  await left;
  h.push(inRoom(7, 'x'));
  await settle();
  assert.deepEqual(events, []);
  assert.equal(h.events.at(-1)[1].name, 'x');
});

test('the end of the session closes its rooms', async () => {
  const h = await Harness.start();
  const events = record(await createRoom(h));
  await settle();
  h.socket.message({ kind: Kind.BYE, body: {} });
  assert.deepEqual(events, [['closed', { reason: 'session_lost' }]]);
  assert.equal(h.events.at(-1)[1].reason, 'ended');
});

test('a room whose join timed out for the caller is left when the answer comes', async () => {
  const h = await Harness.start({ requestTimeoutMs: 1000 });
  const promise = h.client.quickJoin(1, { create: {} });
  const [request] = h.socket.take();
  h.clock.advance(1000);
  await assert.rejects(promise, { code: 'timeout' });
  h.push(inRoom(7, 'start'));
  h.reply(request, { room: 7, joined: null });
  const [leave] = h.socket.take();
  assert.deepEqual([leave.name, leave.target], ['room.leave', { room: 7 }]);
  assert.deepEqual(h.events, [], 'the caller never hears of the room');
});

test('a join that cannot be sent does not keep holding messages back', async () => {
  const h = await Harness.start();
  await assert.rejects(h.client.joinRoom(7, { body: new Map() }), TypeError);
  h.push(inRoom(7, 'x'));
  assert.equal(h.events.at(-1)[0], 'message');
});

test('listeners can be removed, and an unknown event is refused', async () => {
  const h = await Harness.start();
  let calls = 0;
  const off = h.client.on('message', () => calls++);
  h.push({ kind: Kind.MESSAGE, name: 'a' });
  off();
  h.push({ kind: Kind.MESSAGE, name: 'b' });
  assert.equal(calls, 1);
  assert.throws(() => h.client.on('mesage', () => {}), TypeError);
});
