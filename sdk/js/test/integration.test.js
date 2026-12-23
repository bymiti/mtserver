import assert from 'node:assert/strict';
import { test } from 'node:test';

import { connect } from '../src/index.js';

// The address of a server that runs the tic-tac-toe example as game 1.
const url = process.env.MTSERVER_TEST_WS_URL;
const GAME = 1;

/** Connects a player whose connection the test can cut. */
async function player(t) {
  let socket;
  class Tracked extends WebSocket {
    constructor(...args) {
      super(...args);
      socket = this;
    }
  }
  const client = await connect(url, { client: 'mtserver-client tests', WebSocket: Tracked });
  t.after(() => client.close());
  const states = [];
  client.on('state', (state) => states.push(state));
  const cut = () => {
    socket.close();
    // A closing WebSocket waits for the server first. A lost network does
    // not, so the client hears of the loss at once.
    socket.onclose({ code: 1006 });
  };
  return { client, states, cut };
}

/** Records a room's messages and lets the test wait for the next one. */
function inbox(room) {
  const received = [];
  const waiting = [];
  const add = (m) => {
    const next = waiting.shift();
    if (next) next(m);
    else received.push(m);
  };
  room.on('message', add);
  room.on('closed', ({ reason }) => add({ name: 'closed', body: { reason } }));
  return () =>
    received.length > 0
      ? Promise.resolve(received.shift())
      : new Promise((resolve) => {
          waiting.push(resolve);
        });
}

test('two players finish a match although one connection drops', { skip: !url && 'MTSERVER_TEST_WS_URL is not set', timeout: 30000 }, async (t) => {
  const x = await player(t);
  const o = await player(t);
  // A variable of its own keeps other matches on the server out of this one.
  const filters = { test: x.client.session };

  const first = await x.client.quickJoin(GAME, { filters, create: { capacity: 2 } });
  assert.deepEqual(first.joined, { mark: 'X' });
  const listed = await o.client.listRooms(GAME, { filters });
  assert.deepEqual(listed.map((r) => [r.room, r.players, r.capacity]), [[first.room.id, 1, 2]]);
  const second = await o.client.quickJoin(GAME, { filters });
  assert.equal(second.room.id, first.room.id);
  assert.deepEqual(second.joined, { mark: 'O' });

  const nextX = inbox(first.room);
  const nextO = inbox(second.room);
  const both = async (name) => {
    const [a, b] = await Promise.all([nextX(), nextO()]);
    assert.equal(a.name, name);
    assert.deepEqual(a, b);
    return a.body;
  };

  // The game sends start while the second player is still joining.
  assert.deepEqual(await both('start'), { x: x.client.session, o: o.client.session, turn: x.client.session });
  await assert.rejects(second.room.request('move', { cell: 0 }), { code: 'forbidden' });

  // The connection is cut with a move on its way, and another move is
  // played before the player is back.
  const move = first.room.request('move', { cell: 0 });
  x.cut();
  assert.equal(x.client.state, 'resuming');
  const seen = await nextO();
  assert.deepEqual([seen.name, seen.body.cell], ['moved', 0]);
  await second.room.request('move', { cell: 3 });
  await move;
  assert.deepEqual(x.states, ['resuming', 'open']);
  assert.deepEqual(await nextX(), seen, 'the resume replays what was missed');
  assert.equal((await both('moved')).cell, 3);

  for (const [room, cell] of [[first.room, 1], [second.room, 4], [first.room, 2]]) {
    await room.request('move', { cell });
    assert.equal((await both('moved')).cell, cell);
  }
  const over = await both('over');
  assert.deepEqual([over.winner, over.how], [x.client.session, 'line']);
  assert.deepEqual(await both('closed'), { reason: 'over' });
  assert.deepEqual(o.states, []);
});
