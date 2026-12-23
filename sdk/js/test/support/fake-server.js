import assert from 'node:assert/strict';

import { uint } from '../../src/index.js';
import { connectWithClock } from '../../src/client.js';
import { decodeFrame, encodeFrame } from '../../src/frame.js';
import { Kind, decodeMessage, encodeMessage } from '../../src/message.js';

export const HEARTBEAT_MS = 10000;
export const WINDOW_MS = 60000;

/** Lets promise callbacks run. */
export const settle = () =>
  new Promise((resolve) => {
    setImmediate(resolve);
  });

/** A clock that moves only when told to. */
export class FakeClock {
  #now = 1000;
  #timers = new Map();
  #nextTimer = 1;

  now = () => this.#now;

  setTimeout = (fn, ms) => {
    const id = this.#nextTimer++;
    this.#timers.set(id, { fn, at: this.#now + ms });
    return id;
  };

  clearTimeout = (id) => {
    this.#timers.delete(id);
  };

  /** How many timers are waiting. */
  get waiting() {
    return this.#timers.size;
  }

  /** Moves on, running each timer at its time. */
  advance(ms) {
    const end = this.#now + ms;
    for (;;) {
      const [id, next] = [...this.#timers].filter(([, t]) => t.at <= end).sort((a, b) => a[1].at - b[1].at)[0] ?? [];
      if (!next) break;
      this.#timers.delete(id);
      this.#now = Math.max(this.#now, next.at);
      next.fn();
    }
    this.#now = end;
  }

  /** Moves on without running timers, as a browser may do in a hidden tab. */
  stall(ms) {
    this.#now += ms;
  }
}

/** One WebSocket as the client sees it, with the server's side to drive it. */
class FakeSocket {
  sent = [];
  closed = false;

  /** Finishes the WebSocket's own handshake. */
  accept() {
    this.onopen({});
  }

  send(frame) {
    this.sent.push(decodeMessage(decodeFrame(frame)));
  }

  close() {
    this.closed = true;
  }

  /** Sends bytes to the client as one WebSocket message. */
  raw(data) {
    this.onmessage({ data: data instanceof Uint8Array ? data.slice().buffer : data });
  }

  /** Sends a message to the client. */
  message(m) {
    this.raw(encodeFrame(encodeMessage(m)));
  }

  /** Closes the connection from the server's side. */
  drop(code = 1006) {
    this.onclose({ code });
  }

  /** Takes the messages sent since the last call. */
  take() {
    return this.sent.splice(0);
  }
}

const token = (n) => new Uint8Array(16).fill(n);

/** A server under the test's control, and a client connected to it. */
export class Harness {
  clock = new FakeClock();
  /** @type {FakeSocket[]} */
  sockets = [];
  welcomeBody = {
    version: uint(1),
    session: 's1',
    token: token(1),
    max_frame: uint(65536),
    heartbeat_ms: uint(HEARTBEAT_MS),
    resume_window_ms: uint(WINDOW_MS),
  };
  events = [];
  #nextId = 1;

  /** Starts connecting, and returns the promise for the client. */
  dial(options = {}) {
    const { sockets } = this;
    const promise = connectWithClock(
      'ws://test',
      {
        WebSocket: function WebSocket() {
          const socket = new FakeSocket();
          sockets.push(socket);
          return socket;
        },
        ...options,
      },
      this.clock,
    );
    promise.catch(() => {}); // the test awaits it later
    return promise;
  }

  /** Connects a client and records its events. */
  static async start(options) {
    const h = new Harness();
    const promise = h.dial(options);
    h.socket.accept();
    [h.hello] = h.socket.take();
    h.socket.message({ kind: Kind.WELCOME, body: h.welcomeBody });
    h.client = await promise;
    for (const event of ['state', 'message', 'error', 'close']) {
      h.client.on(event, (arg) => h.events.push([event, arg]));
    }
    return h;
  }

  /** The latest connection. */
  get socket() {
    return this.sockets.at(-1);
  }

  /** Numbers a session message and sends it to the client. */
  push(m) {
    const id = this.#nextId++;
    this.socket.message({ ...m, id });
    return id;
  }

  /** Answers a request. */
  reply(request, body) {
    return this.push({ kind: Kind.REPLY, replyTo: request.id, target: request.target, body });
  }

  /** Refuses a request. */
  refuse(request, code) {
    return this.push({ kind: Kind.ERROR, replyTo: request.id, target: request.target, body: { code } });
  }

  /** Accepts the client's resume on the latest connection. */
  resume(lastReceived, tokenByte = 2) {
    this.socket.accept();
    const [greeting] = this.socket.take();
    assert.equal(greeting.kind, Kind.RESUME);
    this.socket.message({
      kind: Kind.RESUMED,
      body: { ...this.welcomeBody, token: token(tokenByte), last_received: uint(lastReceived) },
    });
    return greeting;
  }
}

/** The IDs of messages. */
export const ids = (messages) => messages.map((m) => m.id);
