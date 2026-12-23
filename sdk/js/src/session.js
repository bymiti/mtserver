import { MtError } from './errors.js';
import { DEFAULT_MAX_FRAME, MAX_FRAME_LIMIT, MIN_FRAME_LIMIT, decodeFrame, encodeFrame } from './frame.js';
import { Kind, decodeMessage, encodeMessage } from './message.js';
import { isPlainObject, malformed, uint, utf8 } from './value.js';

const PROTOCOL_VERSION = 1;

// The client pings a little sooner than the server asks for, so a ping that
// is slow to arrive does not make the connection look silent.
const PING_INTERVALS = 0.8;
const SILENT_INTERVALS = 2.5;

// The server ends a session that leaves too much unacknowledged, so a busy
// one is acknowledged long before the next ping is due.
const PING_AFTER_MESSAGES = 256;
const PING_AFTER_BYTES = 1048576;

const MAX_UNACKED_BYTES = 4194304;

const MIN_BACKOFF_MS = 250;
const MAX_BACKOFF_MS = 5000;

// setTimeout fires at once when asked to wait longer than this.
const MAX_TIMEOUT_MS = 2147483647;

const MAX_CLIENT_LENGTH = 255;

/** Connection errors after which the server would refuse the session again. */
const FATAL_CODES = new Set([
  'bad_frame',
  'frame_too_large',
  'protocol_violation',
  'unsupported_version',
  'resume_rejected',
]);

/** Reasons that are an error code of their own; the others are `session_lost`. */
const REASONS_WITH_CODE = new Set(['frame_too_large', 'unsupported_frame']);

/**
 * The time functions a session uses, replaced in tests.
 * @typedef {object} Clock
 * @property {() => number} now Milliseconds on a clock that never goes back.
 * @property {(fn: () => void, ms: number) => *} setTimeout As the global one.
 * @property {(timer: *) => void} clearTimeout As the global one.
 */

/** @type {Clock} */
export const systemClock = {
  now: () => performance.now(),
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (timer) => clearTimeout(timer),
};

/**
 * What a session tells its owner.
 * @typedef {object} SessionEvents
 * @property {(state: string) => void} onState The state changed.
 * @property {(m: import('./message.js').Message) => void} onMessage A
 *   one-way message or an unsolicited error arrived.
 * @property {(reason: string, error: MtError|null) => void} onEnd The
 *   session ended; the error is null when `close` ended it.
 */

/**
 * What to do with the outcome of a request, besides settling its promise.
 * Each function runs before the next message from the server is handled.
 * @typedef {object} RequestHooks
 * @property {(body: *) => *} [reply] Turns the reply's body into the
 *   request's result.
 * @property {(body: *) => void} [late] A reply came after the request had
 *   timed out.
 * @property {() => void} [done] No answer is outstanding any more.
 */

/**
 * Returns an integer field of a control message.
 * @param {object} body The message's body.
 * @param {string} key The field's name.
 * @param {number} min The lowest value allowed.
 * @param {number} [max] The highest value allowed.
 * @returns {number|bigint} The field.
 */
function integerField(body, key, min, max = Infinity) {
  const v = body[key];
  const isInteger = typeof v === 'bigint' || Number.isInteger(v);
  if (!isInteger || v < min || v > max) throw malformed(`the field ${key} is missing or invalid`);
  return v;
}

/**
 * Returns the map a control message or an error carries.
 * @param {import('./message.js').Message} m The message.
 * @returns {object} Its body.
 */
function mapBody(m) {
  if (!isPlainObject(m.body)) throw malformed('the body of a control message or an error is not a map');
  return m.body;
}

/**
 * Reads an error message.
 * @param {import('./message.js').Message} m The message.
 * @returns {MtError} The error it reports.
 */
export function errorFrom(m) {
  const { code, message, details } = mapBody(m);
  if (typeof code !== 'string' || code === '') throw malformed('an error has no code');
  return new MtError(code, typeof message === 'string' ? message : undefined, details);
}

/**
 * One session with the server. It outlives its connections: when one drops,
 * the session connects again and resumes, and both sides resend what the
 * other had not received.
 */
export class Session {
  /** @type {'connecting'|'open'|'resuming'|'closed'} */
  state = 'connecting';
  /** The session's ID, which is also the player's name in games. */
  id = '';

  #url;
  #options;
  #events;
  #clock;

  /** @type {{resolve: () => void, reject: (err: Error) => void}|null} */
  #opening = null;

  /** @type {WebSocket|null} */
  #ws = null;
  #ready = false; // the handshake on #ws is done
  #handshakeTimer;

  #token = new Uint8Array();
  #serverMaxFrame = DEFAULT_MAX_FRAME;
  #heartbeatMs = 0;
  #resumeWindowMs = 0;

  #lastSent = 0;
  /** @type {Array<{id: number, payload: Uint8Array}>} */
  #unacked = [];
  #unackedBytes = 0;
  #lastReceived = 0;

  #backoffMs = MIN_BACKOFF_MS;
  #retryTimer;
  #windowTimer;

  #heartbeatTimer;
  #lastPing = 0;
  #lastHeard = 0;
  /** When the client first pinged since it last heard anything, or null. */
  #unansweredPing = null;
  #messagesSincePing = 0;
  #bytesSincePing = 0;
  #sentSincePing = 0;

  /** @type {Map<number, object>} */
  #pending = new Map();

  /**
   * @param {string|URL} url The server's WebSocket address.
   * @param {object} options What `connect` takes.
   * @param {SessionEvents} events Who to tell.
   * @param {Clock} clock The time functions.
   */
  constructor(url, options, events, clock) {
    const {
      client,
      maxFrame = DEFAULT_MAX_FRAME,
      requestTimeoutMs = 15000,
      WebSocket = globalThis.WebSocket,
    } = options;
    if (client !== undefined && (typeof client !== 'string' || utf8(client).length > MAX_CLIENT_LENGTH)) {
      throw new TypeError(`client must be a string of at most ${MAX_CLIENT_LENGTH} bytes`);
    }
    if (!Number.isInteger(maxFrame) || maxFrame < MIN_FRAME_LIMIT || maxFrame > MAX_FRAME_LIMIT) {
      throw new RangeError(`maxFrame must be an integer from ${MIN_FRAME_LIMIT} to ${MAX_FRAME_LIMIT}`);
    }
    if (typeof requestTimeoutMs !== 'number' || !(requestTimeoutMs > 0)) {
      throw new RangeError('requestTimeoutMs must be a number above 0');
    }
    if (typeof WebSocket !== 'function') {
      throw new TypeError('there is no global WebSocket here; pass one in the options');
    }
    this.#url = url;
    this.#options = { client, maxFrame, requestTimeoutMs, WebSocket };
    this.#events = events;
    this.#clock = clock;
  }

  /**
   * Makes the first connection and starts the session.
   * @returns {Promise<void>} Settles once the server has answered.
   */
  open() {
    return new Promise((resolve, reject) => {
      this.#opening = { resolve, reject };
      this.#connect();
    });
  }

  /**
   * Sends a request.
   * @param {import('./message.js').Target} target Who it is for.
   * @param {string} name What it asks.
   * @param {*} [body] Its body.
   * @param {RequestHooks} [hooks] What to do with the outcome.
   * @returns {Promise<*>} The reply's body.
   */
  request(target, name, body, hooks = {}) {
    return new Promise((resolve, reject) => {
      let id;
      try {
        id = this.#enqueue({ kind: Kind.REQUEST, target, name, body });
      } catch (err) {
        hooks.done?.();
        reject(err);
        return;
      }
      const entry = { resolve, reject, hooks, timedOut: false, timer: undefined };
      entry.timer = this.#after(this.#options.requestTimeoutMs, () => {
        // The entry stays, since the answer may still come.
        entry.timedOut = true;
        reject(new MtError('timeout', `the server did not answer "${name}" in time`));
      });
      this.#pending.set(id, entry);
    });
  }

  /**
   * Sends a one-way message.
   * @param {import('./message.js').Target} target Who it is for.
   * @param {string} name What it is.
   * @param {*} [body] Its body.
   */
  send(target, name, body) {
    this.#enqueue({ kind: Kind.MESSAGE, target, name, body });
  }

  /** Ends the session for good. */
  close() {
    if (this.state !== 'closed') this.#end('closed', { byUser: true });
  }

  /**
   * @param {number} ms How long to wait.
   * @param {() => void} fn What to do then.
   * @returns {*} The timer.
   */
  #after(ms, fn) {
    return this.#clock.setTimeout(fn, Math.min(ms, MAX_TIMEOUT_MS));
  }

  /** @param {string} state The new state. */
  #setState(state) {
    this.state = state;
    this.#events.onState(state);
  }

  // Connections.

  /** Opens a connection and starts its handshake. */
  #connect() {
    const ws = new this.#options.WebSocket(this.#url);
    this.#ws = ws;
    ws.binaryType = 'arraybuffer';
    this.#handshakeTimer = this.#after(this.#options.requestTimeoutMs, () => {
      this.#drop(new MtError('timeout', 'the server did not answer the handshake in time'));
    });
    // A connection given up on may still deliver events, which are ignored.
    ws.onopen = () => {
      if (this.#ws === ws) this.#transmit(this.#greeting());
    };
    ws.onmessage = (event) => {
      if (this.#ws === ws) this.#receive(event.data);
    };
    ws.onclose = (event) => {
      if (this.#ws === ws) this.#closed(event.code);
    };
    ws.onerror = () => {}; // a close event always follows
  }

  /** Lets go of the connection, if any. */
  #disconnect() {
    const ws = this.#ws;
    this.#ws = null;
    this.#ready = false;
    this.#clock.clearTimeout(this.#handshakeTimer);
    this.#clock.clearTimeout(this.#heartbeatTimer);
    ws?.close();
  }

  /** @returns {Uint8Array} The first message of a connection. */
  #greeting() {
    const { client, maxFrame } = this.#options;
    const body = { versions: [uint(PROTOCOL_VERSION)], max_frame: uint(maxFrame) };
    if (this.state === 'connecting') {
      if (client) body.client = client;
      return encodeMessage({ kind: Kind.HELLO, body });
    }
    body.session = this.id;
    body.token = this.#token;
    body.last_received = uint(this.#lastReceived);
    return encodeMessage({ kind: Kind.RESUME, body });
  }

  /** @param {Uint8Array} payload A message to send now. */
  #transmit(payload) {
    this.#ws.send(encodeFrame(payload));
  }

  /** @param {number} code Why the WebSocket closed. */
  #closed(code) {
    // A server closes with 1009, and says nothing else, when a message is
    // over its limit. Such a message is still unacknowledged, and resending
    // it would close every later connection too.
    if (code === 1009 && this.#ready && this.#unacked.length > 0) {
      this.#ready = false;
      this.#end('frame_too_large', { message: 'a message was larger than the server accepts' });
      return;
    }
    this.#drop(new MtError('connection_failed', 'the connection to the server closed', { closeCode: code }));
  }

  /**
   * Handles the loss of a connection: resumes the session, or gives up when
   * there is none yet.
   * @param {MtError} error What happened, for a first connection.
   * @param {boolean} [atOnce] Whether to connect again without waiting.
   */
  #drop(error, atOnce = false) {
    this.#disconnect();
    if (this.state === 'connecting') {
      this.#end(error.code, { error });
      return;
    }
    if (this.state === 'open') {
      this.#backoffMs = MIN_BACKOFF_MS;
      this.#windowTimer = this.#after(this.#resumeWindowMs, () => {
        this.#end('resume_window_expired', { message: 'the connection could not be restored in time' });
      });
      this.#setState('resuming');
      if (this.state !== 'resuming') return; // a listener closed the session
    }
    if (atOnce) {
      this.#reconnect();
      return;
    }
    this.#retryTimer = this.#after(this.#backoffMs, () => this.#reconnect());
    this.#backoffMs = Math.min(this.#backoffMs * 2, MAX_BACKOFF_MS);
  }

  /** Tries once more to resume the session. */
  #reconnect() {
    try {
      this.#connect();
    } catch (err) {
      this.#drop(new MtError('connection_failed', String(err)));
    }
  }

  /**
   * Ends the session. Nothing more is sent or received, and every request
   * without an answer fails.
   * @param {string} reason Why, for the owner.
   * @param {object} [options] How it ends.
   * @param {string} [options.message] An explanation, for the error.
   * @param {MtError} [options.error] The error itself, in place of one made
   *   from the reason.
   * @param {boolean} [options.byUser] Whether the owner asked for it.
   */
  #end(reason, { message, error, byUser = false } = {}) {
    if (this.#ready && this.#ws) {
      // Without a bye the server would keep the player in its rooms until
      // the resume window closes.
      this.#transmit(encodeMessage({ kind: Kind.BYE, body: { resume: false } }));
    }
    this.#disconnect();
    this.#clock.clearTimeout(this.#retryTimer);
    this.#clock.clearTimeout(this.#windowTimer);
    this.#unacked = [];
    this.#unackedBytes = 0;
    error ??= new MtError(
      REASONS_WITH_CODE.has(reason) ? reason : 'session_lost',
      message ?? `the session has ended: ${reason}`,
      { reason },
    );
    const pending = [...this.#pending.values()];
    this.#pending.clear();
    const opening = this.#opening;
    this.#opening = null;
    this.state = 'closed';
    if (opening) {
      opening.reject(error); // nobody has seen this session yet
      return;
    }
    for (const entry of pending) {
      this.#clock.clearTimeout(entry.timer);
      entry.hooks.done?.();
      entry.reject(error);
    }
    this.#events.onState('closed');
    this.#events.onEnd(reason, byUser ? null : error);
  }

  // Receiving.

  /** @param {*} data The data of a WebSocket message. */
  #receive(data) {
    this.#lastHeard = this.#clock.now();
    this.#unansweredPing = null;
    try {
      if (typeof data === 'string') throw malformed('a WebSocket message holds text');
      const payload = decodeFrame(new Uint8Array(data), this.#options.maxFrame);
      const m = decodeMessage(payload);
      if (this.#ready) {
        this.#handle(m, payload.length);
      } else {
        this.#handshake(m);
      }
    } catch (err) {
      if (!(err instanceof MtError)) throw err;
      // The server would send the same bytes again after a resume.
      this.#end(err.code, { message: err.message, error: this.state === 'connecting' ? err : undefined });
      return;
    }
    // Browsers slow the timers of a hidden tab, so a page that only
    // receives still has to notice when a ping is due.
    if (this.#ready) this.#checkHeartbeat();
  }

  /** @param {import('./message.js').Message} m The server's answer to the greeting. */
  #handshake(m) {
    const resuming = this.state === 'resuming';
    if (m.kind === Kind.ERROR) {
      const error = errorFrom(m);
      if (resuming && !FATAL_CODES.has(error.code)) {
        this.#drop(error); // such as a server that is briefly out of order
      } else {
        this.#end(error.code, { message: error.message, error: resuming ? undefined : error });
      }
      return;
    }
    if (m.kind !== (resuming ? Kind.RESUMED : Kind.WELCOME)) throw malformed('the handshake got an unexpected answer');
    const body = mapBody(m);
    integerField(body, 'version', PROTOCOL_VERSION, PROTOCOL_VERSION);
    const maxFrame = integerField(body, 'max_frame', MIN_FRAME_LIMIT, MAX_FRAME_LIMIT);
    const heartbeatMs = integerField(body, 'heartbeat_ms', 1);
    const resumeWindowMs = integerField(body, 'resume_window_ms', 0);
    const lastReceived = resuming ? integerField(body, 'last_received', 0) : 0;
    if (typeof body.session !== 'string' || body.session === '' || !(body.token instanceof Uint8Array)) {
      throw malformed('the handshake has no session or token');
    }
    this.id = body.session;
    this.#token = body.token;
    this.#serverMaxFrame = maxFrame;
    this.#heartbeatMs = Number(heartbeatMs);
    this.#resumeWindowMs = Number(resumeWindowMs);
    this.#clock.clearTimeout(this.#handshakeTimer);
    this.#clock.clearTimeout(this.#windowTimer);
    this.#ready = true;
    this.#startHeartbeat();
    if (resuming) {
      this.#replay(lastReceived);
      if (this.state === 'closed') return;
    }
    const opening = this.#opening;
    this.#opening = null;
    if (opening) {
      this.state = 'open';
      opening.resolve();
    } else {
      this.#setState('open');
    }
  }

  /**
   * Resends what the server missed.
   * @param {number|bigint} lastReceived The last message it did receive.
   */
  #replay(lastReceived) {
    const firstHeld = this.#lastSent - this.#unacked.length + 1;
    if (lastReceived < firstHeld - 1) {
      throw malformed('the server has lost messages it had acknowledged');
    }
    this.#acknowledged(lastReceived);
    // A server restarted with another limit may no longer take a message.
    if (this.#unacked.some((m) => m.payload.length > this.#serverMaxFrame)) {
      this.#end('frame_too_large', { message: 'a message to resend is larger than the server now accepts' });
      return;
    }
    for (const m of this.#unacked) this.#transmitNumbered(m.payload);
  }

  /**
   * Forgets the messages the server has received.
   * @param {number|bigint} lastReceived The last of them.
   */
  #acknowledged(lastReceived) {
    if (lastReceived > this.#lastSent) throw malformed('the server acknowledged a message that was never sent');
    let n = 0;
    while (n < this.#unacked.length && this.#unacked[n].id <= lastReceived) {
      this.#unackedBytes -= this.#unacked[n].payload.length;
      n++;
    }
    this.#unacked.splice(0, n);
  }

  /**
   * @param {import('./message.js').Message} m A message after the handshake.
   * @param {number} size The size of its encoding.
   */
  #handle(m, size) {
    switch (m.kind) {
      case Kind.PING:
        this.#acknowledged(integerField(mapBody(m), 'last_received', 0));
        this.#transmit(this.#heartbeat(Kind.PONG));
        return;
      case Kind.PONG:
        this.#acknowledged(integerField(mapBody(m), 'last_received', 0));
        return;
      case Kind.BYE: {
        const { resume, reason } = mapBody(m);
        this.#ready = false; // a bye is not answered
        if (resume === true) {
          this.#drop(new MtError('connection_failed', 'the server said to reconnect'), true);
        } else {
          this.#end(typeof reason === 'string' && reason ? reason : 'ended');
        }
        return;
      }
      case Kind.HELLO:
      case Kind.WELCOME:
      case Kind.RESUME:
      case Kind.RESUMED:
        throw malformed('a handshake message came after the handshake');
    }
    if (m.kind === Kind.ERROR && m.id === 0) {
      const error = errorFrom(m);
      if (FATAL_CODES.has(error.code)) {
        this.#end(error.code, { message: error.message });
      } else {
        this.#events.onMessage(m);
      }
      return;
    }
    if (m.id <= this.#lastReceived) return; // already handled
    if (m.id !== this.#lastReceived + 1) {
      this.#drop(new MtError('connection_failed', 'a message from the server is missing'));
      return;
    }
    this.#lastReceived = m.id;
    this.#messagesSincePing++;
    this.#bytesSincePing += size;
    this.#dispatch(m);
  }

  /** @param {import('./message.js').Message} m A session message, in order. */
  #dispatch(m) {
    if (m.kind === Kind.REQUEST) {
      // Version 1 servers ask clients nothing, but a request needs an answer.
      this.#enqueue({
        kind: Kind.ERROR,
        replyTo: m.id,
        target: m.target,
        body: { code: 'not_found', message: 'this client answers no requests' },
      });
      return;
    }
    if (m.replyTo === 0) {
      if (m.kind === Kind.ERROR) errorFrom(m); // checked before anyone reads it
      this.#events.onMessage(m);
      return;
    }
    const error = m.kind === Kind.ERROR ? errorFrom(m) : null;
    const entry = this.#pending.get(m.replyTo);
    if (!entry) return;
    this.#pending.delete(m.replyTo);
    this.#clock.clearTimeout(entry.timer);
    const { reply, late, done } = entry.hooks;
    try {
      if (error) {
        entry.reject(error);
      } else if (entry.timedOut) {
        late?.(m.body);
      } else {
        entry.resolve(reply ? reply(m.body) : m.body);
      }
    } catch (err) {
      entry.reject(err);
    }
    done?.();
  }

  // Sending.

  /**
   * Numbers a session message, keeps it until the server has it, and sends
   * it when there is a connection.
   * @param {Partial<import('./message.js').Message> & {kind: number}} m The message.
   * @returns {number} Its ID.
   */
  #enqueue(m) {
    if (this.state === 'closed') throw new MtError('session_lost', 'the session has ended');
    const id = this.#lastSent + 1;
    // Every check comes before the ID is taken, since a gap in the IDs
    // would end the session.
    const payload = encodeMessage({ ...m, id });
    if (payload.length > this.#serverMaxFrame) {
      throw new MtError(
        'frame_too_large',
        `the message is ${payload.length} bytes, over the ${this.#serverMaxFrame} the server accepts`,
        { size: payload.length, limit: this.#serverMaxFrame },
      );
    }
    if (this.#unackedBytes + payload.length > MAX_UNACKED_BYTES) {
      throw new MtError('backpressure', `over ${MAX_UNACKED_BYTES} bytes would be waiting for the server`);
    }
    this.#lastSent = id;
    this.#unacked.push({ id, payload });
    this.#unackedBytes += payload.length;
    if (this.#ready) this.#transmitNumbered(payload);
    return id;
  }

  /**
   * Sends a session message now, and asks the server to acknowledge what it
   * has received once enough was sent, so that steady sending or a large
   * replay does not run into the limit on unacknowledged bytes.
   * @param {Uint8Array} payload The message.
   */
  #transmitNumbered(payload) {
    this.#transmit(payload);
    this.#sentSincePing += payload.length;
    if (this.#sentSincePing >= PING_AFTER_BYTES) this.#ping();
  }

  // Heartbeats.

  /**
   * @param {number} kind Ping or pong.
   * @returns {Uint8Array} The message, which acknowledges all that arrived.
   */
  #heartbeat(kind) {
    this.#messagesSincePing = 0;
    this.#bytesSincePing = 0;
    return encodeMessage({ kind, body: { last_received: uint(this.#lastReceived) } });
  }

  /** Starts the heartbeat of a new connection. */
  #startHeartbeat() {
    const now = this.#clock.now();
    this.#lastPing = now;
    this.#lastHeard = now;
    this.#unansweredPing = null;
    this.#messagesSincePing = 0;
    this.#bytesSincePing = 0;
    this.#sentSincePing = 0;
    this.#scheduleHeartbeat();
  }

  /** Sends a ping. */
  #ping() {
    this.#transmit(this.#heartbeat(Kind.PING));
    this.#lastPing = this.#clock.now();
    this.#unansweredPing ??= this.#lastPing;
    this.#sentSincePing = 0;
  }

  /** @returns {number} When the server counts as silent. */
  #silentAt() {
    const silent = this.#lastHeard + SILENT_INTERVALS * this.#heartbeatMs;
    // When a slowed timer sent the ping late, the server still gets an
    // interval to answer it.
    return this.#unansweredPing === null ? silent : Math.max(silent, this.#unansweredPing + this.#heartbeatMs);
  }

  /** Sends a ping when one is due. */
  #checkHeartbeat() {
    const due =
      this.#clock.now() - this.#lastPing >= PING_INTERVALS * this.#heartbeatMs ||
      this.#messagesSincePing >= PING_AFTER_MESSAGES ||
      this.#bytesSincePing >= PING_AFTER_BYTES;
    if (due) this.#ping();
  }

  /** Runs the heartbeat at the next moment something is due. */
  #scheduleHeartbeat() {
    const now = this.#clock.now();
    const at = Math.min(this.#lastPing + PING_INTERVALS * this.#heartbeatMs, this.#silentAt());
    this.#heartbeatTimer = this.#after(Math.max(Math.ceil(at - now), 0), () => {
      if (this.#unansweredPing !== null && this.#clock.now() >= this.#silentAt()) {
        this.#drop(new MtError('timeout', 'the server went silent'));
        return;
      }
      this.#checkHeartbeat();
      this.#scheduleHeartbeat();
    });
  }
}
