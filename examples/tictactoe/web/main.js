// The tic-tac-toe example in a browser, played through the JavaScript client.
// examples/tictactoe/tictactoe.go describes the game's messages.

import { connect } from '/sdk/index.js';

/** The ID the server runs the game under, the first field in MTSERVER_GAMES. */
const GAME = 1;

/** The server's address, which `?server=ws://host:port` changes. */
const SERVER = new URLSearchParams(location.search).get('server') || 'ws://localhost:7301';

const LINES = [
  [0, 1, 2], [3, 4, 5], [6, 7, 8],
  [0, 3, 6], [1, 4, 7], [2, 5, 8],
  [0, 4, 8], [2, 4, 6],
];

const $ = (id) => document.getElementById(id);

/** The session with the server, kept from one match to the next. */
let client = null;

/** The latest connection, which the "Drop connection" button closes. */
let socket = null;

/** Whether the page is connecting or looking for a room. */
let joining = false;

/**
 * The match on the board, or null before the first.
 * @type {{room: object, mark: string, cells: string[], turn: string|null,
 *   sending: boolean, result: string|null}|null}
 */
let match = null;

/** A WebSocket the page can reach, as the client keeps its own to itself. */
class TrackedWebSocket extends WebSocket {
  constructor(...args) {
    super(...args);
    socket = this;
  }
}

// The match.

async function play() {
  if (joining || (match && !match.result)) return;
  joining = true;
  match = null;
  showProblem('');
  render();
  try {
    if (!client || client.state === 'closed') await openSession();
    // Joins a room where someone waits, or else opens one for two.
    const { room, joined } = await client.quickJoin(GAME, { create: { capacity: 2 } });
    match = { room, mark: joined.mark, cells: Array(9).fill(''), turn: null, sending: false, result: null };
    follow(match);
  } catch (err) {
    showProblem(explain(err));
  }
  joining = false;
  render();
}

/** Keeps a match up to date with what its room says. */
function follow(m) {
  m.room.on('message', ({ name, body }) => {
    if (name === 'start') {
      m.turn = body.turn;
    } else if (name === 'moved') {
      m.cells[body.cell] = body.mark;
      m.turn = body.turn;
    } else if (name === 'over') {
      m.result = describeResult(body);
    }
    render();
  });
  m.room.on('closed', ({ reason }) => {
    // After a match the room closes as well, which is no news.
    m.result ??= reason === 'game_lost' ? 'The game stopped on the server.' : `The match ended early (${reason}).`;
    render();
  });
}

function describeResult({ winner, how }) {
  const won = winner === client.session;
  switch (how) {
    case 'draw':
      return 'A draw.';
    case 'forfeit':
      return won ? 'You win: the other player left.' : 'You lose: you left the match.';
    case 'timeout':
      return won ? 'You win: the other player ran out of time.' : 'You lose: you ran out of time.';
    default:
      return won ? 'You win!' : 'You lose.';
  }
}

function canPlay(cell) {
  return Boolean(match) && !match.result && !match.sending && match.turn === client.session && match.cells[cell] === '';
}

async function move(cell) {
  if (!canPlay(cell)) return;
  const m = match;
  m.sending = true;
  showProblem('');
  render();
  try {
    // While the connection is lost, the client keeps the move and sends it
    // after the resume.
    await m.room.request('move', { cell });
  } catch (err) {
    if (!m.result) showProblem(explain(err));
  }
  m.sending = false;
  render();
}

// The connection.

async function openSession() {
  $('connection').textContent = 'Connecting';
  try {
    client = await connect(SERVER, { client: 'mtserver tic-tac-toe demo', WebSocket: TrackedWebSocket });
  } catch (err) {
    client = null;
    $('connection').textContent = 'Not connected';
    throw err;
  }
  log(`Connected to ${SERVER}.`);
  client.on('state', (state) => {
    if (state === 'resuming') log('Connection lost. Connecting again.');
    if (state === 'open') log('Resumed the session on a new connection.');
    render();
  });
  client.on('close', ({ reason, error }) => {
    log(`The session ended (${reason}).`);
    if (error) showProblem(`${error.message}. Press Play to start again.`);
    render();
  });
}

function drop() {
  if (client?.state !== 'open') return;
  const dropped = socket;
  dropped.close();
  // A WebSocket that closes waits for the server's answer first. A lost
  // network does not, so the client hears of the loss at once.
  dropped.onclose({ code: 1006 });
}

function explain(err) {
  if (err.code === 'connection_failed' || (err.code === 'timeout' && !client)) {
    return `Could not connect to ${SERVER}. Check that the server runs there, and that it accepts this page: `
      + `it must be started with MTSERVER_WS_ORIGINS=${location.host}`;
  }
  return `That did not work: ${err.message}`;
}

// The page.

const cells = Array.from({ length: 9 }, (_, i) => {
  const button = document.createElement('button');
  button.type = 'button';
  button.addEventListener('click', () => move(i));
  $('board').append(button);
  return button;
});

/**
 * Turns a button on or off. A button with the `disabled` attribute would lose
 * the keyboard focus, so it stays in place and its handler does nothing.
 */
function setEnabled(button, enabled) {
  button.setAttribute('aria-disabled', String(!enabled));
}

function render() {
  const won = match ? LINES.find(([a, b, c]) => match.cells[a] && match.cells[a] === match.cells[b] && match.cells[a] === match.cells[c]) : null;
  cells.forEach((button, i) => {
    const mark = match?.cells[i] ?? '';
    button.textContent = mark;
    button.dataset.mark = mark;
    button.className = won?.includes(i) ? 'won' : canPlay(i) ? 'playable' : '';
    button.setAttribute('aria-label', `Row ${Math.floor(i / 3) + 1}, column ${(i % 3) + 1}: ${mark || 'empty'}`);
    setEnabled(button, canPlay(i));
  });

  setText('status', statusText());
  setText('play', match?.result ? 'Play again' : 'Play');
  setEnabled($('play'), !joining && (!match || Boolean(match.result)));

  if (client) {
    setText('connection', { open: 'Connected', resuming: 'Lost, resuming the session', closed: 'Closed' }[client.state]);
  }
  setEnabled($('drop'), client?.state === 'open');
}

function statusText() {
  if (joining) return 'Looking for a room.';
  if (!match) return 'Press Play to find an opponent.';
  if (match.result) return match.result;
  if (match.turn === null) return `You play ${match.mark}. Waiting for another player.`;
  if (match.sending) return `You play ${match.mark}. Sending your move.`;
  return `You play ${match.mark}. ${match.turn === client.session ? 'Your turn.' : "The other player's turn."}`;
}

/** Sets a text only when it changes, so a screen reader reads it once. */
function setText(id, text) {
  if ($(id).textContent !== text) $(id).textContent = text;
}

function showProblem(text) {
  $('problem').hidden = text === '';
  setText('problem', text);
}

function log(text) {
  const item = document.createElement('li');
  item.textContent = `${new Date().toLocaleTimeString()} ${text}`;
  $('log').append(item);
  $('log').scrollTop = $('log').scrollHeight;
}

$('play').addEventListener('click', play);
$('drop').addEventListener('click', drop);
// Ends the session with the page, so that the other player need not wait for
// it to come back.
addEventListener('pagehide', () => client?.close());
render();
