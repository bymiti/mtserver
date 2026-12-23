import { MtError } from './errors.js';
import { malformed } from './value.js';

/** The size of a frame's header: a 4-byte length and a byte of flags. */
export const HEADER_SIZE = 5;

/** The frame limit both sides use until the handshake settles one. */
export const DEFAULT_MAX_FRAME = 1048576;

/** The smallest frame limit a side may announce. */
export const MIN_FRAME_LIMIT = 4096;

/** The largest frame limit a side may announce. */
export const MAX_FRAME_LIMIT = 16777216;

const FLAG_DEFLATE = 0x01;

/**
 * Puts a payload in an uncompressed frame.
 * @param {Uint8Array} payload The payload.
 * @returns {Uint8Array} The frame.
 */
export function encodeFrame(payload) {
  const frame = new Uint8Array(HEADER_SIZE + payload.length);
  new DataView(frame.buffer).setUint32(0, payload.length);
  frame.set(payload, HEADER_SIZE);
  return frame;
}

/**
 * Reads the frame that one WebSocket message holds. Servers of protocol
 * version 1 send no compressed frames, so this client does not inflate them.
 * @param {Uint8Array} frame The whole message.
 * @param {number} [max] The largest payload to accept, in bytes.
 * @returns {Uint8Array} The payload, sharing the frame's memory.
 * @throws {MtError} With code `bad_frame`, `frame_too_large` or
 *   `unsupported_frame`.
 */
export function decodeFrame(frame, max = DEFAULT_MAX_FRAME) {
  if (frame.length < HEADER_SIZE) throw malformed('the frame header is cut short');
  const length = new DataView(frame.buffer, frame.byteOffset, HEADER_SIZE).getUint32(0);
  const flags = frame[4];
  if ((flags & ~FLAG_DEFLATE) !== 0) throw malformed(`unknown frame flags ${flags}`);
  if (length > max) throw new MtError('frame_too_large', `the frame holds ${length} bytes, over the limit of ${max}`);
  if (length !== frame.length - HEADER_SIZE) throw malformed('the frame length does not match its payload');
  if (flags === FLAG_DEFLATE) throw new MtError('unsupported_frame', 'the frame is compressed');
  return frame.subarray(HEADER_SIZE);
}
