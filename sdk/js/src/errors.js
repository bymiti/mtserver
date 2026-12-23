/**
 * A failure reported by the server, or by the client itself.
 *
 * Codes from the server are listed in the protocol documentation, and a
 * server may add codes, so treat an unknown one as a plain failure. The
 * client adds these of its own:
 *
 * - `connection_failed`: the first connection could not be made.
 * - `session_lost`: the session has ended, and its rooms with it.
 * - `timeout`: no answer came in time; the server may still act on the request.
 * - `backpressure`: too much is waiting for the server to acknowledge it.
 * - `unsupported_frame`: the server sent a compressed frame.
 *
 * It also uses `frame_too_large` for a message over the server's limit and
 * `bad_frame` for input from the server that it cannot decode.
 */
export class MtError extends Error {
  /**
   * @param {string} code Machine-readable code.
   * @param {string} [message] Human-readable explanation.
   * @param {*} [details] Extra data, depending on the code.
   */
  constructor(code, message, details) {
    super(message || code);
    this.name = 'MtError';
    /** @type {string} */
    this.code = code;
    /** @type {*} */
    this.details = details;
  }
}
