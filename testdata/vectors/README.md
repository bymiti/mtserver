# Encoding vectors

Examples of the encoding in [docs/protocol.md](../../docs/protocol.md) that
the Go and JavaScript tests both read, so the implementations agree. A
client in another language can use them too. The files hold
[values](values.json), [messages](messages.json) and [frames](frames.json).

Each file is a JSON array of cases:

- `{name, hex, value}`: `hex` decodes to `value`, and `value` encodes to
  `hex`.
- `{name, hex, invalid: true}`: a decoder refuses `hex`.

A value is written so that its type shows:

| In JSON | Value |
|---|---|
| `null`, `true`, `false`, a string, an array | the same |
| `{"int": "-1"}`, `{"uint": "1"}` | an integer, in decimal |
| `{"f32": "3fc00000"}`, `{"f64": "3ff8000000000000"}` | a float, as the hex of its bits |
| `{"bytes": "cafe"}` | bytes, in hex |
| `{"map": {"a": true}}` | a map, in any key order |

A message is `{kind, id, reply_to, target, name, body}`, with the kind's
name, IDs in decimal, a target of `null`, `{"room": "42"}` or
`{"game": "1"}`, and a value as its body.

A frame is `{payload}`, in hex. With `deflate` true its payload is
compressed: a decoder without DEFLATE refuses it, and since the same payload
can compress to different bytes, encoders do not have to match it.
