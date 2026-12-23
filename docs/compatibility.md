# Compatibility

What you can rely on from one version of mtserver to the next.

**Before 1.0, any interface may change between two prereleases**, and between
0.x versions. Every break is listed under Breaking in the
[changelog](../CHANGELOG.md). So name an exact version of everything, read the
changelog before you move to another one, and use the same version of the
server, the SDKs and the clients.

| Interface | What it promises |
|---|---|
| [Client protocol](protocol.md) | Has a version, agreed on in the handshake. The version number goes up only once a released one is stable; until then a prerelease may change version 1 itself |
| [Game contract](game-contract.md) | The same, agreed on in `game.describe` |
| [WASM modules](game-contract.md#wasm-modules) | The names a module imports and exports are part of the game contract. A module built with one prerelease may have to be built again for the next |
| `sdk/go` | Exported names may change before 1.0. The import path stays |
| `sdk/js` | What `src/index.js` exports may change before 1.0. The other files are internal |
| `pkg/wire` | The encoding of values is as stable as the protocol. The Go types for frames may change before 1.0 |
| Settings (`MTSERVER_` variables) | A renamed or removed one, or a lower default, is listed as a break |
| Postgres data | A new version migrates the data of the one before it by itself. There is no way back other than a backup |
| [Live core updates](updates.md#which-builds-can-take-over) | Only between builds with the same handover format. The changelog says when a release needs a full restart |
| Admin API, log messages, `internal/` | Nothing. They may change in any version, without a note |

## Write clients and games that keep working

These changes are not breaks, and can come in any version:

- a new key in a message's map: ignore keys you do not know;
- a new error code: treat one you do not know as a failed request;
- a new reason in a bye or in `room.closed`: show or log it, and go by the
  other fields, such as `resume`;
- a new message whose name starts with `room.`, `user.`, `admin.` or `udp.`:
  ignore it;
- a new request, or a new optional key in a request.
