# Security

## Supported versions

Only the newest prerelease gets security fixes, as a new prerelease. Version
0.1.0 gets none.

## Report a vulnerability

Please report it privately through GitHub:
[report a vulnerability](https://github.com/bymiti/mtserver/security/advisories/new),
or the button of that name on the repository's **Security** tab. Do not open a
public issue or pull request for it.

Say which version you used, what an attacker can do, and how to reproduce it.

## What mtserver protects, and what it does not

- **Clients are not trusted.** A client must not be able to stop the server,
  reach a room or session that is not its own, or end another player's
  session. A way to do so is a vulnerability.
- **WASM games are sandboxed.** A module must not get out of its instance,
  reach another game's keys in the store, or stop the server. Player records
  and match records read by ID are shared by all games on purpose.
- **Game processes are trusted.** They run as the server's own user and can do
  what it can. Run a game you do not trust as a WASM module.
- **The admin token equals running code as the server's user**, because the
  admin API can start any program. The API listens on the loopback address
  only.
- **Postgres and Redis are trusted**, and must not be reachable by others.
- **Traffic is not encrypted** unless a proxy in front does it, and nothing is
  limited per address. Both are known limits, described in
  [self-hosting](docs/self-hosting.md#tls), not vulnerabilities.
