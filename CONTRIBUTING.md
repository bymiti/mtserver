# Contributing

Bug reports, fixes and documentation are welcome. For a larger change, open an
issue first, so nobody works on something that does not fit. Report a
vulnerability privately, as [SECURITY.md](SECURITY.md) says.

## The clean-room rule

mtserver is inspired by SmartFoxServer, but shares nothing with it. **Do not
use anything from SmartFoxServer's code, SDKs, wire format or documentation**
in a contribution: no copied or translated code, no decompiled parts, no
message layouts, no text. Describe a feature by what a game needs, not by how
that product does it.

## Build and test

You need the Go version in [go.mod](go.mod) and Docker, and Node 22 or later for
the JavaScript client.

```sh
docker compose up -d --wait
export MTSERVER_TEST_POSTGRES_URL='postgres://mtserver:mtserver@127.0.0.1:55432/mtserver?sslmode=disable'
export MTSERVER_TEST_REDIS_URL='redis://127.0.0.1:56379/0'

go build ./...
go vet ./...
go test -race ./...
golangci-lint run ./...
```

Without the two variables, the tests that need a database are skipped.
[golangci-lint](https://golangci-lint.run) is a separate install. For the
JavaScript client:

```sh
cd sdk/js
npm ci
npm run lint
npm test
```

CI runs all of this, and also vets and lints the SDK and the examples as WASM
builds ([getting-started.md](docs/getting-started.md#run-the-tests)).

## Changes

- Add a test that fails without your change.
- Update the page in [docs](docs) that describes what you change. A breaking
  change also goes in [CHANGELOG.md](CHANGELOG.md), under Breaking.
- The message encoding has [shared test vectors](testdata/vectors/README.md);
  the Go and the JavaScript code must both pass them.
- Write commit messages as
  [Conventional Commits](https://www.conventionalcommits.org), such as
  `fix(gateway): close idle HTTP connections`, with `!` after the scope for a
  breaking change.

Contributions are under the [Apache License 2.0](LICENSE).
