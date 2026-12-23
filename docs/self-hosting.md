# Self-hosting

How to run mtserver for real players with Docker Compose: the server, its
databases, your games, TLS, the admin API and updates. To try it on your own
machine, start with the [quick start](../README.md#quick-start) instead.

The image is `ghcr.io/bymiti/mtserver`. While mtserver is in prerelease,
name the full version: `latest` is still 0.1.0, which these pages do not
describe.

## Start a server

Make a directory with the two files below. `Dockerfile` adds a game to the
image, here the tic-tac-toe example:

```dockerfile
FROM golang:1 AS games
RUN CGO_ENABLED=0 go install github.com/bymiti/mtserver/examples/tictactoe/cmd/tictactoe@v0.2.0-alpha.1

FROM ghcr.io/bymiti/mtserver:0.2.0-alpha.1
COPY --from=games /go/bin/tictactoe /games/tictactoe
```

`compose.yml` runs the image with Postgres and Redis:

```yaml
services:
  mtserver:
    build: .
    command: supervise
    restart: unless-stopped
    stop_grace_period: 40s
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    ports:
      - "7300:7300"
      - "7301:7301"
      - "7302:7302/udp"
    environment:
      MTSERVER_POSTGRES_URL: "postgres://mtserver:${POSTGRES_PASSWORD:?}@postgres:5432/mtserver?sslmode=disable"
      MTSERVER_REDIS_URL: "redis://redis:6379/0"
      MTSERVER_STORE_SOCKET: /run/mtserver/store.sock
      MTSERVER_HANDOVER_SOCKET: /run/mtserver/handover.sock
      MTSERVER_GAMES: "1:tictactoe:spawn:/games/tictactoe"
    volumes:
      - sockets:/run/mtserver

  postgres:
    image: postgres:18
    restart: unless-stopped
    environment:
      POSTGRES_USER: mtserver
      POSTGRES_PASSWORD: "${POSTGRES_PASSWORD:?}"
      POSTGRES_DB: mtserver
    volumes:
      - postgres-data:/var/lib/postgresql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U mtserver -d mtserver"]
      interval: 5s
      timeout: 5s
      retries: 10

  redis:
    image: redis:8
    restart: unless-stopped
    command: ["redis-server", "--appendonly", "yes", "--maxmemory-policy", "noeviction"]
    volumes:
      - redis-data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 5s
      retries: 10

volumes:
  sockets:
  postgres-data:
  redis-data:
```

Compose reads `POSTGRES_PASSWORD` from the environment, or from a file named
`.env` in the same directory with the line `POSTGRES_PASSWORD=<password>`. The
password becomes part of a URL, so make one from letters and digits only:

```sh
openssl rand -hex 24
```

Then start everything and wait until it is healthy:

```sh
docker compose up -d --build --wait
docker compose logs mtserver
```

The log says `mtserver started`, with the version, and `game connected` for
each game. What the file sets up:

- **`supervise`** runs the server under its supervisor, which can replace it
  [in place](#update-in-place). The supervisor exits when the server crashes,
  and `restart` starts the container again.
- **`stop_grace_period`** gives games the time to save while their rooms close.
  A stop takes about 15 seconds when a game hangs, and Docker's default of 10
  seconds would cut that short.
- **`/run/mtserver`** holds the Unix sockets for the store, the handover and the
  games. The image's user, 65532, owns it, and a new named volume takes that
  over. A directory of the host mounted there has to belong to that user.
- **Ports.** 7300 is TCP, 7301 WebSocket and 7302 UDP. Publish UDP under the
  number the server listens on, because the server tells clients that number.
  For another one, change both sides: `MTSERVER_UDP_ADDR: ":9302"` with
  `"9302:9302/udp"`.
- **Databases of your own.** To use a Postgres and a Redis you already run,
  change the two URLs and remove the services, their volumes and `depends_on`.

[getting-started.md](getting-started.md#configuration) lists every setting,
and [its limits](getting-started.md#limits) say what to lower on a small
machine.

### Redis

Redis holds the resume tokens and the counter that numbers rooms. It needs:

- **persistence**, such as `--appendonly yes` with a volume. A Redis that
  comes back empty starts room numbers at 1 again. Creating a room then fails
  while a running room has the same number, and match results repeat numbers of
  earlier rooms;
- **`maxmemory-policy noeviction`**, so it never drops those keys to make
  space.

### Backups

What games save is in Postgres. Back it up regularly, and before every update:

```sh
docker compose exec -T postgres pg_dump -U mtserver -Fc mtserver > backup.dump
```

To restore it, stop the server first with `docker compose stop mtserver`:

```sh
docker compose exec -T postgres pg_restore -U mtserver -d mtserver --clean --if-exists < backup.dump
docker compose start mtserver
```

## Add your own game

The image has no shell and no C library. A game process must be one static
program, which for Go means `CGO_ENABLED=0`. A WASM module runs as it is. This
`Dockerfile`, in the module that [writing-a-game.md](writing-a-game.md) makes,
builds the game both ways:

```dockerfile
FROM golang:1 AS games
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /out/counter .
RUN GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o /out/counter.wasm .

FROM ghcr.io/bymiti/mtserver:0.2.0-alpha.1
COPY --from=games /out/ /games/
```

Name the game in `MTSERVER_GAMES`, as a process or as a WASM module:

```yaml
      MTSERVER_GAMES: "1:counter:spawn:/games/counter"
      # or
      MTSERVER_GAMES: "1:counter:wasm:/games/counter.wasm"
```

A game process is trusted code: it runs as the server's own user and can read
what the server can. Run games you did not write as WASM modules
([game-contract.md](game-contract.md#running-games)). A game that needs an
interpreter or system libraries needs another base image, with `/mtserver`
copied in from this one. The user, the directory `/run/mtserver` and the health
check are then yours to set up, as the [Dockerfile](../Dockerfile) does.

## TLS

**The server does not encrypt client traffic.** Ports 7300 and 7301 are plain
TCP and plain `ws://`. Whoever is on the path between a client and the server
can read resume tokens, with which they can take over a session, the keys of
UDP bindings, room passwords and the token sent with `admin.login`. For
anything but a private network, put a proxy that ends TLS in front of both
ports, and do not publish them any more.

- **UDP goes around the proxy**, straight to port 7302. Datagrams are
  authenticated with a key the client gets over its connection, so nobody
  without the key can forge one, but they are never encrypted.
- Clients send datagrams to the host they connected to. The proxy therefore
  has to run on the same host as the server, or the clients need the server's
  own host name for UDP in their configuration.
- Never send `admin.login` over a connection without TLS. The same token opens
  the admin API.

### WebSocket, with Caddy

Browser pages served over `https://` can only open `wss://`. Caddy gets a
certificate by itself for a host name that points to the machine. `Caddyfile`:

```
game.example.com {
	log
	reverse_proxy mtserver:7301
}
```

Remove `"7301:7301"` from the server's ports, and add a service and its volume
to `compose.yml`:

```yaml
  caddy:
    image: caddy:2
    restart: unless-stopped
    ports:
      - "80:80"
      - "443:443"
    volumes:
      - ./Caddyfile:/etc/caddy/Caddyfile:ro
      - caddy-data:/data

volumes:
  caddy-data:
```

Clients connect to `wss://game.example.com`. A page on that same host may
connect too, since Caddy passes the `Host` header on. When the page lives on
another host, the server answers 403 until its host is listed:

```yaml
      MTSERVER_WS_ORIGINS: "www.example.com"
```

### TCP, with nginx

Clients that are not browsers may use TCP. nginx can end TLS for it with a
certificate you provide. `nginx.conf`:

```nginx
events {}

stream {
	log_format connections '$time_iso8601 $remote_addr $status';
	access_log /dev/stdout connections;
	limit_conn_zone $binary_remote_addr zone=per_address:10m;
	resolver 127.0.0.11 valid=5s;

	server {
		listen 7300 ssl;
		ssl_certificate     /etc/nginx/tls/fullchain.pem;
		ssl_certificate_key /etc/nginx/tls/privkey.pem;
		limit_conn per_address 20;
		set $game_server mtserver:7300;
		proxy_pass $game_server;
	}
}
```

Remove `"7300:7300"` from the server's ports, and add:

```yaml
  nginx:
    image: nginx:1
    restart: unless-stopped
    ports:
      - "7300:7300"
    volumes:
      - ./nginx.conf:/etc/nginx/nginx.conf:ro
      - ./tls:/etc/nginx/tls:ro
```

`resolver` is Docker's own DNS server. With it and the variable, nginx looks up
the server's address again after its container was replaced. Without them it
keeps using the old address, and does not start while the server is down.

## Limits per address

The server limits its clients in total ([limits](getting-started.md#limits)),
but it does not look at their addresses. One machine can use up all
connections, sessions or rooms. Limit each address in the proxy or the
firewall:

- The nginx configuration above does it for TCP: `limit_conn per_address 20`
  refuses the 21st connection from one address at the same time.
- Caddy has no such limit built in, so for WebSocket use the firewall, or
  nginx in place of Caddy. Ports that Docker publishes go past the usual rules
  of a firewall on the same machine, `ufw` included; Docker's documentation
  says [where to put rules](https://docs.docker.com/engine/network/packet-filtering-firewalls/)
  that apply to them.
- Players behind one router, or on one mobile network, share an address, so do
  not set the limit too low.
- Check that the proxy's log, `docker compose logs nginx` or `caddy`, shows the
  clients' own addresses. Both write a line when a connection ends. If Docker
  replaces the addresses with one of its own, all players share one limit.

## The admin API

The [admin API](updates.md#admin-api) lists the games, and loads and unloads
their versions while the server runs. Turn it on with two more variables, the
token being a secret of at least 16 bytes, kept like the database password:

```yaml
      MTSERVER_ADMIN_ADDR: 127.0.0.1:7310
      MTSERVER_ADMIN_TOKEN: "${MTSERVER_ADMIN_TOKEN:?}"
```

It listens on the loopback address only, which inside a container means that
publishing the port does not reach it. That is on purpose: the API can start
any program in the container. Call it from a helper container that shares the
server's network, with the token in your shell's environment:

```sh
docker run --rm --network "container:$(docker compose ps -q mtserver)" \
  curlimages/curl -sS -H "Authorization: Bearer $MTSERVER_ADMIN_TOKEN" \
  http://127.0.0.1:7310/games
```

To load a new version of game 1 that is already in the container, such as from
a mounted directory, add its path:

```sh
docker run --rm --network "container:$(docker compose ps -q mtserver)" \
  curlimages/curl -sS -H "Authorization: Bearer $MTSERVER_ADMIN_TOKEN" \
  -d '{"wasm": "/games/counter.wasm"}' http://127.0.0.1:7310/games/1/versions
```

## Health

The image checks itself with `mtserver health`, which asks the WebSocket port
for `/healthz`. `docker compose ps` shows the result. It says that the server
takes clients, and nothing about the databases or the games. Whether each game
runs is in `GET /games` of the admin API, as `running`. A game process that
hangs still counts as running there
([known-issues.md](known-issues.md)).

## Updates

Read the [changelog](../CHANGELOG.md) and [back up Postgres](#backups) first.

### Replace the container

Change the version in the `Dockerfile` and start again:

```sh
docker compose up -d --build --wait
```

This is a full restart. Rooms close with reason `shutdown`, and clients whose
resume window has not passed resume their session, without their rooms.

If you have set up [updates in place](#update-in-place), put the new version in
`./core` as well before you start again. The server runs from there, not from
the image.

### Update in place

To keep rooms and sessions, the container has to stay, and the supervisor in it
starts the new server from a mounted directory. This works for rooms of game
processes, and between versions with the same handover format; the changelog
says when a release needs a full restart
([updates.md](updates.md#updating-the-core)). Prepare it before you need it:

```yaml
    environment:
      MTSERVER_CORE_COMMAND: /opt/mtserver/mtserver
    volumes:
      - ./core:/opt/mtserver:ro
```

Put the server's program in `./core`, before the first start and again for each
update, with the version to change to:

```sh
mkdir -p core
id=$(docker create ghcr.io/bymiti/mtserver:0.2.0-alpha.1)
docker cp "$id":/mtserver core/mtserver.new
docker rm "$id"
mv core/mtserver.new core/mtserver
```

The rename matters, because a running program cannot be written over. Then tell
the supervisor, which is process 1 in the container, to update:

```sh
docker run --rm --user 65532:65532 \
  --pid "container:$(docker compose ps -q mtserver)" busybox kill -HUP 1
docker compose logs --tail 20 mtserver
```

The log ends with `core updated`. When the new version fails instead, the
running one carries on.

Do not send the signal with `docker kill` or `docker compose kill`. Docker then
takes the container as stopped by hand, and its restart policy does not start
it again after a later crash.
