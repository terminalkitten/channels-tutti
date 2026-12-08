![tutti: a fast Rust-powered channel layer for Django Channels](https://raw.githubusercontent.com/terminalkitten/channels-tutti/main/.github/banner.png)

# tutti

**tutti: a fast Rust-powered channel layer for Django Channels.**

A Rust broker plus a Python client, talking over a small length-prefixed
msgpack protocol on TCP or Unix sockets. A drop-in replacement for
`channels_redis`: Django code doesn't change, only `CHANNEL_LAYERS` does.

> Status: early development. The first release, 0.1.0-rc.2, is coming up.

Documentation: <https://terminalkitten.github.io/channels-tutti/>

## Install

The layer and the broker, from PyPI (the broker wheel puts `tutti-broker` on `PATH`):

```sh
pip install "channels-tutti[broker]"
tutti-broker --listen unix:///run/tutti.sock
```

Or install only `channels-tutti` in the app, and run the broker another way:

```sh
docker run -p 7100:7100 ghcr.io/terminalkitten/tutti-broker   # listens on tcp://0.0.0.0:7100
cargo install tutti-broker
```

Static binaries for Linux (musl) and macOS are attached to each
[GitHub release](https://github.com/terminalkitten/channels-tutti/releases).

## Try it

```sh
just testproject            # broker + chat demo at http://127.0.0.1:8000/chat/lobby/
just testproject daphne     # the same on Daphne; also granian
# then open http://127.0.0.1:8000/demo/?peer=8001 for a live chat at scale, with tutti's numbers
```

![The live chat demo: 10 member sockets over two server processes, 100 bot messages/s, 2.5 ms p50 latency](https://raw.githubusercontent.com/terminalkitten/channels-tutti/main/docs/img/demo.png)

A burst of 1,000 messages reaches every member at over 11,000 deliveries/s, with none lost:

![The demo after a 1,000-message burst](https://raw.githubusercontent.com/terminalkitten/channels-tutti/main/docs/img/demo-burst.png)

## Configure

```python
CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels_tutti.TuttiLayer",
        "CONFIG": {"hosts": ["unix:///run/tutti.sock"]},
    }
}
```

`expiry` and `capacity` work as in channels_redis. `group_expiry`, `capacity` and
`channel_capacity` for normal channels and groups are set on the broker
(`tutti-broker --help`). For TCP between hosts, use mTLS: see
[docs/guides/security.md](docs/guides/security.md).

## Deploy

One broker serves every app process. On one host, use a Unix socket. Between hosts,
use TCP with mTLS: the Docker image's default `tcp://0.0.0.0:7100` has no
encryption or authentication, and the broker logs a warning about it. See
[docs/guides/security.md](docs/guides/security.md).

A systemd unit:

```ini
[Unit]
Description=tutti channel layer broker
After=network.target

[Service]
User=www-data
RuntimeDirectory=tutti
RuntimeDirectoryMode=0750
ExecStart=/usr/local/bin/tutti-broker --listen unix:///run/tutti/tutti.sock
Restart=always

[Install]
WantedBy=multi-user.target
```

A docker-compose service next to the app, sharing a socket through a volume:

```yaml
services:
  tutti:
    image: ghcr.io/terminalkitten/tutti-broker:0.1
    command: ["--listen", "unix:///run/tutti/tutti.sock", "--unix-mode", "0666"]
    volumes: [tutti:/run/tutti]
  web:
    build: .
    volumes: [tutti:/run/tutti]
volumes:
  tutti:
```

`--metrics-listen 127.0.0.1:9100` serves Prometheus metrics, and
`--log-format json` gives structured logs.

## Migrate from channels_redis

1. Install `channels-tutti` and run a broker.
2. Change `BACKEND` to `channels_tutti.TuttiLayer` and `hosts` to the broker's
   address. `prefix`, `expiry` and `capacity` keep working. Move `group_expiry`,
   per-channel `channel_capacity` and the default `capacity` for normal channels to
   broker flags (`--group-expiry`, `--capacity PATTERN=N`, `--default-capacity`).
3. Drop Redis-only options (`symmetric_encryption_keys`, `sentinel_kwargs`, …): use
   mTLS for encryption.
4. Deploy app and broker together: processes on Redis and on tutti don't see each
   other's messages.

## Differences from channels_redis

1. `ChannelFull` isn't raised for sends to another process's specific channel. The
   receiving process enforces `capacity` by dropping its oldest message.
2. Nothing is persisted. Clients reconnect and re-add their groups after a broker
   restart, but messages queued in the broker are lost.
3. `group_expiry`, `capacity` and `channel_capacity` are configured on the broker,
   not per client.
4. Messages are limited to what msgpack can encode, as with channels_redis' default
   serializer. There's no custom serializer hook.
5. Delivery is at most once, as with channels_redis. When a process's connection
   drops, the broker keeps its messages for a short grace period and replays them on
   reconnect. Messages already written to the dropped socket but never read are lost,
   not resent, so nothing arrives twice.
6. `send` and `receive` check names in Rust, not with Channels' regex, to keep it off
   the hot path. Bad characters raise the same `TypeError`, but the length limit is
   255 with the prefix, not 100. Call `layer.require_valid_channel_name(name)` for
   Channels' exact check.
7. `new_channel` raises `ValueError` for a prefix that isn't a valid channel name.
   channels_redis accepts it and fails later, when the channel is used.
8. Bad arguments raise `TypeError` or `ValueError` where channels_redis uses `assert`,
   so the checks still run under `python -O`: a non-dict message or a non-str prefix
   raises `TypeError`, and a reserved message key or another process's channel raises
   `ValueError`.

## Develop

Needs Rust, [uv](https://docs.astral.sh/uv/) and [just](https://just.systems/).

```sh
just dev                                   # uv sync + maturin develop
just check                                 # everything CI runs
just bench                                 # Rust micro-benchmarks
```

The wire protocol is in [docs/reference/protocol.md](docs/reference/protocol.md), and benchmarks are in
[docs/reference/benchmarks.md](docs/reference/benchmarks.md).
