# Tutti

**Tutti: a fast Rust-powered channel layer for Django Channels.**

A Rust broker plus a Rust/PyO3 client, talking over a small length-prefixed
msgpack protocol on TCP or Unix sockets. A drop-in replacement for
`channels_redis`: Django code doesn't change, only `CHANNEL_LAYERS` does.

> Status: early development. Nothing is released yet.

## Install

```sh
pip install channels-tutti channels-tutti-broker
tutti-broker --listen unix:///run/tutti.sock
```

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
[docs/SECURITY.md](docs/SECURITY.md).

## Differences from channels_redis

1. `ChannelFull` isn't raised for sends to another process's specific channel. The
   receiving process enforces `capacity` by dropping its oldest message.
2. Nothing is persisted. Clients reconnect and re-add their groups after a broker
   restart, but messages queued in the broker are lost.
3. `group_expiry`, `capacity` and `channel_capacity` are configured on the broker,
   not per client.
4. Messages are limited to what msgpack can encode, as with channels_redis' default
   serializer. There's no custom serializer hook.

## Develop

Needs Rust, [uv](https://docs.astral.sh/uv/) and [just](https://just.systems/).

```sh
just dev                                   # uv sync + maturin develop
just check                                 # everything CI runs
TUTTI_TEST_LAYER=inmemory just testproject # chat demo at http://127.0.0.1:8000/chat/lobby/
```

The wire protocol is in [docs/PROTOCOL.md](docs/PROTOCOL.md), and design
decisions are in [docs/DECISIONS.md](docs/DECISIONS.md).
