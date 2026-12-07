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
        "CONFIG": {"hosts": ["unix:///run/tutti.sock"], "secret_file": "/run/secrets/tutti"},
    }
}
```

## Develop

Needs Rust, [uv](https://docs.astral.sh/uv/) and [just](https://just.systems/).

```sh
just dev                                   # uv sync + maturin develop
just check                                 # everything CI runs
TUTTI_TEST_LAYER=inmemory just testproject # chat demo at http://127.0.0.1:8000/chat/lobby/
```

The wire protocol is in [docs/PROTOCOL.md](docs/PROTOCOL.md), and design
decisions are in [docs/DECISIONS.md](docs/DECISIONS.md).
