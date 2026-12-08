---
title: Getting started
description: Install the layer and the broker, and point CHANNEL_LAYERS at it.
---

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
(`tutti-broker --help`). For TCP between hosts, use mTLS: see [Security](../guides/security.md).

## Try it

From a checkout, with Rust, [uv](https://docs.astral.sh/uv/) and [just](https://just.systems/):

```sh
just testproject            # broker + chat demo at http://127.0.0.1:8000/chat/lobby/
just testproject daphne     # the same on Daphne; also granian
# then open http://127.0.0.1:8000/demo/?peer=8001 for a live chat at scale, with Tutti's numbers
```

::image[The live chat demo: 10 member sockets over two server processes, 100 bot messages/s, 2.5 ms p50 latency]{src="../img/demo.png"}

A burst of 1,000 messages reaches every member at over 11,000 deliveries/s, with none lost:

::image[The demo after a 1,000-message burst]{src="../img/demo-burst.png"}
