---
title: Getting started
description: Install the layer and the broker, and point CHANNEL_LAYERS at it.
---

## Install

The layer and the broker, from PyPI. The broker wheel puts `tutti-broker` on `PATH`:

::install[channels-tutti[broker]]

Then start the broker:

```sh
tutti-broker --listen unix:///run/tutti.sock
```

Or install only `channels-tutti` in the app, and run the broker another way:

::::tabs{sync="broker"}
:::tab[Docker]
```sh
docker run -p 7100:7100 ghcr.io/terminalkitten/tutti-broker   # listens on tcp://0.0.0.0:7100
```
:::
:::tab[Cargo]
```sh
cargo install tutti-broker
tutti-broker --listen unix:///run/tutti.sock
```
:::
:::tab[Binary]
Static binaries for Linux (musl) and macOS are attached to each
[GitHub release](https://github.com/terminalkitten/channels-tutti/releases).
:::
::::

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
(`tutti-broker --help`). See [Configuration](../reference/configuration.md).

:::caution
Plain TCP has no encryption or authentication. Between hosts, use mTLS: see
[Security](../guides/security.md).
:::

## Try it

From a checkout, with Rust, [uv](https://docs.astral.sh/uv/) and [just](https://just.systems/):

:::steps
1. Start the broker and two app processes: `just testproject`. Add `daphne` or `granian` to
   use that server instead of uvicorn.
2. Open the chat room at <http://127.0.0.1:8000/chat/lobby/>.
3. Open <http://127.0.0.1:8000/demo/?peer=8001> for a live chat at scale, with tutti's numbers.
:::

::image[The live chat demo: 10 member sockets over two server processes, 100 bot messages/s, 2.5 ms p50 latency]{src="../img/demo.png"}

A burst of 1,000 messages reaches every member at over 11,000 deliveries/s, with none lost:

::image[The demo after a 1,000-message burst]{src="../img/demo-burst.png"}
