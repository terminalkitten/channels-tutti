---
title: Getting started
description: Install the layer and the broker, and point CHANNEL_LAYERS at it.
---

## Install

tutti has two parts: the layer, a Python package for your Django app, and the broker, one
binary that every app process connects to. The layer and the broker together, from PyPI:

::install[channels-tutti[broker]]

:::note
Only release candidates are out yet, so add `--pre` to pip, or pin the version:
`channels-tutti[broker]==0.1.0rc4`.
:::

## Get the broker

Or install only `channels-tutti` in the app, and get the broker another way:

::::tabs{sync="broker"}
:::tab[PyPI]
A wheel with the binary, next to the app. It puts `tutti-broker` on `PATH`:

```sh
pip install channels-tutti-broker
```
:::
:::tab[uv tool / pipx]
The same wheel in its own environment, apart from the app:

```sh
uv tool install channels-tutti-broker
# or
pipx install channels-tutti-broker
```
:::
:::tab[Cargo]
Builds from source; needs [Rust](https://rustup.rs/). A release candidate needs its version:

```sh
cargo install tutti-broker --version 0.1.0-rc.4
```
:::
:::tab[Docker]
A small distroless image for linux/amd64 and linux/arm64. It listens on `tcp://0.0.0.0:7100`:

```sh
docker run --rm -p 7100:7100 ghcr.io/terminalkitten/tutti-broker:0.1.0-rc.4
```

Final releases are also tagged `latest` and `MAJOR.MINOR`. For a Unix socket shared with the
app, see [Deploy](../guides/deploy.md#docker-compose).
:::
:::tab[Binary]
Static builds for Linux (musl) and macOS are attached to each
[GitHub release](https://github.com/terminalkitten/channels-tutti/releases), with SHA-256 sums:

```sh
version=0.1.0-rc.4
target=x86_64-unknown-linux-musl   # or aarch64-unknown-linux-musl, x86_64-apple-darwin, aarch64-apple-darwin
name=tutti-broker-$version-$target
curl -LO https://github.com/terminalkitten/channels-tutti/releases/download/v$version/$name.tar.gz
curl -LO https://github.com/terminalkitten/channels-tutti/releases/download/v$version/$name.tar.gz.sha256
shasum -a 256 -c $name.tar.gz.sha256
tar xzf $name.tar.gz
sudo install $name/tutti-broker /usr/local/bin/
```
:::
::::

Then start it, and see every option with `--help`:

```sh
tutti-broker --listen unix:///run/tutti.sock
tutti-broker --help
```

Wheels are built for Linux (manylinux and musllinux, x86_64 and arm64), macOS (x86_64 and arm64)
and Windows (x64). On Windows the broker listens on TCP only.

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

## Next

Three short tutorials build one Django project, step by step:

- [Live news on every page](../tutorials/live-updates.md): push news to every open page,
  across app processes.
- [Newsletters that survive a restart](../tutorials/jobs-that-survive-a-restart.md): a
  background worker, and `--persist`.
- [How fast is it?](../tutorials/how-fast-is-it.md): push news to 200 WebSockets and measure
  it.
