---
title: Tutti
description: A fast Rust-powered channel layer for Django Channels.
---

Tutti is a Rust broker plus a Rust/PyO3 client, talking over a small length-prefixed msgpack
protocol on TCP or Unix sockets. It's a drop-in replacement for `channels_redis`: Django code
doesn't change, only `CHANNEL_LAYERS` does.

:::note
Early development. The first release candidates are on PyPI and crates.io.
:::

## Why Tutti

- **Low latency.** A send→receive round trip takes about 75 µs, against about 1.6 ms for
  channels_redis and 270 µs for its pub/sub layer. See [Benchmarks](reference/benchmarks.md).
- **Fast fan-out.** One `group_send` becomes one frame per process, not one per member.
- **No duplicates.** Competing consumers on a normal channel each get a message once.
- **One small binary.** No Redis to run: the broker is a single static binary or container.

## Next

- [Getting started](getting-started/index.md): install, configure and try the chat demo.
- [Deploy](guides/deploy.md): systemd, Docker and mTLS.
- [Migrate from channels_redis](guides/migrating.md), and how Tutti differs.
