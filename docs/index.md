---
title: Tutti
description: A fast Rust-powered channel layer for Django Channels.
---

Tutti is a Rust broker plus a Python client, talking over a small length-prefixed msgpack
protocol on TCP or Unix sockets. It's a drop-in replacement for `channels_redis`: Django code
doesn't change, only `CHANNEL_LAYERS` does.

:::note
Early development. The first release, 0.1.0-rc.2, is coming up.
:::

::linkbutton[Get started]{href="getting-started/index.md"}
::linkbutton[Migrate from channels_redis]{href="guides/migrating.md" variant="secondary"}

## Why Tutti

::::cards
:::card[Low latency]{href="reference/benchmarks.md"}
A send→receive round trip takes about 75 µs, against about 1.6 ms for channels_redis and
270 µs for its pub/sub layer.
:::
:::card[Fast fan-out]
One `group_send` becomes one frame per process, not one per member.
:::
:::card[No duplicates]
Competing consumers on a normal channel each get a message once.
:::
:::card[One small binary]
No Redis to run: the broker is a single static binary or container.
:::
::::

## Next

::::cards
:::card[Getting started]{href="getting-started/index.md"}
Install, configure and try the chat demo.
:::
:::card[Deploy]{href="guides/deploy.md"}
systemd, Docker and mTLS.
:::
:::card[Migrate from channels_redis]{href="guides/migrating.md"}
What to change, and how Tutti differs.
:::
::::
