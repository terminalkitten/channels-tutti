---
title: Migrate from channels_redis
description: What to change, and where tutti behaves differently.
sidebar:
  order: 3
---

:::steps
1. Install `channels-tutti` and run a broker.
2. Change `BACKEND` to `channels_tutti.TuttiLayer` and `hosts` to the broker's
   address. `prefix`, `expiry` and `capacity` keep working. Move `group_expiry`,
   per-channel `channel_capacity` and the default `capacity` for normal channels to
   broker flags (`--group-expiry`, `--capacity PATTERN=N`, `--default-capacity`).
3. Drop Redis-only options (`symmetric_encryption_keys`, `sentinel_kwargs`, …): use
   mTLS for encryption.
4. Deploy app and broker together.
:::

:::caution
Processes on Redis and on tutti don't see each other's messages. Switch every process at once.
:::

## Differences

1. `ChannelFull` isn't raised for sends to another process's specific channel. The
   receiving process enforces `capacity` by dropping its oldest message.
2. Nothing is persisted unless the broker runs with `--persist`, which comes with the
   next release. Without it, clients reconnect and re-add their groups after a broker
   restart, but messages queued in the broker are lost.
3. `group_expiry`, `capacity` and `channel_capacity` are configured on the broker,
   not per client.
4. Messages are limited to what msgpack can encode, as with channels_redis' default
   serializer. There's no custom serializer hook. Messages nest at most 256 levels
   deep (msgpack allows 1024); deeper raises `ValueError`.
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
