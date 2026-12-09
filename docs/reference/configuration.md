---
title: Configuration
description: Every layer option in CHANNEL_LAYERS and every broker flag.
sidebar:
  order: 1
---

## Layer options

Set these in `CONFIG` of the `channels_tutti.TuttiLayer` backend:

```python
CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels_tutti.TuttiLayer",
        "CONFIG": {"hosts": ["unix:///run/tutti.sock"], "prefix": "myproject"},
    }
}
```

`hosts`
: Broker addresses: `unix:///path`, `tcp://host:port`. Default: `["unix:///run/tutti.sock"]`.
  Only the first is used.

`prefix`
: Added to channel and group names, as in channels_redis. Default: `"asgi"`. Use separate brokers,
  not prefixes, to isolate projects.

`expiry`
: Seconds a message waits before it's dropped. Default: `60`.

`capacity`
: Messages a specific channel of this process holds before dropping the oldest. Default: `100`.
  Set the broker's `--default-capacity` for normal channels.

`tls`
: mTLS settings: `ca`, `cert`, `key` and optionally `server_name`. See
  [Security](../guides/security.md).

`connect_timeout`
: Seconds to wait for the broker when connecting. Default: `5.0`.

`group_expiry`, `channel_capacity`
: Accepted for compatibility with channels_redis. The layer logs a warning when they differ from
  the defaults.

:::tip
The broker enforces `group_expiry` and `channel_capacity`: set `--group-expiry` and `--capacity`
on the broker instead.
:::

## Message limits

- Messages nest at most 256 levels deep (msgpack allows 1024). Deeper messages raise
  `ValueError`.
- Channel and group names are at most 255 characters, prefix included.
- An encoded message must fit in the broker's `--max-frame-length`.

## Broker flags

Every flag also reads an environment variable, shown in brackets.

`--listen` [`TUTTI_LISTEN`]
: Address to listen on, `tcp://127.0.0.1:7100` or `unix:///run/tutti.sock`. Repeatable.
  Default: `unix:///run/tutti.sock`.

`--unix-mode` [`TUTTI_UNIX_MODE`]
: File mode for Unix sockets, in octal. Default: `0600`.

`--default-capacity` [`TUTTI_DEFAULT_CAPACITY`]
: Capacity of normal channels. Default: `100`.

`--capacity PATTERN=N` [`TUTTI_CAPACITY`]
: Capacity of normal channels matching a glob (`*`, `?`, `[seq]`). Repeatable; the first match
  wins. Patterns match names with the layer's prefix: `asgi.http.request=200`.

`--group-expiry` [`TUTTI_GROUP_EXPIRY`]
: Group membership expiry, in seconds. Default: `86400`.

`--grace-ms` [`TUTTI_GRACE_MS`]
: How long messages for a disconnected process are kept for it to reconnect. `0` turns this
  off. Default: `5000`.

`--grace-max-bytes` [`TUTTI_GRACE_MAX_BYTES`]
: Most payload bytes kept per disconnected process; the oldest go first. Default: 16 MiB.

`--max-frame-length` [`TUTTI_MAX_FRAME_LENGTH`]
: Largest accepted frame, in bytes. Default: 1 MiB.

`--max-queued-bytes` [`TUTTI_MAX_QUEUED_BYTES`]
: Bytes buffered across all channels and grace buffers; a send beyond it fails. Each message
  counts its payload, its channel name and 64 bytes. Default: 512 MiB.

`--max-connections` [`TUTTI_MAX_CONNECTIONS`]
: Most open connections; more are closed as soon as they're accepted. Default: `10000`.

`--max-recv-waiters` [`TUTTI_MAX_RECV_WAITERS`]
: Most receives one connection may have waiting; beyond it, receive fails with
  `limit_exceeded`. Default: `10000`.

`--max-ttl` [`TUTTI_MAX_TTL`]
: Longest message expiry, in seconds; a longer `expiry` from the layer is cut to it.
  Default: `86400`.

`--max-members-per-group` [`TUTTI_MAX_MEMBERS_PER_GROUP`]
: Most members per group. Default: `100000`.

`--max-groups-per-conn` [`TUTTI_MAX_GROUPS_PER_CONN`]
: Most group memberships one process may add. Default: `100000`.

`--outbound-capacity` [`TUTTI_OUTBOUND_CAPACITY`]
: Frames queued per connection; messages to a full one are dropped. Default: `10000`.

`--heartbeat-ms` [`TUTTI_HEARTBEAT_MS`]
: Heartbeat interval; silent connections close after 3. Default: `5000`.

`--tls-cert`, `--tls-key` [`TUTTI_TLS_CERT`, `TUTTI_TLS_KEY`]
: Certificate chain and private key (PEM) for TCP listeners.

`--tls-client-ca` [`TUTTI_TLS_CLIENT_CA`]
: CA bundle that client certificates must chain to. Turns on mTLS.

`--metrics-listen` [`TUTTI_METRICS_LISTEN`]
: Serve Prometheus metrics on this address, e.g. `127.0.0.1:9100`.

`--log-format` [`TUTTI_LOG_FORMAT`]
: `text` or `json`. Default: `text`.

`--disable-flush` [`TUTTI_DISABLE_FLUSH`]
: Reject `flush()` calls. Set it in production.

`--persist DIR` [`TUTTI_PERSIST`]
: Keep queued messages and group memberships in this directory, so they survive a restart.
  Off by default. See [Deploy](../guides/deploy.md#persistence).

`--persist-fsync` [`TUTTI_PERSIST_FSYNC`]
: When the log is fsynced: `everysec`, or `no` to leave it to the OS. Default: `everysec`.

`--persist-max-pending` [`TUTTI_PERSIST_MAX_PENDING`]
: Log bytes that may wait for the disk; beyond it, a send that would queue fails with
  `limit_exceeded`. Default: 64 MiB.
