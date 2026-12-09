---
title: Deploy
description: Run one broker per deployment, on a Unix socket or TCP with mTLS.
sidebar:
  order: 1
---

One broker serves every app process. On one host, use a Unix socket. Between hosts, use TCP
with mTLS.

:::caution
The Docker image's default `tcp://0.0.0.0:7100` has no encryption or authentication, and the
broker logs a warning about it. See [Security](security.md).
:::

## systemd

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

## docker-compose

A broker next to the app, sharing a socket through a volume:

```yaml
services:
  tutti:
    image: ghcr.io/terminalkitten/tutti-broker:0.1.0-rc.3
    command: ["--listen", "unix:///run/tutti/tutti.sock", "--unix-mode", "0666"]
    volumes: [tutti:/run/tutti]
  web:
    build: .
    volumes: [tutti:/run/tutti]
volumes:
  tutti:
```

## Persistence

`--persist` is unreleased: it comes with the next release.

By default the broker keeps everything in memory: a restart loses the messages queued on
normal channels, and the group memberships of normal channels. Processes re-add the groups
of their own channels themselves. With `--persist DIR`, the broker keeps both in `DIR`,
along with the grace buffers of processes that are reconnecting:

- A clean stop (SIGTERM) loses nothing.
- If the broker process crashes, it loses at most the last millisecond.
- The log is fsynced once a second, so a power loss loses at most about the last second.
  That's the same as Redis with `appendfsync everysec`, its default.
- A message received within a millisecond of being sent is never written, so a consumer
  that keeps up causes almost no disk writes.
- After a crash, a message received just before it may be delivered again.
- After a restart, each grace buffer gets a new `--grace-ms` window. Only the client
  certificate that held the process key can claim it, as before the restart.

At startup the broker replays `DIR` before it listens. If a file was cut short or corrupted,
it logs a warning, skips everything after the damage and starts. One broker at a time can
use a directory.

systemd keeps the directory with `StateDirectory`:

```ini
[Service]
StateDirectory=tutti
ExecStart=/usr/local/bin/tutti-broker --listen unix:///run/tutti/tutti.sock --persist /var/lib/tutti
```

In Docker, mount a volume on `/data`, which the image's `nonroot` user owns:

```yaml
services:
  tutti:
    image: ghcr.io/terminalkitten/tutti-broker:0.1.0-rc.3
    command: ["--listen", "unix:///run/tutti/tutti.sock", "--unix-mode", "0666", "--persist", "/data"]
    volumes: [tutti:/run/tutti, tutti-data:/data]
volumes:
  tutti-data:
```

## Observability

`--metrics-listen 127.0.0.1:9100` serves Prometheus metrics, and `--log-format json` gives
structured logs. Every flag is in [Configuration](../reference/configuration.md#broker-flags).
