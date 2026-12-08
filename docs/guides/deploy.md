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
Description=Tutti channel layer broker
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
    image: ghcr.io/terminalkitten/tutti-broker:0.1
    command: ["--listen", "unix:///run/tutti/tutti.sock", "--unix-mode", "0666"]
    volumes: [tutti:/run/tutti]
  web:
    build: .
    volumes: [tutti:/run/tutti]
volumes:
  tutti:
```

## Observability

`--metrics-listen 127.0.0.1:9100` serves Prometheus metrics, and `--log-format json` gives
structured logs. Every flag is in [Configuration](../reference/configuration.md#broker-flags).
