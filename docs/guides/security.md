---
title: Security
description: What protects the broker, mTLS between hosts, and the resource limits.
sidebar:
  order: 2
---

## What protects the broker

The broker trusts every client that can complete a connection. Who can connect is
decided by the transport:

- **Unix socket** (the default, `unix:///run/tutti.sock`): file permissions. The socket
  is created with mode `0600` (`--unix-mode`), so only the broker's user can connect.
- **TCP with mTLS**: only clients presenting a certificate signed by the CA given in
  `--tls-client-ca`.

:::danger
There is no shared-secret authentication. Plain TCP has no protection at all: anyone who can
reach the port can read and send every message.
:::

## Deployment recipes

### One host

Run the broker and the app on the same host and connect over a Unix socket:

```sh
tutti-broker --listen unix:///run/tutti/tutti.sock
```

- Run the broker and the app as the same user (mode `0600`), or put them in a shared
  group and use `--unix-mode 0660`.
- Put the socket in a directory only those users can enter: there is a short window
  between creating the socket and setting its mode.

### Several hosts

Use TCP on a private interface, with mTLS certificates from your own CA:

```sh
tutti-broker --listen tcp://10.0.0.5:7100 \
  --tls-cert /etc/tutti/broker.pem --tls-key /etc/tutti/broker.key \
  --tls-client-ca /etc/tutti/ca.pem
```

```python
CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels_tutti.TuttiLayer",
        "CONFIG": {
            "hosts": ["tcp://10.0.0.5:7100"],
            "tls": {
                "ca": "/etc/tutti/ca.pem",  # trusts the broker's certificate
                "cert": "/etc/tutti/app.pem",  # this app's client certificate
                "key": "/etc/tutti/app.key",
                "server_name": "tutti.internal",  # if the certificate isn't for the address
            },
        },
    }
}
```

- The broker's certificate needs the `serverAuth` extended key usage and a subject
  alternative name matching `server_name`, or the host in `hosts`.
- Client certificates need `clientAuth`.
- Without `--tls-client-ca`, any client can connect, and TLS only encrypts the traffic.

With `--tls-client-ca`, a process key belongs to the client certificate that connected
with it: while that process is connected, and during its reconnect grace window
(`--grace-ms`), a HELLO with the same key from another certificate gets GOODBYE
`proc_key_in_use`. So one client can't take over another's buffered messages. A
certificate is identified by its issuer and subject names, so a certificate re-issued to
the same name (a new key, a later expiry) keeps its process keys. Give each app its own
subject name if they must not share keys. Unix socket clients have no identity: on a broker
listening on both, neither can take over a key the other holds.

:::caution
The broker logs a warning when it listens on a non-loopback TCP address without TLS. Never do
that outside a trusted network.
:::

## Resource limits

A connected client is trusted with these limits, all configurable (`tutti-broker --help`):

| Flag | Default | What happens at the limit |
|---|---|---|
| `--max-frame-length` | 1 MiB | The connection is closed (GOODBYE `too_large`) |
| `--default-capacity`, `--capacity` | 100 per channel | SEND fails with `ChannelFull` |
| `--max-queued-bytes` | 512 MiB in all | SEND fails with `limit_exceeded` |
| `--max-members-per-group` | 100,000 | GROUP_ADD fails with `limit_exceeded` |
| `--max-groups-per-conn` | 100,000 memberships | GROUP_ADD fails with `limit_exceeded` |
| `--outbound-capacity` | 10,000 frames per connection | DELIVERs to a slow consumer are dropped |
| `--grace-ms`, `--grace-max-bytes` | 5 s, 16 MiB per process | Oldest buffered messages are dropped |
| `--heartbeat-ms` | 5 s | Silent connections are closed after 3 intervals |
| HELLO and TLS handshake timeout | 5 s | The connection is closed |

## What isn't protected

- Messages are not encrypted inside the broker, and a client can read any normal
  channel and join any group. Isolate projects with separate brokers, not prefixes.
- Without `--persist`, nothing is written to disk. With it, message payloads are stored
  unencrypted in its directory, which the broker creates with mode `0700`. Put it on an
  encrypted disk if messages are sensitive.

:::note[Reporting a vulnerability]
Report vulnerabilities privately through GitHub's
[private vulnerability reporting](https://github.com/terminalkitten/channels-tutti/security/advisories/new),
not in a public issue.
:::
