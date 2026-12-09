---
title: Wire protocol
description: The frames between a tutti client and the broker, for writing your own client.
sidebar:
  order: 2
---

tutti clients and the broker talk over TCP, TLS or a Unix socket. This page describes every
message they exchange.

:::note
You only need this page to write a client of your own. The Django layer handles all of this
for you.
:::

In short:

1. Every message is a **frame**: a length, then a msgpack array.
2. A connection starts with a **handshake**: the broker sends CHALLENGE, the client answers
   HELLO, and the broker replies WELCOME.
3. After that, the client sends **requests** with a `req_id`, and the broker answers each
   one with OK, ERR or a result.
4. The broker also pushes **DELIVER** frames whenever a message arrives for one of the
   client's channels.

## 1. Framing

::image[A frame: a 4-byte big-endian length, then a msgpack array of opcode and fields]{src="img/protocol-frame.svg"}

A frame is a 4-byte big-endian length, followed by that many bytes of body. The body is one
msgpack array:

- **Element 0** is the opcode, an unsigned int. Opcodes up to `0x7f` fit a positive fixint;
  `0x80` and up are a uint 8.
- **The other elements** are the fields, in the order the tables below list them.

The rules for the body:

- The array has exactly as many elements as the frame has fields, and nothing follows it.
- Integer fields may use any msgpack unsigned int encoding that fits. Senders use the
  smallest one.
- Strings are msgpack str (UTF-8). `payload` and `nonce` are msgpack bin.
- A frame may be at most `max_frame_length` bytes: 1 MiB by default, set on the broker and
  announced in WELCOME. A receiver closes the connection on a larger frame, with GOODBYE
  `too_large`.

`req_id` is a u32 the client picks for each request. It must be unique among the client's
requests still waiting for an answer, and it may wrap around. A RECV that reuses the
`req_id` of a RECV still waiting gets ERR `bad_frame`.

## 2. Handshake

::image[Handshake: CHALLENGE, HELLO, then WELCOME or GOODBYE]{src="img/protocol-handshake.svg"}

:::details[The handshake as text]
```
client connects (TLS handshake first, if enabled)
broker → CHALLENGE [0x80, protocol_version:u16, nonce:bin(32)]
client → HELLO     [0x01, protocol_version:u16, proc_key:str, auth:bin]
                   auth = empty bin (reserved)
broker → WELCOME   [0x81, server_id:str, max_frame_length:u32, heartbeat_ms:u32]
     or  GOODBYE   [0x87, reason:str] and close
```
:::

The timing rules:

- The client must send HELLO within 5 s of CHALLENGE. Otherwise the broker sends GOODBYE
  `timeout` and closes.
- Any first frame other than HELLO gets GOODBYE `bad_frame`.
- Until HELLO is accepted, frames may be at most 4 KiB. A larger one gets GOODBYE
  `too_large`.

### Process keys

In HELLO, the client names itself with a *process key*, like `abc!`. Every specific channel
the process hands out contains that key:

| Channel | Process key |
|---|---|
| `specific.abc!x` | `abc!` |
| `worker.abc!y` | `abc!` |
| `foo.!x` | none: the token is empty |

The key is the part after the last `.` before the `!`, plus the `!`. That's the same shape as
channels_redis' `f"{prefix}.{client_prefix}!{uuid}"`, so the prefix a caller picks doesn't
matter. The broker routes every message for `abc!` channels to the connection that sent
HELLO with `abc!`.

A process key matches `^[a-zA-Z0-9_-]{1,90}!$`, with no dots. It stays fixed for the
connection's lifetime. A client may send to another process's specific channels, and add
them to groups. It can't receive on them: those arrive only as DELIVER on their own
process's connection.

### When the broker says GOODBYE

| Reason | Why |
|---|---|
| `version` | The client's `protocol_version` isn't supported. |
| `unauthorized` | `auth` isn't empty. |
| `bad_proc_key` | The process key doesn't match the pattern above. |
| `proc_key_in_use` | Another connection holds the key. With mTLS, also when the key is in its grace window after a connection with another client certificate. |
| `too_large` | A frame is over the limit. |
| `bad_frame` | A frame can't be decoded, or comes at the wrong time. |
| `timeout` | No HELLO within 5 s, or no frame for 3 heartbeats. |
| `shutdown` | The broker is stopping. |

After `proc_key_in_use`, the client keeps its key and retries with backoff. A new key would
orphan the specific channels it has handed out. The broker notices a dead connection
within 3 heartbeats, and then frees the key.

## 3. Client → broker

| Op | Name | Fields | Answer |
|---|---|---|---|
| 0x01 | HELLO | see [Handshake](#2-handshake) | WELCOME or GOODBYE |
| 0x02 | SEND | `req_id, channel, ttl_ms:u32, payload` | OK or ERR |
| 0x03 | RECV | `req_id, channel` (normal channels only) | RECV_RESULT when a message arrives, or ERR |
| 0x04 | RECV_CANCEL | `req_id` of the RECV | OK, even for an unknown `req_id` |
| 0x05 | GROUP_ADD | `req_id, group, channel` | OK or ERR |
| 0x06 | GROUP_DISCARD | `req_id, group, channel` | OK or ERR |
| 0x07 | GROUP_SEND | `req_id, group, ttl_ms:u32, payload` | OK or ERR |
| 0x08 | FLUSH | `req_id` | OK, or ERR `not_supported` when flush is turned off |
| 0x09 | PING | `nonce:u64` | PONG |

## 4. Broker → client

| Op | Name | Fields |
|---|---|---|
| 0x80 | CHALLENGE | `protocol_version:u16, nonce:bin(32)` |
| 0x81 | WELCOME | `server_id, max_frame_length:u32, heartbeat_ms:u32` |
| 0x82 | OK | `req_id` |
| 0x83 | ERR | `req_id, code:u8, message:str` |
| 0x84 | DELIVER | `local_ids:[str], payload`: one payload for each listed channel of this process |
| 0x85 | RECV_RESULT | `req_id, payload` |
| 0x86 | PONG | `nonce:u64` |
| 0x87 | GOODBYE | `reason:str`, then the broker closes. See [the reasons](#when-the-broker-says-goodbye). |

ERR codes:

| Code | Name | When |
|---:|---|---|
| 1 | `channel_full` | A SEND finds its normal channel at capacity. |
| 2 | `invalid_name` | A channel or group name isn't valid. |
| 3 | `too_large` | Not sent today: an oversized frame gets GOODBYE `too_large`. |
| 4 | `unauthorized` | Not sent today: reserved. |
| 5 | `bad_frame` | A request the broker can't accept, such as a reused RECV `req_id`. |
| 6 | `not_supported` | FLUSH while flush is turned off. |
| 7 | `internal` | A FLUSH ended a waiting RECV. |
| 8 | `limit_exceeded` | A broker limit is reached: queued bytes, waiting RECVs or group memberships. |

## 5. How messages move

::image[Routing: SEND to a specific channel, SEND to a normal channel, and GROUP_SEND]{src="img/protocol-routing.svg"}

### Names

Channel and group names follow the Channels rules. Both ends check them, in
`tutti_protocol::names`, and a test compares them with Channels' own validators:

- ASCII, shorter than 100 characters (Channels' `MAX_NAME_LENGTH`).
- Channels match `^[a-zA-Z\d\-_.]+(![\da-zA-Z\-_.]*)?$`. Groups can't contain `!`.

On the wire, names may be up to 255 characters, because the layer adds its prefix
(`asgi.`) to names Channels has already checked. An invalid name gets ERR `invalid_name`.

### SEND to a specific channel

The broker finds the process from the [process key](#process-keys):

- **Connected:** it queues `DELIVER([local_id], payload)` on that connection and replies OK.
- **Not connected:** the message goes into the process's *grace buffer*, which the process
  gets when it reconnects. The buffer is bounded, and a message in it lives for its TTL or
  the grace window, whichever ends first.

The receiving client enforces the capacity of its specific channels: it drops the oldest
message and logs it. channels_redis can raise ChannelFull for these instead; tutti doesn't.

### SEND to a normal channel

1. If a RECV is waiting, the first live one gets RECV_RESULT.
2. Otherwise, a full queue gets ERR `channel_full`.
3. Otherwise, the message joins the queue and the sender gets OK.

### RECV

RECV works on normal channels only. A channel name with `!` gets ERR `invalid_name`.

The broker drops expired messages, then answers with the first live one. If the queue is
empty, the RECV waits. It stops waiting when it gets a message, when RECV_CANCEL names it,
or when its connection closes.

### Groups

- **GROUP_ADD** adds a channel to a group, with an expiry of `group_expiry`. Adding it again
  renews the expiry.
- **GROUP_DISCARD** removes the channel, and the group once it's empty.
- **GROUP_SEND** drops expired members, then sends to the rest:
  - Specific channels, by process: each connected process gets one
    `DELIVER(local_ids, payload)`. Processes that are away get it in their grace buffer.
  - Normal channels: queued as with SEND. A full channel is skipped without an error, as in
    channels_redis.
  - The sender gets OK once everything is routed.

### Expiry

A TTL of `t` seconds expires at the first whole Unix second at or after `now + t`. That
matches channels_redis, which drops a message once its timestamp is at or below
`int(now) - expiry`: a 3 s TTL lives between 3 and 4 s. The client applies the same rule to
its own specific-channel queues.

### Ordering

Messages from one client to one channel arrive in the order they were sent. Messages from
different senders have no order. Frames a request causes for the sender itself, such as a
DELIVER from a GROUP_SEND to a group the sender is in, may arrive before that request's OK.

## 6. Connections

### Heartbeat

The client sends PING every `heartbeat_ms` (5000 by default). Either side closes the
connection after 3 heartbeats with no frame from the other; the broker sends GOODBYE
`timeout` first.

When a connection closes, the broker forgets the process and its waiting RECVs. Its group
memberships stay until they expire, so a process that reconnects with the same key keeps
its groups.

### Slow clients

Each connection has a bounded outbound queue: 10,000 frames by default. When it's full:

- **A DELIVER is dropped.** The broker counts it in the `dropped_slow_consumer` metric and
  logs a rate-limited warning. Channels promises at-most-once delivery, so this is allowed.
- **A RECV_RESULT closes the connection** instead. The client reconnects and sends its RECV
  again; the message goes to the next waiting RECV or back to the queue.

### Shutdown

On SIGTERM or SIGINT, the broker stops accepting connections, sends GOODBYE `shutdown` to
every client, and waits up to 4 s for them to close.

### FLUSH

FLUSH clears every queue, group and waiting RECV. Waiting RECVs get ERR `internal` with the
message "flushed". FLUSH is on by default; turn it off with `--disable-flush`.

## 7. Versioning

The current version is 1. The broker accepts every version from the oldest it supports to
the current one, and new opcodes only come with a new version.

How the broker answers frames it doesn't expect:

- **Unknown opcode:** ERR `bad_frame` if element 1 is a u32, which it takes as the
  `req_id`. Otherwise GOODBYE `bad_frame`.
- **A known opcode with the wrong fields:** GOODBYE `bad_frame`.
- **A broker → client opcode sent by a client:** GOODBYE `bad_frame`.
