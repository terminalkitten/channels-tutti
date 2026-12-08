---
title: Wire protocol
description: The frames between a tutti client and the broker, for writing your own client.
sidebar:
  order: 2
---

tutti clients and the broker speak this protocol over TCP, TLS or a Unix socket.

:::note
You only need this page to write a client of your own. The Django layer handles the protocol
for you.
:::

## 1. Framing

::image[A frame: a u32 big-endian length, then a msgpack array of opcode and fields]{src="img/protocol-frame.svg"}

- Every frame is `u32 BE length` followed by `length` bytes of body.
- Body: one msgpack **array**. Element 0 is the opcode, an unsigned int (a positive fixint for `0x01`–`0x7f`, a uint 8 for `0x80` and up, which don't fit a fixint). The remaining elements are fields, in the order listed below. The array length must match the field count exactly, and nothing may follow the array.
- Integer fields may use any msgpack unsigned int encoding whose value fits the field type. Senders use the smallest encoding.
- Strings are msgpack str (UTF-8). `payload` and `nonce` are msgpack bin.
- `max_frame_length`: default 1 MiB (configurable on the broker, announced in WELCOME). Oversized frames make the receiver close the connection with GOODBYE `too_large`.
- `req_id`: a u32 chosen by the client, unique among the client's in-flight requests. It wraps around. A RECV reusing the `req_id` of a RECV still waiting gets ERR `bad_frame`.

## 2. Handshake

**Process keys.** A specific channel is named `[prefix.]token!local_id`, the same shape as channels_redis' `f"{prefix}.{client_prefix}!{uuid}"`. Its *process key* is `token!`: the part after the last `.` before the `!`, plus the `!`. So `specific.abc!x` and `worker.abc!y` both belong to the process that sent HELLO with `abc!`, whatever prefix its caller chose. A name with an empty token (`foo.!x`) belongs to no process.

::image[Handshake: CHALLENGE, HELLO, then WELCOME or GOODBYE]{src="img/protocol-handshake.svg"}

:::details[The handshake as text]
```
client connects (TLS handshake first if enabled)
broker → CHALLENGE [0x80, protocol_version:u16, nonce:bin(32)]
client → HELLO     [0x01, protocol_version:u16, proc_key:str, auth:bin]
                   auth = empty bin (reserved)
broker → WELCOME   [0x81, server_id:str, max_frame_length:u32, heartbeat_ms:u32]
     or  GOODBYE   [0x87, reason:str] and close
```
:::

- The broker rejects HELLO if: the version is unsupported (`version`), `auth` isn't empty (`unauthorized`), `proc_key` is invalid (it must match `^[a-zA-Z0-9_-]{1,90}!$`, with no dots, giving `bad_proc_key`), or the `proc_key` is already connected or, with mTLS, in its grace window after a connection with another client identity (`proc_key_in_use`; the client keeps its key and retries with backoff, since a new key would orphan the specific channels it has handed out; the broker drops a dead connection within 3 heartbeats).
- The client must send HELLO within 5 s of CHALLENGE, or the broker sends GOODBYE `timeout` and closes. Any other first frame gets GOODBYE `bad_frame`. Until HELLO is accepted the broker reads frames of at most 4 KiB; a larger one gets GOODBYE `too_large`.
- A connection's `proc_key` is fixed for its lifetime. A client SEND/GROUP_ADD naming a specific channel with a *different* process key is allowed (sending to other processes is normal). Receiving on another process's specific channel isn't possible, because specific channels are only delivered by DELIVER.

## 3. Client → broker

| Op | Name | Fields | Reply |
|---|---|---|---|
| 0x01 | HELLO | see [Handshake](#2-handshake) | WELCOME / GOODBYE |
| 0x02 | SEND | `req_id, channel, ttl_ms:u32, payload` | OK / ERR |
| 0x03 | RECV | `req_id, channel` (normal channels only) | RECV_RESULT (whenever a message arrives) / ERR |
| 0x04 | RECV_CANCEL | `req_id` (of the RECV) | OK (always, even if unknown) |
| 0x05 | GROUP_ADD | `req_id, group, channel` | OK / ERR |
| 0x06 | GROUP_DISCARD | `req_id, group, channel` | OK / ERR |
| 0x07 | GROUP_SEND | `req_id, group, ttl_ms:u32, payload` | OK / ERR |
| 0x08 | FLUSH | `req_id` | OK / ERR `not_supported` if flush is disabled |
| 0x09 | PING | `nonce:u64` | PONG |

## 4. Broker → client

| Op | Name | Fields |
|---|---|---|
| 0x80 | CHALLENGE | `protocol_version:u16, nonce:bin(32)` |
| 0x81 | WELCOME | `server_id, max_frame_length:u32, heartbeat_ms:u32` |
| 0x82 | OK | `req_id` |
| 0x83 | ERR | `req_id, code:u8, message:str` |
| 0x84 | DELIVER | `local_ids:[str], payload` (one payload for all listed local channels of this process) |
| 0x85 | RECV_RESULT | `req_id, payload` |
| 0x86 | PONG | `nonce:u64` |
| 0x87 | GOODBYE | `reason:str` (then the broker closes): `version`, `unauthorized`, `bad_proc_key`, `proc_key_in_use`, `too_large`, `bad_frame`, `timeout`, `shutdown` |

ERR codes:

| Code | Name |
|---:|---|
| 1 | `channel_full` |
| 2 | `invalid_name` |
| 3 | `too_large` |
| 4 | `unauthorized` |
| 5 | `bad_frame` |
| 6 | `not_supported` |
| 7 | `internal` |
| 8 | `limit_exceeded` |

## 5. Semantics

::image[Routing: SEND to a specific channel, SEND to a normal channel, and GROUP_SEND]{src="img/protocol-routing.svg"}

### Names and messages

- **Name validation** (both ends, in `tutti_protocol::names`): channel and group names must be ASCII, shorter than 100 characters (Channels' `MAX_NAME_LENGTH`), and match the Channels rules (`^[a-zA-Z\d\-_.]+(![\da-zA-Z\-_.]*)?$` for channels, no `!` for groups). A test compares them against Channels' own validators. On the wire the same characters are allowed but names may be up to 255 characters, because the layer prefixes names Channels has already validated (`asgi.` + name). Invalid wire names get ERR `invalid_name`.
- **SEND to a specific channel:** the broker looks up the process key (see [Handshake](#2-handshake)). If the process is connected, it pushes `DELIVER([local_id], payload)` into that connection's outbound queue and replies OK. If the process isn't connected, the message goes into the *reconnect grace buffer* for that process key (bounded, TTL = min(ttl, grace)). Capacity for specific channels is enforced **in the receiving client** (it drops the oldest message and logs it). This is a documented deviation from channels_redis, which can raise ChannelFull for remote specific channels.
- **SEND to a normal channel:** if waiters exist, pop the first live waiter and send RECV_RESULT. Otherwise, if `len(queue) >= capacity(channel)`, reply ERR `channel_full`. Otherwise push `(deadline(ttl), payload)` and reply OK.
- **RECV** (normal channels only; a channel containing `!` gets ERR `invalid_name`): pop expired messages, then pop the first live message and reply RECV_RESULT. If none is available, register a waiter `(conn, req_id)`. A waiter is removed by RECV_CANCEL, by its connection closing, or after being served.
- **GROUP_ADD:** `groups[group][channel] = deadline(group_expiry)`. Refreshing an existing membership updates its expiry.
- **GROUP_DISCARD:** removes the membership and drops the group when it's empty.
- **GROUP_SEND:** drop expired memberships, then bucket the live members. Specific members are grouped by process key, and each connected process gets one `DELIVER(local_ids, payload)`. Disconnected processes go to the grace buffer. Normal members are enqueued as with SEND, but `channel_full` is silently ignored (matching channels_redis). Reply OK after routing.
- **Expiry:** `deadline(t)` is the first whole Unix second at or after `now + t`. channels_redis drops a message or membership once its timestamp is `<= int(now) - expiry`, so this matches it exactly: a 3 s TTL lives between 3 and 4 s. The client applies the same rule to its local (specific-channel) queues, using its configured expiry.
- **Ordering:** messages from one client to one channel are delivered in send order. There is no ordering guarantee across senders. Frames a request causes for the sender itself (such as a DELIVER from GROUP_SEND to a group the sender is in) may arrive before that request's OK.

### Connections

- **Heartbeat:** the client sends PING every `heartbeat_ms` (default 5000). Either side closes the connection after `3 × heartbeat_ms` with no inbound frame (the broker sends GOODBYE `timeout` first). When a connection closes, the broker removes the process from `procs`, drops its waiters, and keeps its specific-channel group memberships until they expire (so a reconnecting process with the same key keeps its groups).
- **Backpressure:** each connection's outbound queue is a bounded `mpsc` (default 10 000 frames). When it's full, the broker drops the DELIVER, increments a `dropped_slow_consumer` metric, and logs a rate-limited warning. That's at-most-once and within the spec. A RECV result that doesn't fit closes the connection instead, so the client reconnects and retries the RECV; the message goes to the next waiter or the queue.
- **Shutdown:** on SIGTERM or SIGINT the broker stops accepting, sends GOODBYE `shutdown` to every connection, and waits up to 4 s for them to close.
- **FLUSH:** clears all queues, groups and waiters (waiters receive ERR `internal` "flushed"). Enabled by default and disableable with `--disable-flush`.

## 6. Versioning

`PROTOCOL_VERSION = 1`. The broker accepts versions in `[MIN_SUPPORTED, CURRENT]`. Only add new opcodes with a version bump. Unknown opcodes get ERR `bad_frame` when element 1 is a u32 (taken as the req_id), and GOODBYE `bad_frame` otherwise. Malformed frames with a known opcode, and broker → client opcodes sent by a client, get GOODBYE `bad_frame`.

