# Tutti wire protocol

This file is the single source of truth for the wire protocol. Any protocol change updates this file in the same commit, and bumps `PROTOCOL_VERSION` if the change is incompatible.

## 1. Framing

- Every frame is `u32 BE length` followed by `length` bytes of body.
- Body: one msgpack **array**. Element 0 is the opcode (positive fixint). The remaining elements are fields, in the order listed below.
- Strings are msgpack str (UTF-8). `payload` and `nonce` are msgpack bin.
- `max_frame_length`: default 1 MiB (configurable on the broker, announced in WELCOME). Oversized frames make the receiver close the connection with GOODBYE `too_large`.
- `req_id`: a u32 chosen by the client, unique among the client's in-flight requests. It wraps around.

## 2. Handshake

```
client connects (TLS handshake first if enabled)
broker → CHALLENGE [0x80, protocol_version:u16, nonce:bin(32)]
client → HELLO     [0x01, protocol_version:u16, proc_key:str, auth:bin]
                   auth = HMAC-SHA256(secret, nonce || proc_key_utf8), or empty bin if no secret is configured
broker → WELCOME   [0x81, server_id:str, max_frame_length:u32, heartbeat_ms:u32]
     or  GOODBYE   [0x87, reason:str] and close
```

- The broker rejects HELLO if: the version is unsupported (`version`), auth fails (`unauthorized`), `proc_key` is invalid (it must match `^[a-zA-Z0-9._-]{1,90}!$`, giving `bad_proc_key`), or the `proc_key` is already connected (`proc_key_in_use`; the client generates a new key and retries).
- The client must send HELLO within 5 s of CHALLENGE, or the broker closes the connection.
- A connection's `proc_key` is fixed for its lifetime. A client SEND/GROUP_ADD naming a specific channel with a *different* process key is allowed (sending to other processes is normal). Receiving on another process's specific channel isn't possible, because specific channels are only delivered by DELIVER.

## 3. Client → broker

| Op | Name | Fields | Reply |
|---|---|---|---|
| 0x01 | HELLO | see §2 | WELCOME / GOODBYE |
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
| 0x87 | GOODBYE | `reason:str` (then the broker closes) |

ERR codes: `1 channel_full`, `2 invalid_name`, `3 too_large`, `4 unauthorized`, `5 bad_frame`, `6 not_supported`, `7 internal`, `8 limit_exceeded`.

## 5. Semantics

- **Name validation** (both ends, in `protocol::names`): channel and group names must be ASCII, at most 100 characters, and match the Channels rules (`^[a-zA-Z\d\-_.]+(![\da-zA-Z\-_.]*)?$` for channels, no `!` for groups). Port the exact regexes from `channels.layers.BaseChannelLayer` and add a test that compares them against Channels' own validators.
- **SEND to a specific channel:** the broker looks up the process key. If the process is connected, it pushes `DELIVER([local_id], payload)` into that connection's outbound queue and replies OK. If the process isn't connected, the message goes into the *reconnect grace buffer* for that process key (bounded, TTL = min(ttl, grace), Phase 4). Before Phase 4, the message is dropped and OK is returned. Capacity for specific channels is enforced **in the receiving client** (it drops the oldest message and logs it). This is a documented deviation from channels_redis, which can raise ChannelFull for remote specific channels.
- **SEND to a normal channel:** if waiters exist, pop the first live waiter and send RECV_RESULT. Otherwise, if `len(queue) >= capacity(channel)`, reply ERR `channel_full`. Otherwise push `(now + ttl, payload)` and reply OK.
- **RECV:** pop expired messages, then pop the first live message and reply RECV_RESULT. If none is available, register a waiter `(conn, req_id)`. A waiter is removed by RECV_CANCEL, by its connection closing, or after being served.
- **GROUP_ADD:** `groups[group][channel] = now + group_expiry`. Refreshing an existing membership updates its expiry.
- **GROUP_DISCARD:** removes the membership and drops the group when it's empty.
- **GROUP_SEND:** drop expired memberships, then bucket the live members. Specific members are grouped by process key, and each connected process gets one `DELIVER(local_ids, payload)`. Disconnected processes go to the grace buffer (Phase 4). Normal members are enqueued as with SEND, but `channel_full` is silently ignored (matching channels_redis). Reply OK after routing.
- **FLUSH:** clears all queues, groups and waiters (waiters receive ERR `internal` "flushed"). Enabled by default and disableable with `--disable-flush`.
- **Ordering:** messages from one client to one channel are delivered in send order. There is no ordering guarantee across senders.
- **Heartbeat:** the client sends PING every `heartbeat_ms` (default 5000). Either side closes the connection after `3 × heartbeat_ms` with no inbound frame. When a connection closes, the broker removes the process from `procs`, drops its waiters, and keeps its specific-channel group memberships until they expire (so a reconnecting process with the same key keeps its groups; see Phase 4).
- **Backpressure:** each connection's outbound queue is a bounded `mpsc` (default 10 000 frames). When it's full, the broker drops the DELIVER, increments a `dropped_slow_consumer` metric, and logs a rate-limited warning. That's at-most-once and within the spec.

## 6. Versioning

`PROTOCOL_VERSION = 1`. The broker accepts versions in `[MIN_SUPPORTED, CURRENT]`. Only add new opcodes with a version bump. Unknown opcodes get ERR `bad_frame` (when they carry a req_id) or GOODBYE `bad_frame`.

