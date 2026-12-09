# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0-rc.4] - 2026-12-09

### Added

- `tutti-broker`: `--persist DIR` keeps queued messages, group memberships and grace
  buffers across restarts, in an append-only log written once a millisecond at most and
  fsynced each second (as Redis' `appendfsync everysec`). A clean stop loses nothing.
  Messages received before their write never reach the disk, and snapshots don't pause
  the broker. A sent-then-received message costs about 30 ns more, and sends to a waiting
  receive cost nothing extra.

## [0.1.0-rc.3] - 2026-12-09

### Added

- `tutti-broker`: `--max-recv-waiters` caps the receives one connection may have waiting
  (default 10 000), and `--max-ttl` caps message expiry (default one day).
- `tutti-broker`: `--max-connections` caps open connections (default 10 000). Frames before
  HELLO are limited to 4 KiB.
- `tutti-broker`: with `--tls-client-ca`, a process key is bound to the client certificate's
  issuer and subject names: during its grace window another certificate gets GOODBYE
  `proc_key_in_use`, so it can't take over the buffered messages.

### Changed

- Python 3.11 or newer is required. Python 3.10 is end of life.
- `tutti-broker`: ERR messages for limit errors are the code's spec name (`channel_full`,
  `limit_exceeded`, ...) instead of the Rust variant name.
- `tutti-protocol`: `ErrorCode` has `as_str`, `Display`, `TryFrom<u8>` and `From<ErrorCode>
  for u8`; `ErrorCode::from_u8` is removed.
- `tutti-protocol`: `FrameCodec` (with `CodecError`) replaces the `tokio_util`
  `LengthDelimitedCodec` returned by `codec()`, and `is_too_large` is gone: match
  `CodecError::TooLarge`. `Frame`, `ErrorCode` and `DecodeError` are `#[non_exhaustive]`.
  `expiry_deadline` is hidden from the docs, as it isn't part of the protocol.
- `tutti-broker`: the library exports only `Server`, `Config`, and `Config`'s `Listen` and
  `LogFormat` enums. An invalid `--listen` or `--log-format` fails while the arguments are
  parsed.
- `tutti-broker`: group sends fan out from a snapshot of the group, updated in place as
  members join or leave, without holding the group's lock, and copy the payload once for
  all normal members. A 10,000-member group send is about 5× faster in the
  micro-benchmarks, and about 5× faster than before (390 to 74 µs) when a member leaves and
  joins between sends. A SEND taken by a waiting RECV skips computing its expiry.
- `tutti-broker`: connections wait on their own shutdown token and one idle timer, and
  replies skip the timer when the outbound queue has room: about 1.5× to 1.9× the
  pipelined requests per second over a Unix socket, and 1.1× one at a time.
- Release builds use fat LTO and one codegen unit: frame decoding is about 15% faster and
  encoding 5–8%.
- `tutti-broker`: `--max-queued-bytes` also counts each message's channel name and 64 bytes
  of overhead, so empty messages to many channels can't use unbounded memory.

- Messages nest at most 256 deep (msgpack allows 1024); deeper raises `ValueError`.
  1024 levels overflowed musl's 128 KiB thread stacks.
- `send`, `group_add`, `group_discard`, `group_send` and `flush` resolve their futures
  the way `receive` does, in batches on the event loop, without taking the GIL on the
  client's threads: about 6x the throughput for many concurrent calls, and 1.3x for
  calls awaited one by one. The client no longer depends on pyo3-async-runtimes.
- Packing a `memoryview`, or a `bytearray` over 8 KiB, copies it once (a 1 MiB one
  about 15% faster), and unpacking builds each list at its final size.

### Fixed

- `tutti-broker`: a group send whose DELIVER would exceed `--max-frame-length` is split over
  several frames instead of making the process reconnect forever; a single local id that
  can't fit is dropped (`tutti_dropped_total{reason="too_large"}`).
- `tutti-broker`: a client that stops reading no longer blocks its connection forever: replies
  and writes time out after three heartbeats, shutdown is seen while waiting, unsent DELIVERs
  go to the grace buffer with their own expiry, and GOODBYE is no longer lost on a full queue.
- `tutti-broker`: a RECV whose result can't be queued closes the connection so the client
  retries, instead of hanging. A RECV reusing a waiting `req_id` gets ERR `bad_frame`.
- `tutti-broker`: `--max-groups-per-conn` counts per process key, so reconnecting doesn't reset
  it. Grace buffer drops are counted in `tutti_dropped_total{reason="grace"}`.
- `tutti-broker`: warns about TLS on a non-loopback address without `--tls-client-ca`.
- `tutti-broker`: refuses to start on a Unix socket a running broker answers on, creates the
  socket with `--unix-mode` from the start, and on shutdown only removes its own socket file.
- The client reads while it writes: a broker that stops reading can no longer stall
  deliveries, and a write blocked for 3 heartbeats drops the connection.
- The client handshake (CHALLENGE to WELCOME) is bounded by `connect_timeout`.
- The client's heartbeat is never slower than the broker's and at least 100 ms. It takes
  a broker's `max_frame_length` up to 64 MiB.
- A cancelled `receive` no longer leaves its waiter at the broker when the client's
  outbound queue is full.
- A request other than `receive` that gets no reply in 30 s fails with
  `ConnectionError`.
- A `receive` waiting on a specific channel for more than twice `expiry` no longer
  misses the next message: the idle sweep dropped its queue.
- The client ignores DELIVERs for specific channels it never named, and keeps at most
  `capacity` messages put back per normal channel.
- A forked child never drops or closes its parent's client, which could hang or crash
  it. Without `pthread_atfork`, forks are detected by process id.
- A tokio runtime that fails to start raises `RuntimeError` instead of panicking.
- A message received for an event loop that was closed while still referenced goes
  back to its channel within about a second, instead of waiting for the loop to be
  collected.

## [0.1.0-rc.2] - 2026-12-08

### Changed

- `tutti-broker`: a DELIVER the socket accepted but the process never read is now lost
  when the connection drops, not resent. On TCP a write can succeed just after the
  other side has gone, so a reconnect can lose a few in-flight messages. This is
  channels_redis's at-most-once behaviour. Before, those messages were resent and
  could arrive twice.
- `receive` results now land on their event loop in batches: one GIL hand-off and one
  `call_soon_threadsafe` for every receive a group DELIVER completes, instead of one
  each. A process with 625 waiting group members takes about 5× more deliveries per
  second.
- `send` and `receive` no longer run Channels' name regex: the Rust client checks the
  name and raises the same `TypeError`. Names up to 255 characters with the prefix are
  accepted there. `require_valid_channel_name` still gives Channels' exact check.
- A `receive` for a message already queued returns it directly, without creating and
  awaiting an asyncio future: about 420 ns instead of 900 ns.
- Bad arguments raise `TypeError` or `ValueError` instead of failing an `assert`, so the
  checks also run under `python -O`.
- Removed `close_pools()`, a no-op kept for channels_redis code. Call `close()` instead.

### Fixed

- The Python extension's debug build crashed on very deeply nested input instead of
  raising `ValueError`; `tutti-client` is now built with `opt-level = 1` in the dev
  profile.

- `tutti-broker`: a grace buffer bigger than `--outbound-capacity` lost everything past
  the outbound queue's capacity on replay.
- `tutti-broker`: after a failed write, DELIVERs the socket had already taken went back
  to the grace buffer too, and could be delivered twice. Only those never written are
  kept now.

## [0.1.0-rc.1] - 2026-12-08

### Added

- Project scaffolding: Cargo workspace (`tutti-protocol`, `tutti-broker`,
  `tutti-client`), the `channels_tutti` Python package, the Django test project,
  `just` recipes and CI.
- `tutti-protocol`: every frame from the protocol, hand-written msgpack encoding and
  decoding, the length-prefixed codec, and name validation checked against Channels'
  own validators.
- `tutti-broker`: Unix and TCP listeners, the handshake (no auth yet), SEND, RECV,
  RECV_CANCEL, GROUP_ADD, GROUP_DISCARD, GROUP_SEND, FLUSH, PING, heartbeat timeouts,
  expiry sweeping and graceful shutdown. `just soak` runs a broker under random load.
- `tutti-broker`: `--capacity PATTERN=N` per-channel capacities (fnmatch globs).
- `channels_tutti.TuttiLayer` and the `core` Rust client: send, receive, groups and
  flush over one connection per process (rebuilt after `fork()`), cancellation-safe
  receives, and local queues for this process's specific channels.
- `channels_tutti.core.pack` / `unpack`: msgpack-python-compatible serialisation,
  tested byte for byte against msgpack.
- The client reconnects with backoff after the broker restarts or the connection
  drops: waiting receives are re-issued, and groups of its own channels are re-added
  after a broker restart. `stats()` reports `connects`.
- Cancelling a `receive` never loses a message, even if it had already arrived or the
  task was cancelled after the message reached its future.
- `tutti-broker`: DELIVERs a dead connection never wrote go to the grace buffer.
- `tutti-broker`: a grace buffer keeps messages for a reconnecting process
  (`--grace-ms`, `--grace-max-bytes`).
- TLS and mTLS over TCP: `--tls-cert`, `--tls-key` and `--tls-client-ca` on the broker,
  `tls={"ca", "cert", "key", "server_name"}` on the layer.
- `tutti-broker`: `--outbound-capacity`, `--max-members-per-group`,
  `--max-groups-per-conn` and `--max-queued-bytes`.
- `docs/guides/security.md`, a decoder fuzz target, and `cargo deny` / `cargo audit` in CI.
- `tutti-broker`: Prometheus metrics on `--metrics-listen` (`tutti_` prefix), a
  tracing span per connection, and `--log-format json`.
- `just bench`: criterion micro-benchmarks. Results against channels_redis are in
  `docs/reference/benchmarks.md`.
- Packaging: the `channels-tutti-broker` wheel and the `broker` extra, a distroless
  Docker image, the release workflow and `just release-prep`.
- The channels_redis 4.3.0 test suite, ported to `tests/reference/` and run against both
  layers.

### Changed

- Specific channels route by the token before the `!`, so `new_channel(prefix)` works
  with any prefix, as in channels_redis.
- A `receive` for a message already queued completes without a round trip through the
  Rust runtime: about 2.5× more fan-out deliveries per second.
- `new_channel()` waits for the broker connection, so its name is routable at once.
- Message and group expiry round up to the next whole second, as in channels_redis.
