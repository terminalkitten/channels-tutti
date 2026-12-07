# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
- `channels_tutti.TuttiLayer` and the `_core` Rust client: send, receive, groups and
  flush over one connection per process (rebuilt after `fork()`), cancellation-safe
  receives, and local queues for this process's specific channels.
- `channels_tutti._core.pack` / `unpack`: msgpack-python-compatible serialisation,
  tested byte for byte against msgpack.
- The channels_redis 4.3.0 test suite, ported to `tests/reference/` and run against both
  layers.

### Changed

- Specific channels route by the token before the `!`, so `new_channel(prefix)` works
  with any prefix, as in channels_redis.
- Message and group expiry round up to the next whole second, as in channels_redis.
