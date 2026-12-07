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
