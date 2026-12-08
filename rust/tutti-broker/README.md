# tutti-broker

The broker for [tutti](https://github.com/terminalkitten/channels-tutti), a fast
channel layer for Django Channels. Every app process using the `channels-tutti` layer
connects to one broker.

## Install

```sh
pip install channels-tutti-broker            # or: uv tool install / pipx install
cargo install tutti-broker
docker run -p 7100:7100 ghcr.io/terminalkitten/tutti-broker
```

Static binaries for Linux and macOS are attached to each
[GitHub release](https://github.com/terminalkitten/channels-tutti/releases). For a
release candidate, add `--pre` to pip or `--version` to cargo, and use the version tag
for Docker.

## Run

```sh
tutti-broker --listen unix:///run/tutti.sock
tutti-broker --help
```

[Documentation](https://terminalkitten.github.io/channels-tutti/):
[configuration](https://terminalkitten.github.io/channels-tutti/reference/configuration/),
[security and mTLS](https://terminalkitten.github.io/channels-tutti/guides/security/) and
[deployment](https://terminalkitten.github.io/channels-tutti/guides/deploy/).
