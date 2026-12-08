# tutti-broker

The broker for [Tutti](https://github.com/terminalkitten/channels-tutti), a fast
channel layer for Django Channels. Install it next to the `channels-tutti` layer:

```sh
pip install channels-tutti-broker      # or: cargo install tutti-broker
tutti-broker --listen unix:///run/tutti.sock
```

`tutti-broker --help` lists every option. See the main repository for configuration,
TLS and deployment.
