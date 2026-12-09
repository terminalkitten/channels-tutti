---
title: Live updates to every listener
description: Send one message to a group and see every process get it, then do the same in Django.
sidebar:
  order: 1
---

Groups are how Channels broadcasts: every channel in a group gets each message sent to it. In
this tutorial, two listener processes join a group, and a third process announces news to
both. It takes about five minutes.

## Before you start

You need Python 3.11 or newer. In a new directory:

```sh
python -m venv .venv
source .venv/bin/activate
pip install --pre "channels-tutti[broker]"
```

This installs the layer and the `tutti-broker` binary.

## Start the broker

In a first terminal:

```sh
tutti-broker --listen unix:///tmp/tutti.sock
```

The broker keeps running and logs `listening`. Every process below connects to it through
`/tmp/tutti.sock`.

## Write a listener

Save this as `listen.py`:

```python
import asyncio
import sys

from channels_tutti import TuttiLayer


async def main(name: str) -> None:
    layer = TuttiLayer(hosts=["unix:///tmp/tutti.sock"])
    channel = await layer.new_channel()
    await layer.group_add("news", channel)
    print(f"{name} is listening")
    while True:
        message = await layer.receive(channel)
        print(f"{name} got: {message['text']}")


asyncio.run(main(sys.argv[1]))
```

`new_channel()` gives this process a channel of its own. `group_add()` puts that channel in the
group `news`.

Start two listeners, each in its own terminal:

```sh
python listen.py alice
```

```sh
python listen.py bob
```

## Announce something

Save this as `announce.py`:

```python
import asyncio
import sys

from channels_tutti import TuttiLayer


async def main(text: str) -> None:
    layer = TuttiLayer(hosts=["unix:///tmp/tutti.sock"])
    await layer.group_send("news", {"type": "news.update", "text": text})
    await layer.close()


asyncio.run(main(sys.argv[1]))
```

Run it from a fourth terminal:

```sh
python announce.py "tutti is up"
```

Both listeners print the message:

```text
alice got: tutti is up
bob got: tutti is up
```

Stop a listener with Ctrl-C and announce again: the other one still gets it. Start a third
listener, and it gets every announcement from then on.

## The same in Django

In a Django project, each WebSocket connection is a consumer with its own channel. Configure
the layer in `settings.py`:

```python
CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels_tutti.TuttiLayer",
        "CONFIG": {"hosts": ["unix:///tmp/tutti.sock"]},
    }
}
```

The consumer joins the group when a browser connects:

```python
from channels.generic.websocket import AsyncJsonWebsocketConsumer


class NewsConsumer(AsyncJsonWebsocketConsumer):
    async def connect(self):
        await self.channel_layer.group_add("news", self.channel_name)
        await self.accept()

    async def disconnect(self, code):
        await self.channel_layer.group_discard("news", self.channel_name)

    async def news_update(self, event):
        await self.send_json({"text": event["text"]})
```

Any Django code can announce, for example a view or a management command:

```python
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer

async_to_sync(get_channel_layer().group_send)(
    "news", {"type": "news.update", "text": "tutti is up"}
)
```

Channels calls the consumer method named after `type`, with the dot as an underscore:
`news.update` runs `news_update()`. Every browser on the page gets the text, whichever app
process its socket is on.

## Next

- [Jobs that survive a restart](jobs-that-survive-a-restart.md): keep queued work across
  broker restarts.
- [Deploy](../guides/deploy.md): run the broker under systemd or Docker.
