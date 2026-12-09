---
title: Newsletters that survive a restart
description: Queue emails for a background worker, restart the broker, and lose nothing with --persist.
sidebar:
  order: 2
---

newsroom sends a weekly newsletter. A management command queues one email per subscriber, and
a background worker sends them. If the broker restarts in between, during a deploy for
example, the queued emails are lost by default. With `--persist`, they wait for the worker.

This tutorial continues the project from [Live news on every page](live-updates.md).

## Write the worker

A worker is a consumer that reads from a named channel instead of a WebSocket. Create
`news/workers.py`:

```python
from channels.consumer import SyncConsumer


class NewsletterConsumer(SyncConsumer):
    def newsletter_send(self, message):
        print(f"sending the newsletter to {message['to']}", flush=True)
```

A real worker would call `send_mail()` here.

Route the channel `newsletter` to it in `newsroom/asgi.py`:

```python
from channels.routing import ChannelNameRouter, ProtocolTypeRouter, URLRouter
from django.urls import path

from news.consumers import NewsConsumer
from news.workers import NewsletterConsumer

application = ProtocolTypeRouter(
    {
        "http": django_asgi_app,
        "websocket": URLRouter([path("ws/news/", NewsConsumer.as_asgi())]),
        "channel": ChannelNameRouter({"newsletter": NewsletterConsumer.as_asgi()}),
    }
)
```

## Queue the newsletter

Create `news/management/commands/newsletter.py`:

```python
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from django.core.management.base import BaseCommand

SUBSCRIBERS = ["ada@example.com", "grace@example.com", "linus@example.com"]


class Command(BaseCommand):
    help = "Queues this week's newsletter for every subscriber."

    def handle(self, **options):
        send = async_to_sync(get_channel_layer().send)
        for to in SUBSCRIBERS:
            send("newsletter", {"type": "newsletter.send", "to": to})
            self.stdout.write(f"queued the newsletter for {to}")
```

`newsletter` is a normal channel: the broker holds its messages until a worker takes them.

Messages expire after 60 seconds by default. A queued email may wait longer, so raise
`expiry` in `newsroom/settings.py`:

```python
"CONFIG": {"hosts": ["unix:///tmp/tutti.sock"], "expiry": 3600},
```

## Without persistence: the emails are lost

:::steps
1. Start the broker: `uv run tutti-broker --listen unix:///tmp/tutti.sock`
2. Queue the newsletter: `uv run python manage.py newsletter`
3. Stop the broker with Ctrl-C and start it again, as a deploy would.
4. Start the worker: `uv run python manage.py runworker newsletter`
:::

The worker prints `Running worker for channels ['newsletter']` and nothing else. The three
emails were only in the broker's memory.

## With persistence: the emails wait

Stop the worker, and repeat the steps with a data directory for the broker:

```sh
uv run tutti-broker --listen unix:///tmp/tutti.sock --persist ./tutti-data
```

After the restart, the broker logs what it restored:

```text
INFO tutti_broker::state: persist: restored dir=./tutti-data messages=3 memberships=0 grace_buffers=0
```

and the worker sends every email, in order:

```text
Running worker for channels ['newsletter']
sending the newsletter to ada@example.com
sending the newsletter to grace@example.com
sending the newsletter to linus@example.com
```

The worker may also print a `UserWarning` from asgiref about a "non-async-marked callable".
It comes from Channels' `SyncConsumer` and is harmless.

Try `kill -9` on the broker instead of Ctrl-C: a crashed broker loses at most the last
millisecond.

## What persistence covers

- **A broker restart or crash:** queued messages, group memberships and the messages kept
  for reconnecting processes all survive. The pages from the first tutorial stay in their
  group too.
- **A power loss:** at most about the last second is lost.
- **Not a worker crash:** an email the worker already took is gone from the broker. If that
  matters, record what was sent, so a job can safely run again.

To run the broker with a data directory under systemd or Docker, see
[Deploy](../guides/deploy.md#persistence).
