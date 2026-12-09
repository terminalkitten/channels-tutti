---
title: Jobs that survive a restart
description: Queue work for a background worker, restart the broker, and lose nothing.
sidebar:
  order: 2
---

A shop sends each invoice in the background: the checkout view queues a job, and a worker
sends the email. If the broker restarts between the two, during a deploy for example, the
queued jobs are lost by default. With `--persist`, they wait for the worker.

:::note
`--persist` is unreleased: it comes with the next release.
:::

## Before you start

Set up a directory as in [Live updates](live-updates.md#before-you-start).

## Queue some jobs

Save this as `enqueue.py`:

```python
import asyncio

from channels_tutti import TuttiLayer


async def main() -> None:
    layer = TuttiLayer(hosts=["unix:///tmp/tutti.sock"], expiry=3600)
    for invoice in range(1, 6):
        await layer.send("invoices", {"type": "invoice.send", "invoice": invoice})
        print(f"queued invoice {invoice}")
    await layer.close()


asyncio.run(main())
```

`invoices` is a normal channel: the broker holds its messages until a process receives them.
`expiry=3600` keeps each job for an hour instead of the default 60 seconds.

Save the worker as `worker.py`:

```python
import asyncio

from channels_tutti import TuttiLayer


async def main() -> None:
    layer = TuttiLayer(hosts=["unix:///tmp/tutti.sock"], expiry=3600)
    print("worker started")
    while True:
        message = await layer.receive("invoices")
        print(f"sending invoice {message['invoice']}")


asyncio.run(main())
```

## Without persistence: the jobs are lost

:::steps
1. Start the broker: `tutti-broker --listen unix:///tmp/tutti.sock`
2. Queue the jobs: `python enqueue.py`
3. Stop the broker with Ctrl-C and start it again, as a deploy would.
4. Start the worker: `python worker.py`
:::

The worker prints `worker started` and nothing else. The five invoices were only in the
broker's memory.

## With persistence: the jobs wait

Repeat the steps, but start the broker with a data directory:

```sh
tutti-broker --listen unix:///tmp/tutti.sock --persist ./tutti-data
```

After the restart, the broker logs what it restored:

```text
INFO persist: restored dir=./tutti-data messages=5 memberships=0 grace_buffers=0
```

And the worker sends every invoice, in order:

```text
worker started
sending invoice 1
sending invoice 2
sending invoice 3
sending invoice 4
sending invoice 5
```

Try it with `kill -9` instead of Ctrl-C: a crashed broker loses at most the last
millisecond.

## The same in Django

The worker is a consumer, and `runworker` runs it. In `invoices/consumers.py`:

```python
from channels.consumer import SyncConsumer


class InvoiceConsumer(SyncConsumer):
    def invoice_send(self, message):
        send_invoice_email(message["invoice"])
```

Route the `invoices` channel to it in `asgi.py`:

```python
from channels.routing import ChannelNameRouter, ProtocolTypeRouter

from invoices.consumers import InvoiceConsumer

application = ProtocolTypeRouter({
    "http": django_asgi_app,
    "channel": ChannelNameRouter({"invoices": InvoiceConsumer.as_asgi()}),
})
```

The checkout view queues the job:

```python
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer


def checkout(request):
    order = ...
    async_to_sync(get_channel_layer().send)(
        "invoices", {"type": "invoice.send", "invoice": order.id}
    )
```

Set `expiry` in `CHANNEL_LAYERS` to how long a job may wait, and run the worker next to the
app:

```sh
python manage.py runworker invoices
```

## What persistence covers

- A broker restart or crash: queued jobs, group memberships and the messages kept for
  reconnecting processes survive.
- Not a worker crash: a job the worker already received is gone from the broker. Make the job
  safe to run again, or record that it's done, if that matters.
- A power loss loses at most about the last second.

For running the broker with a data directory under systemd or Docker, see
[Deploy](../guides/deploy.md#persistence).
