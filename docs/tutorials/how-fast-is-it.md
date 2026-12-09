---
title: How fast is it?
description: Push news to 200 WebSockets over two app processes, and measure throughput and latency.
sidebar:
  order: 3
---

Open 200 WebSockets on newsroom, send them news, and measure how fast it arrives: everything
included, from the management command through the broker and uvicorn to the socket.

This tutorial continues the project from [Live news on every page](live-updates.md).

## Stamp each item with its send time

Add a command that sends a run of news items, each stamped with the time it was sent. Create
`news/management/commands/burst.py`:

```python
import time

from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from django.core.management.base import BaseCommand


class Command(BaseCommand):
    help = "Sends news items, each stamped with the time it was sent."

    def add_arguments(self, parser):
        parser.add_argument("count", type=int)
        parser.add_argument("--every", type=float, default=0, help="seconds between items")

    def handle(self, count, every, **options):
        group_send = async_to_sync(get_channel_layer().group_send)
        for i in range(count):
            group_send("news", {"type": "news.update", "text": f"item {i}", "sent": time.time()})
            time.sleep(every)
```

and pass the stamp on to the page, in `news/consumers.py`:

```python
    async def news_update(self, event):
        await self.send_json({"text": event["text"], "sent": event.get("sent")})
```

## The load test

The load test plays 200 browsers, half on each app process. Save it as `loadtest.py` in the
project directory:

```python
import asyncio
import json
import statistics
import sys
import time

import websockets

SOCKETS = int(sys.argv[1])
MESSAGES = int(sys.argv[2])
PORTS = [8000, 8001]


async def listen(i, connected, delays, times):
    url = f"ws://127.0.0.1:{PORTS[i % len(PORTS)]}/ws/news/"
    async with websockets.connect(url) as socket:
        connected.release()
        for _ in range(MESSAGES):
            event = json.loads(await socket.recv())
            now = time.time()
            delays.append(now - event["sent"])
            times.append((event["sent"], now))


async def main():
    connected, delays, times = asyncio.Semaphore(0), [], []
    tasks = [
        asyncio.create_task(listen(i, connected, delays, times)) for i in range(SOCKETS)
    ]
    for _ in range(SOCKETS):
        await connected.acquire()
    print(f"{SOCKETS} sockets open. Now run: uv run python manage.py burst {MESSAGES}")
    await asyncio.gather(*tasks)
    delays.sort()
    total = len(delays)
    elapsed = max(t for _, t in times) - min(s for s, _ in times)
    print(f"received {total:,} of {SOCKETS * MESSAGES:,} messages in {elapsed:.2f} s")
    print(f"throughput: {total / elapsed:,.0f} messages/s")
    print(f"latency: p50 {statistics.median(delays) * 1000:.1f} ms, "
          f"p99 {delays[int(total * 0.99)] * 1000:.1f} ms")


asyncio.run(main())
```

`websockets` came with `uvicorn[standard]`, so there's nothing to install.

## Measure throughput

Start the broker and both app processes as in
[the first tutorial](live-updates.md#run-it). Then open the sockets:

```sh
uv run python loadtest.py 200 100
```

When it says the sockets are open, send 100 items as fast as one process can:

```sh
uv run python manage.py burst 100
```

On an Apple silicon laptop:

```text
received 20,000 of 20,000 messages in 0.51 s
throughput: 39,571 messages/s
latency: p50 235.1 ms, p99 459.9 ms
```

Every one of the 20,000 messages arrives, at almost 40,000 a second. Each `group_send` costs
the command one message to the broker; the broker sends one copy to each app process, and
each app process fans it out to its own sockets.

The latency here is how long a message waits in the burst behind the ones before it: the
sockets get 100 messages at once.

## Measure latency

Send at a steady 50 items a second instead:

```sh
uv run python loadtest.py 200 100
uv run python manage.py burst 100 --every 0.02
```

```text
received 20,000 of 20,000 messages in 2.54 s
throughput: 7,862 messages/s
latency: p50 6.6 ms, p99 16.6 ms
```

From the command to the socket takes about 6 ms, through the broker, an app process and
the WebSocket. Most of it is Python: the broker spends about 0.2 µs on a message.

:::tip
The layer keeps up to `capacity` messages (100 by default, as in channels_redis) per
consumer while it waits for the consumer to handle them. A burst of more than 100 to slow
sockets drops the oldest. Raise `capacity` in `CHANNEL_LAYERS` for bigger bursts.
:::

## With persistence

Restart the broker with `--persist ./tutti-data` and run the burst again: the numbers stay
the same. Messages to connected sockets never touch the disk; only queued messages and group
memberships do.

## Compare with channels_redis

With Redis running, add the Redis layer:

```sh
uv add channels-redis
```

and switch `CHANNEL_LAYERS` in `newsroom/settings.py`:

```python
CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels_redis.core.RedisChannelLayer",
        "CONFIG": {"hosts": ["redis://localhost:6379"]},
    }
}
```

Restart both app processes and run the same tests.
[Benchmarks](../reference/benchmarks.md) has a full comparison with channels_redis and its
pub/sub layer: latency by payload size, throughput across processes, and group fan-out.
