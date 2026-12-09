---
title: How fast is it?
description: Measure round-trip latency and throughput on your own machine, with and without persistence.
sidebar:
  order: 3
---

One script measures two numbers: how long a message takes to go out and come back, and how
many messages one sender gets through a second. Run it on your machine, then turn on
persistence and run it again.

## Before you start

Set up a directory as in [Live updates](live-updates.md#before-you-start).

## The script

Save this as `speed.py`:

```python
import asyncio
import statistics
import time

from channels_tutti import TuttiLayer

ROUND_TRIPS = 10_000
MESSAGES = 100_000


def make_layer():
    return TuttiLayer(hosts=["unix:///tmp/tutti.sock"])


async def latency() -> None:
    ping, pong = make_layer(), make_layer()
    ping_channel, pong_channel = await ping.new_channel(), await pong.new_channel()

    async def echo() -> None:
        while True:
            message = await pong.receive(pong_channel)
            await pong.send(ping_channel, message)

    echoer = asyncio.create_task(echo())
    times = []
    for i in range(ROUND_TRIPS):
        start = time.perf_counter()
        await ping.send(pong_channel, {"type": "ping", "i": i})
        await ping.receive(ping_channel)
        times.append(time.perf_counter() - start)
    echoer.cancel()
    times.sort()
    p50 = statistics.median(times) * 1e6
    p99 = times[int(len(times) * 0.99)] * 1e6
    print(f"round trip: p50 {p50:.0f} µs, p99 {p99:.0f} µs")
    await ping.close()
    await pong.close()


async def throughput() -> None:
    sender, receiver = make_layer(), make_layer()

    async def receive_all() -> None:
        for _ in range(MESSAGES):
            await receiver.receive("speed")

    start = time.perf_counter()
    receiving = asyncio.create_task(receive_all())
    for i in range(MESSAGES):
        await sender.send("speed", {"type": "speed", "i": i})
    await receiving
    elapsed = time.perf_counter() - start
    print(f"throughput: {MESSAGES / elapsed:,.0f} messages/s")
    await sender.close()
    await receiver.close()


asyncio.run(latency())
asyncio.run(throughput())
```

Each layer is its own connection to the broker, as two app processes would have. A round
trip is two messages: ping to the echo, and back.

## Run it

Start the broker. Normal channels hold 100 messages by default; `--capacity` raises it for
the `speed` channel, so the sender never has to wait for the receiver:

```sh
tutti-broker --listen unix:///tmp/tutti.sock --capacity "asgi.speed=100000"
```

In a second terminal:

```sh
python speed.py
```

On an Apple silicon laptop:

```text
round trip: p50 119 µs, p99 216 µs
throughput: 16,113 messages/s
```

The broker itself spends about 0.2 µs on a message. The rest is Python, msgpack and the
socket, so a faster machine or more processes get more through.

## Turn on persistence

Stop the broker and start it with a data directory:

```sh
tutti-broker --listen unix:///tmp/tutti.sock --capacity "asgi.speed=100000" --persist ./tutti-data
```

Run `python speed.py` again. On the same laptop:

```text
round trip: p50 119 µs, p99 220 µs
throughput: 15,442 messages/s
```

The numbers barely move. The broker writes to disk from a separate thread, once a
millisecond at most, and a message received before that write is never written at all.
After 100,000 messages, `du -sh tutti-data` shows under 1 MB.

:::note
`--persist` is unreleased: it comes with the next release.
:::

## Compare with channels_redis

With Redis running and `channels-redis` installed, change `make_layer()`:

```python
from channels_redis.core import RedisChannelLayer


def make_layer():
    return RedisChannelLayer(hosts=["redis://localhost:6379"], capacity=100_000)
```

and run the script again. [Benchmarks](../reference/benchmarks.md) has a full comparison with
channels_redis and its pub/sub layer: latency by payload size, throughput across processes,
and group fan-out.
