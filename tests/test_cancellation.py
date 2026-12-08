"""Cancelled receives: no leaked requests, no lost messages (plan §7.5)."""

import asyncio
import contextlib
import time

from channels.exceptions import ChannelFull


async def settled(layer, timeout=5.0):
    deadline = time.monotonic() + timeout
    while layer.stats()["pending"]:
        assert time.monotonic() < deadline, layer.stats()
        await asyncio.sleep(0.01)


async def test_ten_thousand_cancelled_receives_leak_nothing(tutti_layer):
    for _ in range(10_000):
        task = asyncio.ensure_future(tutti_layer.receive("worker"))
        await asyncio.sleep(0)
        task.cancel()
    await asyncio.sleep(0)
    await settled(tutti_layer)
    await tutti_layer.send("worker", {"type": "m"})
    assert await asyncio.wait_for(tutti_layer.receive("worker"), 2) == {"type": "m"}


async def test_cancelling_under_load_loses_nothing(tutti_layer_factory):
    sender, receiver = tutti_layer_factory(), tutti_layer_factory()
    n = 2000
    got = []

    async def send_all():
        for i in range(n):
            while True:
                try:
                    await sender.send("worker", {"type": "m", "i": i})
                    break
                except ChannelFull:
                    await asyncio.sleep(0.001)

    async def receive_with_cancels():
        while len(got) < n:
            task = asyncio.ensure_future(receiver.receive("worker"))
            done, _ = await asyncio.wait([task], timeout=0.0005)
            if done:
                got.append(task.result()["i"])
                continue
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                got.append((await task)["i"])  # it may have completed meanwhile

    try:
        await asyncio.wait_for(asyncio.gather(send_all(), receive_with_cancels()), 30)
    except TimeoutError:
        missing = sorted(set(range(n)) - set(got))
        raise AssertionError(
            f"{len(got)} received, missing {missing[:20]}, {receiver.stats()}"
        ) from None
    assert sorted(got) == list(range(n)), "every message exactly once"
    await settled(receiver)


async def test_cancelled_local_receive_keeps_the_message(tutti_layer):
    channel = await tutti_layer.new_channel()
    for _ in range(1000):
        task = asyncio.ensure_future(tutti_layer.receive(channel))
        await asyncio.sleep(0)
        task.cancel()
    await tutti_layer.send(channel, {"type": "m"})
    assert await asyncio.wait_for(tutti_layer.receive(channel), 2) == {"type": "m"}
