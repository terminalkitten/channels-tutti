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


def test_receive_on_a_closed_loop_puts_the_message_back(tutti_layer_factory):
    layer, sender = tutti_layer_factory(), tutti_layer_factory()
    channel = layer._wire("worker")
    closed = asyncio.new_event_loop()

    async def start_receive():
        return layer._client.receive(channel)

    future = closed.run_until_complete(start_receive())
    deadline = time.monotonic() + 5
    while not layer.stats()["pending"]:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    closed.close()  # `closed` and `future` stay referenced
    asyncio.run(sender.send("worker", {"type": "m"}))
    deadline = time.monotonic() + 5
    while (message := layer._client.receive_now(channel)) is None:
        assert time.monotonic() < deadline, "the message is stuck on the closed loop"
        time.sleep(0.05)
    assert message == {"type": "m"}
    assert not future.done()


async def test_cancelling_some_receivers_of_a_group_send_loses_nothing(tutti_layer):
    # Cancelling receives around one batched DELIVER must not lose, duplicate or reorder.
    channels = [await tutti_layer.new_channel() for _ in range(300)]
    for channel in channels:
        await tutti_layer.group_add("crowd", channel)
    got: dict[str, list[int]] = {c: [] for c in channels}
    for i in range(3):
        tasks = {c: asyncio.ensure_future(tutti_layer.receive(c)) for c in channels}
        await asyncio.sleep(0)
        await tutti_layer.group_send("crowd", {"type": "m", "i": i})
        for n, channel in enumerate(channels):
            if n % 3 == 0:
                tasks[channel].cancel()
            if n % 50 == 0:
                await asyncio.sleep(0)
        for channel, task in tasks.items():
            with contextlib.suppress(asyncio.CancelledError):
                got[channel].append((await task)["i"])
        for channel in channels:
            if len(got[channel]) == i:
                message = await asyncio.wait_for(tutti_layer.receive(channel), 2)
                got[channel].append(message["i"])
    assert all(seen == [0, 1, 2] for seen in got.values()), got
    leftovers = await asyncio.gather(
        *(asyncio.wait_for(tutti_layer.receive(c), 0.2) for c in channels),
        return_exceptions=True,
    )
    assert all(isinstance(r, asyncio.TimeoutError) for r in leftovers), "nothing delivered twice"
