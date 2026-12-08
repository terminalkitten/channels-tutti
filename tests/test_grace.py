import asyncio
import time

from channels_tutti import TuttiLayer


async def wait_reconnected(layer, connects):
    deadline = time.monotonic() + 3
    while layer.stats()["connects"] == connects:
        assert time.monotonic() < deadline, "didn't reconnect"
        await asyncio.sleep(0.005)


async def test_process_away_briefly_loses_no_messages(tutti_layer_factory):
    sender, owner = tutti_layer_factory(capacity=1000), tutti_layer_factory(capacity=1000)
    channel = await owner.new_channel()
    await owner.group_add("room", channel)
    sent = 0
    for _ in range(5):
        start = sent
        connects = owner.stats()["connects"]
        await owner._client._reconnect(hold=0.4)
        for _ in range(20):
            await sender.send(channel, {"type": "m", "i": sent})
            await sender.group_send("room", {"type": "m", "i": sent + 1})
            sent += 2
        await wait_reconnected(owner, connects)
        # Before the next drop: replayed messages still in the socket would die with it,
        # as on any network failure.
        got = []

        async def receive_round(got=got, n=sent - start):
            while len(got) < n:
                got.append((await owner.receive(channel))["i"])

        try:
            await asyncio.wait_for(receive_round(), 5)
        except TimeoutError:
            missing = sorted(set(range(start, sent)) - set(got))
            raise AssertionError(f"missing {missing}") from None
        assert got == list(range(start, sent)), "every message, in order"


async def test_process_away_too_long_misses_messages(start_broker):
    broker = start_broker("--grace-ms", "200")
    sender, owner = TuttiLayer(hosts=[broker.host]), TuttiLayer(hosts=[broker.host])
    channel = await owner.new_channel()
    connects = owner.stats()["connects"]
    await owner._client._reconnect(hold=1.5)
    await sender.send(channel, {"type": "dropped"})
    await wait_reconnected(owner, connects)
    await sender.send(channel, {"type": "after"})
    assert await asyncio.wait_for(owner.receive(channel), 2) == {"type": "after"}
