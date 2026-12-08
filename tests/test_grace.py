"""The broker's grace buffer: a process away for less than `--grace-ms` loses nothing."""

import asyncio
import time

from channels_tutti import TuttiLayer


async def wait_reconnected(layer, connects):
    deadline = time.monotonic() + 3
    while layer.stats()["connects"] == connects:
        assert time.monotonic() < deadline, "didn't reconnect"
        await asyncio.sleep(0.005)


async def test_process_away_briefly_loses_no_messages(tutti_layer_factory):
    # Room for every message in the owner's local queue: it reads them all at the end.
    sender, owner = tutti_layer_factory(capacity=1000), tutti_layer_factory(capacity=1000)
    channel = await owner.new_channel()
    await owner.group_add("room", channel)
    sent = 0
    for _ in range(5):
        connects = owner.stats()["connects"]
        await owner._client._reconnect(hold=0.4)
        for _ in range(20):
            await sender.send(channel, {"type": "m", "i": sent})
            await sender.group_send("room", {"type": "m", "i": sent + 1})
            sent += 2
        await wait_reconnected(owner, connects)

    got = []

    async def receive_all():
        while len(got) < sent:
            got.append((await owner.receive(channel))["i"])

    try:
        await asyncio.wait_for(receive_all(), 5)
    except TimeoutError:
        missing = sorted(set(range(sent)) - set(got))
        raise AssertionError(f"{len(got)}/{sent} received, missing {missing}") from None
    assert got == list(range(sent)), "every message, in order"


async def test_process_away_too_long_misses_messages(start_broker):
    broker = start_broker("--grace-ms", "200")
    sender, owner = TuttiLayer(hosts=[broker.host]), TuttiLayer(hosts=[broker.host])
    channel = await owner.new_channel()
    connects = owner.stats()["connects"]
    await owner._client._reconnect(hold=1.5)
    await sender.send(channel, {"type": "dropped"})  # grace ends before it's back
    await wait_reconnected(owner, connects)
    await sender.send(channel, {"type": "after"})
    assert await asyncio.wait_for(owner.receive(channel), 2) == {"type": "after"}
