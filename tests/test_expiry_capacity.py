"""Expiry and capacity: Tutti's broker-side settings and its local queues."""

import asyncio
import time

import pytest
from channels.exceptions import ChannelFull


async def wait_delivered(layer, n):
    deadline = time.monotonic() + 2
    while layer.stats()["delivered"] < n:
        assert time.monotonic() < deadline, layer.stats()
        await asyncio.sleep(0.01)


async def test_full_local_queue_drops_the_oldest(tutti_layer_factory):
    """Deviation #1: no ChannelFull for another process's specific channel."""
    sender, owner = tutti_layer_factory(capacity=3), tutti_layer_factory(capacity=3)
    channel = await owner.new_channel()
    for i in range(5):
        await sender.send(channel, {"type": "m", "i": i})
    await wait_delivered(owner, 5)
    assert [(await owner.receive(channel))["i"] for _ in range(3)] == [2, 3, 4]
    assert owner.stats()["local_dropped"] == 2


async def test_channel_capacity_globs(tutti_layer_factory):
    layer = tutti_layer_factory(channel_capacity={"tight.*": 1})
    await layer.send("tight.a", {"type": "m"})
    with pytest.raises(ChannelFull):
        await layer.send("tight.a", {"type": "m"})
    for _ in range(5):
        await layer.send("loose", {"type": "m"})


async def test_group_membership_expires(tutti_layer_factory):
    layer = tutti_layer_factory(group_expiry=1)
    await layer.group_add("room", "worker")
    await asyncio.sleep(2.1)  # expiry rounds up to the next whole second
    await layer.group_send("room", {"type": "m"})
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(layer.receive("worker"), 0.3)


async def test_specific_channel_messages_expire(tutti_layer_factory):
    sender, owner = tutti_layer_factory(), tutti_layer_factory(expiry=1)
    channel = await owner.new_channel()
    await sender.send(channel, {"type": "old"})
    await wait_delivered(owner, 1)
    await asyncio.sleep(2.1)
    await sender.send(channel, {"type": "new"})
    assert await owner.receive(channel) == {"type": "new"}
