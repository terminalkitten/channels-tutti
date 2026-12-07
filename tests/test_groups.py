"""Group behaviour beyond the reference suite: fan-out across and within processes."""

import asyncio

import pytest


async def nothing_on(layer, channel, timeout=0.3):
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(layer.receive(channel), timeout)


async def test_fan_out_reaches_each_member_once(tutti_layer_factory):
    a, b = tutti_layer_factory(), tutti_layer_factory()
    members = [
        (a, await a.new_channel()),
        (a, await a.new_channel()),
        (b, await b.new_channel()),
        (a, "worker"),
    ]
    for _, channel in members:
        await a.group_add("room", channel)
    await b.group_send("room", {"type": "m", "n": 1})
    for layer, channel in members:
        assert await asyncio.wait_for(layer.receive(channel), 2) == {"type": "m", "n": 1}
    for layer, channel in members:
        await nothing_on(layer, channel, 0.1)


async def test_adding_twice_delivers_once(tutti_layer):
    channel = await tutti_layer.new_channel()
    await tutti_layer.group_add("room", channel)
    await tutti_layer.group_add("room", channel)
    await tutti_layer.group_send("room", {"type": "m"})
    assert await tutti_layer.receive(channel) == {"type": "m"}
    await nothing_on(tutti_layer, channel)


async def test_discard_stops_delivery_and_tolerates_unknown_members(tutti_layer):
    kept, dropped = await tutti_layer.new_channel(), await tutti_layer.new_channel()
    await tutti_layer.group_add("room", kept)
    await tutti_layer.group_add("room", dropped)
    await tutti_layer.group_discard("room", dropped)
    await tutti_layer.group_discard("room", dropped)
    await tutti_layer.group_discard("nobody", "worker")
    await tutti_layer.group_send("room", {"type": "m"})
    assert await tutti_layer.receive(kept) == {"type": "m"}
    await nothing_on(tutti_layer, dropped)


async def test_send_to_an_empty_group_is_fine(tutti_layer):
    await tutti_layer.group_send("empty", {"type": "m"})


async def test_groups_are_per_prefix(tutti_layer_factory):
    one, two = tutti_layer_factory(prefix="one"), tutti_layer_factory(prefix="two")
    channel = await one.new_channel()
    await one.group_add("room", channel)
    await two.group_send("room", {"type": "m"})
    await nothing_on(one, channel)
