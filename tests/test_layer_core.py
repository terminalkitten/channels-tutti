import asyncio
import gc
import time
import weakref

import pytest
from channels.exceptions import ChannelFull

from channels_tutti import TuttiLayer


async def test_new_channel_routes_under_any_prefix(tutti_layer_factory):
    sender, owner = tutti_layer_factory(), tutti_layer_factory()
    names = [
        await owner.new_channel(),
        await owner.new_channel("worker"),
        await owner.new_channel("a.b"),
    ]
    assert names[0].startswith("specific.")
    assert len({name.split("!")[0].rsplit(".", 1)[1] for name in names}) == 1, "one token"
    for i, name in enumerate(names):
        await sender.send(name, {"type": "m", "i": i})
    for i, name in enumerate(names):
        assert await owner.receive(name) == {"type": "m", "i": i}


async def test_receive_on_another_process_channel_is_refused(tutti_layer_factory):
    a, b = tutti_layer_factory(), tutti_layer_factory()
    with pytest.raises(AssertionError, match="Wrong client prefix"):
        await a.receive(await b.new_channel())


async def test_message_types_round_trip(tutti_layer):
    message = {
        "type": "types",
        "none": None,
        "bool": True,
        "int": -(2**62),
        "float": 1.5,
        "str": "héllo",
        "bytes": b"\x00\xff",
        "list": [1, [2, {"three": 3}]],
        "tuple": (1, 2),
        "nested": {"a": {"b": [None, b"x"]}},
    }
    channel = await tutti_layer.new_channel()
    await tutti_layer.send(channel, message)
    got = await tutti_layer.receive(channel)
    assert got == {**message, "tuple": [1, 2]}, "tuples come back as lists, as with msgpack"


@pytest.mark.parametrize(
    ("value", "error"),
    [
        (object(), TypeError),
        ({1, 2}, TypeError),
        (2**64, OverflowError),
        (-(2**63) - 1, OverflowError),
    ],
)
async def test_unserializable_messages_raise_like_msgpack(tutti_layer, value, error):
    with pytest.raises(error):
        await tutti_layer.send("worker", {"type": "bad", "value": value})


async def test_buffers_and_integer_edges_round_trip(tutti_layer):
    message = {
        "type": "edges",
        "bytearray": bytearray(b"ba"),
        "memoryview": memoryview(b"mv"),
        "min": -(2**63),
        "max": 2**64 - 1,
        "bytes_key": {b"k": 1},
    }
    await tutti_layer.send("worker", message)
    got = await tutti_layer.receive("worker")
    assert got == {**message, "bytearray": b"ba", "memoryview": b"mv"}


async def test_non_string_map_keys_fail_on_receive_like_msgpack(tutti_layer):
    await tutti_layer.send("worker", {"type": "x", "ints": {1: "one"}})
    with pytest.raises(ValueError, match="strict_map_key"):
        await tutti_layer.receive("worker")


async def test_undecodable_queued_message_fails_its_receive_only(tutti_layer_factory):
    # Already queued for a specific channel: receive takes it without a future.
    sender, owner = tutti_layer_factory(), tutti_layer_factory()
    channel = await owner.new_channel()
    await sender.send(channel, {"type": "x", "ints": {1: "one"}})
    await sender.send(channel, {"type": "ok"})
    deadline = time.monotonic() + 2
    while owner.stats()["delivered"] < 2:
        assert time.monotonic() < deadline, owner.stats()
        await asyncio.sleep(0.01)
    with pytest.raises(ValueError, match="strict_map_key"):
        await owner.receive(channel)
    assert await owner.receive(channel) == {"type": "ok"}


async def test_non_dict_messages_are_refused(tutti_layer):
    with pytest.raises(AssertionError):
        await tutti_layer.send("worker", ["not", "a", "dict"])


async def test_reserved_message_key_is_refused(tutti_layer):
    with pytest.raises(AssertionError):
        await tutti_layer.send("worker", {"type": "x", "__asgi_channel__": "worker"})


async def test_invalid_names_raise_type_error(tutti_layer):
    for _ in range(2):  # a failed check isn't cached
        with pytest.raises(TypeError, match="Channel name must be"):
            await tutti_layer.send("bad name", {"type": "x"})
    with pytest.raises(TypeError):
        await tutti_layer.send(["not", "a", "str"], {"type": "x"})
    with pytest.raises(TypeError):
        await tutti_layer.group_add("bad!group", "worker")


async def test_long_names_fit_with_the_prefix(tutti_layer):
    name = "x" * 99  # the longest name Channels allows; "asgi." makes it 104 on the wire
    await tutti_layer.send(name, {"type": "long"})
    assert await tutti_layer.receive(name) == {"type": "long"}


async def test_prefix_separates_projects(tutti_layer_factory, start_broker):
    broker = start_broker()
    one = TuttiLayer(hosts=[broker.host], prefix="one")
    two = TuttiLayer(hosts=[broker.host], prefix="two")
    await one.send("worker", {"type": "for-one"})
    await two.send("worker", {"type": "for-two"})
    assert await two.receive("worker") == {"type": "for-two"}
    assert await one.receive("worker") == {"type": "for-one"}


async def test_channel_full_on_normal_channels(tutti_layer_factory):
    layer = tutti_layer_factory(capacity=2)
    await layer.send("worker", {"type": "1"})
    await layer.send("worker", {"type": "2"})
    with pytest.raises(ChannelFull):
        await layer.send("worker", {"type": "3"})


async def test_close_reconnects_with_a_new_process_key(tutti_layer):
    before = tutti_layer.stats()["proc_key"]
    await tutti_layer.close()
    after = tutti_layer.stats()["proc_key"]
    assert before != after
    channel = await tutti_layer.new_channel()
    await tutti_layer.send(channel, {"type": "again"})
    assert await tutti_layer.receive(channel) == {"type": "again"}


async def test_close_pools_keeps_the_connection(tutti_layer):
    channel = await tutti_layer.new_channel()
    await tutti_layer.send(channel, {"type": "kept"})
    await tutti_layer.close_pools()
    assert await tutti_layer.receive(channel) == {"type": "kept"}


async def test_unreachable_broker_raises_connection_error(tmp_path):
    layer = TuttiLayer(hosts=[f"unix://{tmp_path}/missing.sock"], connect_timeout=0.5)
    with pytest.raises(ConnectionError):
        await layer.send("worker", {"type": "x"})


async def test_stats_and_str(tutti_layer):
    channel = await tutti_layer.new_channel()
    await tutti_layer.send(channel, {"type": "x"})
    await tutti_layer.receive(channel)
    stats = tutti_layer.stats()
    assert stats["delivered"] == 1
    assert stats["pending"] == 0
    assert stats["proc_key"].endswith("!")
    assert str(tutti_layer).startswith("TuttiLayer(hosts=['unix://")


@pytest.mark.parametrize("expiry", [0, 2**32 / 1000])
def test_out_of_range_expiry_fails_at_construction(expiry):
    with pytest.raises(ValueError, match="expiry must be between"):
        TuttiLayer(hosts=["unix:///nonexistent"], expiry=expiry)


def test_empty_channel_capacity_is_not_reported_as_a_broker_override(caplog):
    TuttiLayer(hosts=["unix:///nonexistent"], channel_capacity={})
    assert "enforced by the Tutti broker" not in caplog.text


def test_name_cache_does_not_keep_the_layer_alive():
    layer = TuttiLayer(hosts=["unix:///nonexistent"])
    layer.require_valid_channel_name("worker")
    ref = weakref.ref(layer)
    del layer
    gc.disable()
    try:
        assert ref() is None
    finally:
        gc.enable()
