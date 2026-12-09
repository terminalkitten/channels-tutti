import asyncio
import time

import pytest

from channels_tutti import TuttiLayer


@pytest.fixture
def broker(start_broker):
    return start_broker()


def layer_on(broker, **kwargs) -> TuttiLayer:
    return TuttiLayer(hosts=[broker.host], **kwargs)


async def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out"
        await asyncio.sleep(0.01)


async def reconnected(*layers, connects=2):
    for layer in layers:
        await wait_for(lambda layer=layer: layer.stats()["connects"] >= connects)


async def step(label, awaitable, timeout=4.0):
    try:
        return await asyncio.wait_for(awaitable, timeout)
    except TimeoutError:
        raise AssertionError(f"stuck at {label}") from None


@pytest.mark.parametrize("hard", [False, True], ids=["sigterm", "sigkill"])
async def test_requests_work_after_a_restart(broker, hard):
    sender, owner = layer_on(broker), layer_on(broker)
    channel = await owner.new_channel()
    await step("send", sender.send(channel, {"type": "before"}))
    assert await step("receive", owner.receive(channel)) == {"type": "before"}

    broker.restart(hard=hard)
    await reconnected(sender, owner)

    await step("send specific", sender.send(channel, {"type": "after"}))
    got = await step(f"receive specific {owner.stats()}", owner.receive(channel))
    assert got == {"type": "after"}, "same channel name still routes"
    await step("send normal", sender.send("worker", {"type": "normal"}))
    assert await step("receive normal", owner.receive("worker")) == {"type": "normal"}


async def test_requests_wait_for_the_broker_to_come_back(broker):
    layer = layer_on(broker, connect_timeout=5)
    broker.kill()
    loop = asyncio.get_running_loop()
    loop.call_later(0.3, broker.start)
    await layer.send("worker", {"type": "m"})
    assert await layer.receive("worker") == {"type": "m"}


async def test_requests_fail_when_the_broker_stays_down(broker):
    layer = layer_on(broker, connect_timeout=0.3)
    await layer.send("worker", {"type": "m"})
    broker.kill()
    await asyncio.sleep(0.1)
    with pytest.raises(ConnectionError, match="can't reach the broker"):
        await layer.send("worker", {"type": "m"})
    broker.start()
    await reconnected(layer)
    await layer.send("worker", {"type": "m"})


async def test_waiting_receive_survives_a_restart(broker):
    sender, receiver = layer_on(broker), layer_on(broker)
    await receiver.send("warmup", {"type": "m"})
    waiting = asyncio.create_task(receiver.receive("worker"))
    await wait_for(lambda: receiver.stats()["pending"] == 1)
    broker.restart()
    await reconnected(receiver)
    await wait_for(lambda: receiver.stats()["pending"] == 1)
    await sender.send("worker", {"type": "m"})
    assert await asyncio.wait_for(waiting, 5) == {"type": "m"}


async def test_groups_are_re_added_after_a_restart(broker):
    sender, member = layer_on(broker), layer_on(broker)
    channel = await member.new_channel()
    await member.group_add("room", channel)
    await member.group_add("gone", channel)
    await member.group_discard("gone", channel)

    broker.restart()
    await reconnected(member)

    async def delivered():
        await sender.group_send("room", {"type": "m"})
        return await asyncio.wait_for(member.receive(channel), 0.2)

    deadline = time.monotonic() + 5
    while True:
        try:
            assert await delivered() == {"type": "m"}
            break
        except TimeoutError:
            assert time.monotonic() < deadline
    await sender.group_send("gone", {"type": "m"})
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(member.receive(channel), 0.3)


async def test_message_over_max_frame_length_fails_alone(tutti_layer):
    channel = await tutti_layer.new_channel()
    with pytest.raises(ConnectionError, match="max_frame_length"):
        await tutti_layer.send(channel, {"type": "big", "data": b"x" * (2 << 20)})
    await tutti_layer.send(channel, {"type": "small"})
    assert await tutti_layer.receive(channel) == {"type": "small"}
    assert tutti_layer.stats()["connects"] == 1, "the connection stayed up"


@pytest.mark.parametrize("hard", [False, True], ids=["sigterm", "sigkill"])
async def test_persist_keeps_queues_and_groups_across_a_restart(start_broker, tmp_path, hard):
    broker = start_broker("--persist", str(tmp_path / "data"))
    layer = layer_on(broker)
    await layer.send("worker", {"type": "first"})
    await layer.send("worker", {"type": "second"})
    assert await step("receive", layer.receive("worker")) == {"type": "first"}
    await layer.group_add("jobs", "jobs-worker")
    if hard:
        await asyncio.sleep(0.05)  # the log is written within ~1 ms, and SIGKILL keeps it

    broker.restart(hard=hard)
    await reconnected(layer)

    assert await step("receive kept", layer.receive("worker")) == {"type": "second"}
    await layer.group_send("jobs", {"type": "job"})
    assert await step("receive group", layer.receive("jobs-worker")) == {"type": "job"}
