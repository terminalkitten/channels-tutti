from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from typing import Any
from unittest.mock import ANY

import pytest
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from channels.testing import WebsocketCommunicator
from channels.worker import Worker
from django.core.management import call_command

from chat.consumers import DEMO_CHANNELS, ECHO_EXTRAS, WORKER_CHANNEL, to_json, type_names
from conftest import Broker
from testproject.asgi import application


@pytest.fixture(params=["tutti", "inmemory"])
def layer(
    request: pytest.FixtureRequest, settings: Any, start_broker: Callable[..., Broker]
) -> Iterator[Any]:
    """Points CHANNEL_LAYERS at a fresh layer; channels resets its layers on setting_changed."""
    if request.param == "tutti":
        config = {
            "BACKEND": "channels_tutti.TuttiLayer",
            "CONFIG": {"hosts": [start_broker().host]},
        }
    else:
        # Its group_send drops messages for a full channel; 100 is too few for the streams.
        config = {"BACKEND": "channels.layers.InMemoryChannelLayer", "CONFIG": {"capacity": 1000}}
    settings.CHANNEL_LAYERS = {"default": config}
    channel_layer = get_channel_layer()
    yield channel_layer
    if request.param == "tutti":
        async_to_sync(channel_layer.close)()


async def connect(path: str) -> WebsocketCommunicator:
    communicator = WebsocketCommunicator(application, path)
    connected, _ = await communicator.connect()
    assert connected, path
    return communicator


async def disconnect(*communicators: WebsocketCommunicator) -> None:
    for communicator in communicators:
        await communicator.disconnect()


async def test_chat_group_fan_out(layer: Any) -> None:
    alice = await connect("/ws/chat/lobby/")
    bob = await connect("/ws/chat/lobby/")
    elsewhere = await connect("/ws/chat/other/")

    await alice.send_to(text_data="hi")
    assert await alice.receive_json_from() == {"text": "hi"}
    assert await bob.receive_json_from() == {"text": "hi"}

    await bob.send_to(text_data="hello")
    assert await alice.receive_json_from() == {"text": "hello"}
    assert await bob.receive_json_from() == {"text": "hello"}
    assert await elsewhere.receive_nothing()

    await disconnect(alice, bob, elsewhere)


async def test_chat_group_discard_on_disconnect(layer: Any) -> None:
    alice = await connect("/ws/chat/lobby/")
    bob = await connect("/ws/chat/lobby/")
    await bob.disconnect()

    await alice.send_to(text_data="anyone?")
    assert await alice.receive_json_from() == {"text": "anyone?"}
    assert await alice.receive_nothing()
    await alice.disconnect()


async def test_sync_chat(layer: Any) -> None:
    sync_a = await connect("/ws/sync-chat/lobby/")
    sync_b = await connect("/ws/sync-chat/lobby/")
    async_c = await connect("/ws/chat/lobby/")

    await sync_a.send_to(text_data="from sync")
    for client in (sync_a, sync_b, async_c):
        assert await client.receive_json_from() == {"text": "from sync"}

    await async_c.send_to(text_data="from async")
    for client in (sync_a, sync_b, async_c):
        assert await client.receive_json_from() == {"text": "from async"}

    await disconnect(sync_a, sync_b, async_c)


async def test_json_echo_type_round_trip(layer: Any) -> None:
    echo = await connect("/ws/echo/")
    payload = {"n": 1, "f": 2.25, "s": "ü", "l": [1, [2, None]], "d": {"x": {}}, "none": None}

    await echo.send_json_to(payload)
    reply = await echo.receive_json_from()

    assert reply["payload"] == payload
    assert reply["extras"] == to_json(ECHO_EXTRAS)
    assert reply["types"] == type_names({"payload": payload, "extras": ECHO_EXTRAS})
    assert reply["types"]["extras"]["bytes"] == "bytes"
    assert reply["types"]["extras"]["big_int"] == "int"
    assert reply["types"]["extras"]["float"] == "float"
    await echo.disconnect()


async def test_stream_ordering(layer: Any) -> None:
    count = 200
    viewers = [await connect("/ws/stream/llm/") for _ in range(3)]

    await viewers[0].send_json_to({"count": count})

    for viewer in viewers:
        seqs = [(await viewer.receive_json_from())["seq"] for _ in range(count)]
        assert seqs == list(range(count))
        assert await viewer.receive_json_from() == {"done": count}
    await disconnect(*viewers)


async def receive_until(communicator: WebsocketCommunicator, key: str) -> list[dict]:
    """Messages up to and including the first one with ``key``."""
    received = [await communicator.receive_json_from()]
    while key not in received[-1]:
        received.append(await communicator.receive_json_from())
    return received


async def test_demo_traffic_reaches_channel_members(layer: Any) -> None:
    bots = await connect("/ws/demo/lobby/")
    member = await connect("/ws/demo/dev,ops/")
    src = (await bots.receive_json_from())["hello"]["src"]
    await member.receive_json_from()

    await bots.send_json_to({"traffic": 200})
    *_, report = await receive_until(bots, "report")
    await bots.send_json_to({"traffic": 0})
    report = report["report"]
    events = [await member.receive_json_from() for _ in range(5)]
    assert {e["channel"] for e in events} <= {"dev", "ops"}
    assert {(e["src"], e["epoch"]) for e in events} == {(src, report["epoch"])}
    assert {e["kind"] for e in events} <= {"msg", "react", "typing"}
    assert set(report["sent"]) <= set(DEMO_CHANNELS)
    await disconnect(bots, member)


async def test_demo_burst_done_report(layer: Any) -> None:
    bots = await connect("/ws/demo/lobby/")
    member = await connect("/ws/demo/dev,ops,memes/")
    await bots.receive_json_from()
    await member.receive_json_from()

    await bots.send_json_to({"burst": 150})
    *events, done = await receive_until(bots, "done")
    done = done["done"]
    assert sum(done["sent"].values()) == 150
    assert done["elapsed"] >= 0
    events += [
        await bots.receive_json_from() for _ in range(done["sent"].get("lobby", 0) - len(events))
    ]
    assert {e["epoch"] for e in events} == {done["epoch"]}
    assert await bots.receive_nothing()
    expected = sum(done["sent"].get(name, 0) for name in ("dev", "ops", "memes"))
    received = [await member.receive_json_from() for _ in range(expected)]
    assert {e["epoch"] for e in received} == {done["epoch"]}
    assert await member.receive_nothing()
    await disconnect(bots, member)


async def test_demo_post_and_view(layer: Any) -> None:
    alice = await connect("/ws/demo/lobby/")
    bob = await connect("/ws/demo/lobby/")
    await alice.receive_json_from()
    await bob.receive_json_from()

    post = {"channel": "lobby", "user": "Guest 7", "text": "hi all"}
    await alice.send_json_to({"post": post})
    assert await bob.receive_json_from() == {
        "type": "demo.event",
        "kind": "msg",
        "sent": ANY,
        "src": "",
        **post,
    }
    await alice.receive_json_from()

    await bob.send_json_to({"view": "dev"})
    assert await bob.receive_json_from() == {"view": "dev"}
    await alice.send_json_to({"post": post})
    await alice.receive_json_from()
    assert await bob.receive_nothing()
    await disconnect(alice, bob)


@pytest.mark.parametrize(
    "command",
    [
        {"burst": 0},
        {"burst": 5_001},
        {"traffic": 1_001},
        {"traffic": "200"},
        {"traffic": True},
        {"view": "nowhere"},
        {"post": {"channel": "lobby", "user": "x", "text": "y" * 501}},
        {"post": {"channel": "lobby", "user": "x"}},
        {"shout": 1},
        {"traffic": 1, "burst": 1},
        [1],
    ],
)
async def test_demo_rejects_bad_input(layer: Any, command: Any) -> None:
    socket = await connect("/ws/demo/lobby/")
    await socket.receive_json_from()
    await socket.send_json_to(command)
    assert "error" in await socket.receive_json_from()
    await disconnect(socket)


@pytest.mark.parametrize("channels", ["nowhere", "lobby,lobby", "lobby,dev,ops,memes"])
async def test_demo_rejects_bad_channels(layer: Any, channels: str) -> None:
    communicator = WebsocketCommunicator(application, f"/ws/demo/{channels}/")
    connected, _ = await communicator.connect()
    assert not connected


async def test_worker_channel(layer: Any) -> None:
    workers = [
        asyncio.create_task(Worker(application, [WORKER_CHANNEL], layer).arun()) for _ in range(2)
    ]
    try:
        reply_to = await layer.new_channel()
        for value in range(20):
            await layer.send(
                WORKER_CHANNEL, {"type": "task.echo", "reply_to": reply_to, "value": value}
            )
        replies = [await asyncio.wait_for(layer.receive(reply_to), 5) for _ in range(20)]
        assert sorted(r["value"] for r in replies) == list(range(20))
        assert {r["type"] for r in replies} == {"task.result"}
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(layer.receive(reply_to), 0.2)
    finally:
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)


async def test_trigger_view(layer: Any, async_client: Any) -> None:
    alice = await connect("/ws/chat/lobby/")
    bob = await connect("/ws/sync-chat/lobby/")
    elsewhere = await connect("/ws/chat/other/")

    response = await async_client.get("/trigger/lobby/", {"text": "from a view"})
    assert response.status_code == 200
    assert response.json() == {"room": "lobby", "text": "from a view"}
    assert await alice.receive_json_from() == {"text": "from a view"}
    assert await bob.receive_json_from() == {"text": "from a view"}
    assert await elsewhere.receive_nothing()

    response = await async_client.post("/trigger/lobby/", "posted", content_type="text/plain")
    assert response.status_code == 200
    assert await alice.receive_json_from() == {"text": "posted"}
    assert await bob.receive_json_from() == {"text": "posted"}
    await disconnect(alice, bob, elsewhere)


def test_trigger_view_from_sync_code(layer: Any, client: Any) -> None:
    channel = async_to_sync(layer.new_channel)()
    async_to_sync(layer.group_add)("chat.sync-room", channel)

    response = client.get("/trigger/sync-room/", {"text": "sync caller"})

    assert response.status_code == 200
    message = async_to_sync(layer.receive)(channel)
    assert message == {"type": "chat.message", "text": "sync caller"}


def test_tutti_smoke(layer: Any, capsys: pytest.CaptureFixture[str]) -> None:
    call_command("tutti_smoke", "--timeout", "5")
    assert capsys.readouterr().out.startswith("tutti_smoke OK: ")


def test_room_page(client: Any) -> None:
    response = client.get("/chat/lobby/")
    assert response.status_code == 200
    assert b"/ws/chat/" in response.content


def test_demo_page(client: Any) -> None:
    response = client.get("/demo/")
    assert response.status_code == 200
    assert b"/ws/demo/" in response.content
    assert b"#7c5cbf" in response.content.lower()
    assert b'"lobby"' in response.content
