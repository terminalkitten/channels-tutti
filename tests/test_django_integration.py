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

from chat.consumers import ECHO_EXTRAS, WORKER_CHANNEL, to_json, type_names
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
        config = {"BACKEND": "channels.layers.InMemoryChannelLayer"}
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


async def test_demo_blast_reaches_room_members(layer: Any) -> None:
    members = [await connect("/ws/demo/r0/") for _ in range(3)]
    elsewhere = await connect("/ws/demo/r9/")

    await members[0].send_json_to({"blast": {"messages": 50, "rooms": 1, "size": 8}})

    blaster = [await members[0].receive_json_from() for _ in range(51)]
    assert [m["done"] for m in blaster if "done" in m] == [
        {"sent": 50, "elapsed": ANY, "per_room": [50]}
    ]
    assert sorted(m["seq"] for m in blaster if "seq" in m) == list(range(50))
    for member in members[1:]:
        seqs = [(await member.receive_json_from())["seq"] for _ in range(50)]
        assert sorted(seqs) == list(range(50))
    assert await elsewhere.receive_nothing()

    await members[1].send_json_to({"blast": {"messages": 0, "rooms": 1, "size": 8}})
    assert "error" in await members[1].receive_json_from()
    await disconnect(*members, elsewhere)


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
