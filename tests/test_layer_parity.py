"""Layer parity: the test project's scenarios through real consumers (PLAN.md §10, §10.1).

Each scenario records what clients observe and runs with ``tutti``, ``redis`` and
``inmemory``. Every layer must produce the scenario's single expected result, so the layers
give identical observable results. The ``redis`` variants skip when no Redis server is
reachable at ``REDIS_URL``, or fail if ``TUTTI_REQUIRE_REDIS=1`` (as in ``tests/reference``).
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Callable, Iterator
from typing import Any

import pytest
import redis
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from channels.testing import WebsocketCommunicator
from channels.worker import Worker
from django.core.management import call_command

from chat.consumers import ECHO_EXTRAS, WORKER_CHANNEL, to_json, type_names
from conftest import Broker
from testproject.asgi import application

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6380")
LAYERS = ("tutti", "redis", "inmemory")


def _require_redis() -> None:
    client = redis.Redis.from_url(REDIS_URL, socket_connect_timeout=2)
    try:
        client.ping()
    except redis.RedisError as exc:
        reason = f"Redis not reachable at {REDIS_URL} ({exc}); set REDIS_URL"
        if os.environ.get("TUTTI_REQUIRE_REDIS") == "1":
            pytest.fail(f"{reason} (TUTTI_REQUIRE_REDIS=1)", pytrace=False)
        pytest.skip(reason)
    finally:
        client.close()


def _flush_redis() -> None:
    client = redis.Redis.from_url(REDIS_URL, socket_connect_timeout=2)
    try:
        keys = list(client.scan_iter(match="asgi*", count=1000))
        if keys:
            client.delete(*keys)
    finally:
        client.close()


@pytest.fixture(params=LAYERS)
def layer(
    request: pytest.FixtureRequest, settings: Any, start_broker: Callable[..., Broker]
) -> Iterator[Any]:
    """Points CHANNEL_LAYERS at a fresh layer; channels resets its layers on setting_changed."""
    name = request.param
    if name == "tutti":
        config = {
            "BACKEND": "channels_tutti.TuttiLayer",
            "CONFIG": {"hosts": [start_broker().host]},
        }
    elif name == "redis":
        _require_redis()
        _flush_redis()
        config = {
            "BACKEND": "channels_redis.core.RedisChannelLayer",
            "CONFIG": {"hosts": [REDIS_URL]},
        }
    else:
        config = {"BACKEND": "channels.layers.InMemoryChannelLayer"}
    settings.CHANNEL_LAYERS = {"default": config}
    channel_layer = get_channel_layer()
    yield channel_layer
    if name == "tutti":
        async_to_sync(channel_layer.close)()
    elif name == "redis":
        _flush_redis()


async def connect(path: str) -> WebsocketCommunicator:
    communicator = WebsocketCommunicator(application, path)
    connected, _ = await communicator.connect()
    assert connected, path
    return communicator


async def drain(communicator: WebsocketCommunicator) -> list[Any]:
    """Everything the client received until it goes quiet."""
    received = []
    while not await communicator.receive_nothing():
        received.append(await communicator.receive_json_from())
    return received


async def test_chat_rooms(layer: Any) -> None:
    """Three clients in one room (async and sync consumers), one in another; one leaves."""
    clients = {
        "alice": await connect("/ws/chat/lobby/"),
        "bob": await connect("/ws/sync-chat/lobby/"),
        "carol": await connect("/ws/chat/lobby/"),
        "dave": await connect("/ws/chat/kitchen/"),
    }
    seen: dict[str, list[Any]] = {name: [] for name in clients}
    for sender in ("alice", "bob", "dave"):
        await clients[sender].send_to(text_data=f"{sender} says hi")
        for name, client in clients.items():
            seen[name] += await drain(client)
    await clients["carol"].disconnect()
    await clients["alice"].send_to(text_data="carol left")
    for name in ("alice", "bob", "dave"):
        seen[name] += await drain(clients[name])
    for name in ("alice", "bob", "dave"):
        await clients[name].disconnect()

    lobby = [{"text": "alice says hi"}, {"text": "bob says hi"}]
    assert seen == {
        "alice": [*lobby, {"text": "carol left"}],
        "bob": [*lobby, {"text": "carol left"}],
        "carol": lobby,
        "dave": [{"text": "dave says hi"}],
    }


async def test_json_echo(layer: Any) -> None:
    echo = await connect("/ws/echo/")
    payload = {"int": -3, "float": 0.1, "text": "ü", "list": [1, [None, True]], "dict": {"a": {}}}
    await echo.send_json_to(payload)
    reply = await echo.receive_json_from()
    assert await echo.receive_nothing()
    await echo.disconnect()

    assert reply == {
        "payload": payload,
        "extras": to_json(ECHO_EXTRAS),
        "types": type_names({"payload": payload, "extras": ECHO_EXTRAS}),
    }


async def test_stream(layer: Any) -> None:
    count = 200
    viewers = [await connect("/ws/stream/llm/") for _ in range(3)]
    await viewers[1].send_json_to({"count": count})
    seen = [[await v.receive_json_from() for _ in range(count + 1)] for v in viewers]
    for viewer in viewers:
        assert await viewer.receive_nothing()
        await viewer.disconnect()

    expected = [{"seq": i, "text": f"tok{i} "} for i in range(count)] + [{"done": count}]
    assert seen == [expected] * 3


async def test_worker(layer: Any) -> None:
    """Two workers on one normal channel: each task handled exactly once."""
    workers = [
        asyncio.create_task(Worker(application, [WORKER_CHANNEL], layer).arun()) for _ in range(2)
    ]
    try:
        reply_to = await layer.new_channel()
        for value in range(30):
            await layer.send(
                WORKER_CHANNEL, {"type": "task.echo", "reply_to": reply_to, "value": value}
            )
        replies = [await asyncio.wait_for(layer.receive(reply_to), 5) for _ in range(30)]
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(layer.receive(reply_to), 0.3)
    finally:
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)

    assert sorted(replies, key=lambda r: r["value"]) == [
        {"type": "task.result", "value": value} for value in range(30)
    ]


async def test_trigger_view(layer: Any, async_client: Any) -> None:
    clients = [
        await connect("/ws/chat/lobby/"),
        await connect("/ws/sync-chat/lobby/"),
        await connect("/ws/chat/kitchen/"),
    ]
    response = await async_client.get("/trigger/lobby/", {"text": "from a view"})
    seen = [await drain(client) for client in clients]
    for client in clients:
        await client.disconnect()

    assert (response.status_code, response.json()) == (
        200,
        {"room": "lobby", "text": "from a view"},
    )
    assert seen == [[{"text": "from a view"}], [{"text": "from a view"}], []]


def test_tutti_smoke(layer: Any, capsys: pytest.CaptureFixture[str]) -> None:
    call_command("tutti_smoke", "--fan-out", "4")
    out = capsys.readouterr().out
    assert out.startswith(f"tutti_smoke OK: {type(layer).__name__}: ")
    assert "group fan-out to 4" in out
