"""Consumers that exercise every channel layer feature (PLAN.md §10.1)."""

import asyncio
import json
from typing import Any

from asgiref.sync import async_to_sync
from channels.consumer import AsyncConsumer
from channels.generic.websocket import (
    AsyncJsonWebsocketConsumer,
    AsyncWebsocketConsumer,
    WebsocketConsumer,
)

WORKER_CHANNEL = "worker-tasks"

# Sent through the layer next to the client's payload by JsonEchoConsumer: one value of
# every type a channel layer must round-trip.
ECHO_EXTRAS: dict[str, Any] = {
    "bytes": b"\x00\x01tutti\xff",
    "empty_bytes": b"",
    "int": 42,
    "negative_int": -7,
    "big_int": 2**53 + 1,
    "float": 1.5,
    "small_float": 1e-300,
    "none": None,
    "true": True,
    "false": False,
    "text": "héllo ✓",
    "list": [1, "two", 3.0, None, [b"\x02"]],
    "empty_list": [],
    "nested": {"a": {"b": {"c": [1, {"d": b"\xfe"}]}}},
    "empty_dict": {},
}


def to_json(value: Any) -> Any:
    """Make a layer-delivered value JSON-safe, keeping the type visible.

    bytes become ``{"__bytes__": hex}``; tuples (which msgpack turns into lists) become
    ``{"__tuple__": [...]}`` so a layer that changes them shows up in comparisons.
    """
    if isinstance(value, bytes):
        return {"__bytes__": value.hex()}
    if isinstance(value, tuple):
        return {"__tuple__": [to_json(v) for v in value]}
    if isinstance(value, list):
        return [to_json(v) for v in value]
    if isinstance(value, dict):
        return {k: to_json(v) for k, v in value.items()}
    return value


def type_names(value: Any) -> Any:
    """The type name of every leaf (and container) in ``value``."""
    if isinstance(value, dict):
        return {k: type_names(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [type(value).__name__, [type_names(v) for v in value]]
    return type(value).__name__


class ChatConsumer(AsyncWebsocketConsumer):
    """Group chat: exercises group_add, group_discard and group_send."""

    async def connect(self) -> None:
        self.group = f"chat.{self.scope['url_route']['kwargs']['room']}"
        await self.channel_layer.group_add(self.group, self.channel_name)
        await self.accept()

    async def disconnect(self, code: int) -> None:
        await self.channel_layer.group_discard(self.group, self.channel_name)

    async def receive(self, text_data: str | None = None, bytes_data: bytes | None = None) -> None:
        await self.channel_layer.group_send(
            self.group, {"type": "chat.message", "text": text_data or ""}
        )

    async def chat_message(self, event: dict) -> None:
        await self.send(text_data=json.dumps({"text": event["text"]}))


class SyncChatConsumer(WebsocketConsumer):
    """ChatConsumer as a sync consumer (same groups): async_to_sync from its thread."""

    def connect(self) -> None:
        self.group = f"chat.{self.scope['url_route']['kwargs']['room']}"
        async_to_sync(self.channel_layer.group_add)(self.group, self.channel_name)
        self.accept()

    def disconnect(self, code: int) -> None:
        async_to_sync(self.channel_layer.group_discard)(self.group, self.channel_name)

    def receive(self, text_data: str | None = None, bytes_data: bytes | None = None) -> None:
        async_to_sync(self.channel_layer.group_send)(
            self.group, {"type": "chat.message", "text": text_data or ""}
        )

    def chat_message(self, event: dict) -> None:
        self.send(text_data=json.dumps({"text": event["text"]}))


class JsonEchoConsumer(AsyncJsonWebsocketConsumer):
    """Sends each JSON message to its own channel through the layer, then echoes it.

    The echo carries the payload and ``ECHO_EXTRAS`` as they came out of the layer, made
    JSON-safe with ``to_json``, plus the type names the layer delivered.
    """

    async def receive_json(self, content: Any, **kwargs: Any) -> None:
        await self.channel_layer.send(
            self.channel_name, {"type": "echo.message", "payload": content, "extras": ECHO_EXTRAS}
        )

    async def echo_message(self, event: dict) -> None:
        delivered = {"payload": event["payload"], "extras": event["extras"]}
        await self.send_json({**to_json(delivered), "types": type_names(delivered)})


class StreamConsumer(AsyncJsonWebsocketConsumer):
    """Streams numbered chunks to every viewer of a room, like LLM tokens.

    A client sends ``{"count": n}`` and every viewer (the sender included) receives
    ``{"seq": i, "text": ...}`` for ``i`` in ``range(n)``, then ``{"done": n}``.
    """

    async def connect(self) -> None:
        self.group = f"stream.{self.scope['url_route']['kwargs']['room']}"
        self.producers: set[asyncio.Task] = set()
        await self.channel_layer.group_add(self.group, self.channel_name)
        await self.accept()

    async def disconnect(self, code: int) -> None:
        for task in self.producers:
            task.cancel()
        await self.channel_layer.group_discard(self.group, self.channel_name)

    async def receive_json(self, content: Any, **kwargs: Any) -> None:
        # Produce in a task: this consumer is a viewer too, and it can only drain its own
        # channel (capacity 100 by default) between handlers.
        task = asyncio.create_task(self.produce(int(content["count"])))
        self.producers.add(task)
        task.add_done_callback(self.producers.discard)

    async def produce(self, count: int) -> None:
        for seq in range(count):
            await self.channel_layer.group_send(
                self.group, {"type": "stream.chunk", "seq": seq, "text": f"tok{seq} "}
            )
            # Yield between tokens, like a real stream, so viewers can keep up.
            await asyncio.sleep(0)
        await self.channel_layer.group_send(self.group, {"type": "stream.done", "count": count})

    async def stream_chunk(self, event: dict) -> None:
        await self.send_json({"seq": event["seq"], "text": event["text"]})

    async def stream_done(self, event: dict) -> None:
        await self.send_json({"done": event["count"]})


class WorkerConsumer(AsyncConsumer):
    """Background worker on the normal channel ``worker-tasks`` (``runworker worker-tasks``).

    ``{"type": "task.echo", "reply_to": <channel>, "value": ...}`` replies
    ``{"type": "task.result", "value": ...}`` to ``reply_to``.
    """

    async def task_echo(self, message: dict) -> None:
        await self.channel_layer.send(
            message["reply_to"], {"type": "task.result", "value": message["value"]}
        )
