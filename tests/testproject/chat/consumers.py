import asyncio
import json
import os
from typing import Any

from asgiref.sync import async_to_sync
from channels.consumer import AsyncConsumer
from channels.generic.websocket import (
    AsyncJsonWebsocketConsumer,
    AsyncWebsocketConsumer,
    WebsocketConsumer,
)

WORKER_CHANNEL = "worker-tasks"
DROP_COMMAND = "/drop"
DROP_SECONDS = 3.0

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
    """JSON-safe copy that tags bytes and tuples, so a layer that changes them shows up."""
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
    if isinstance(value, dict):
        return {k: type_names(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [type(value).__name__, [type_names(v) for v in value]]
    return type(value).__name__


class ChatConsumer(AsyncWebsocketConsumer):
    async def connect(self) -> None:
        self.group = f"chat.{self.scope['url_route']['kwargs']['room']}"
        await self.channel_layer.group_add(self.group, self.channel_name)
        await self.accept()
        await self.notify(f"Server process {os.getpid()}, channel {self.channel_name}")

    async def disconnect(self, code: int) -> None:
        await self.channel_layer.group_discard(self.group, self.channel_name)

    async def receive(self, text_data: str | None = None, bytes_data: bytes | None = None) -> None:
        if text_data == DROP_COMMAND:
            await self.drop_broker_connection()
            return
        await self.channel_layer.group_send(
            self.group, {"type": "chat.message", "text": text_data or ""}
        )

    async def drop_broker_connection(self) -> None:
        """Drops the broker connection for a while; the broker buffers what's sent meanwhile."""
        client = getattr(self.channel_layer, "_client", None)
        if client is None:
            await self.notify("Only the Tutti layer can drop its broker connection.")
            return
        await client._reconnect(DROP_SECONDS)
        await self.notify(f"Broker connection dropped for {DROP_SECONDS:g} s.")
        await asyncio.sleep(DROP_SECONDS)
        await self.notify("Reconnected: messages sent meanwhile follow.")

    async def notify(self, text: str) -> None:
        await self.send(text_data=json.dumps({"text": text, "system": True}))

    async def chat_message(self, event: dict) -> None:
        await self.send(text_data=json.dumps({"text": event["text"]}))


class SyncChatConsumer(WebsocketConsumer):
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
    """Round-trips each JSON message (plus ``ECHO_EXTRAS``) through the layer and echoes it."""

    async def receive_json(self, content: Any, **kwargs: Any) -> None:
        await self.channel_layer.send(
            self.channel_name, {"type": "echo.message", "payload": content, "extras": ECHO_EXTRAS}
        )

    async def echo_message(self, event: dict) -> None:
        delivered = {"payload": event["payload"], "extras": event["extras"]}
        await self.send_json({**to_json(delivered), "types": type_names(delivered)})


class StreamConsumer(AsyncJsonWebsocketConsumer):
    """``{"count": n}`` streams n numbered chunks, then ``{"done": n}``, to every room viewer."""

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
        # In a task: this consumer is a viewer too and only drains its channel between handlers.
        task = asyncio.create_task(self.produce(int(content["count"])))
        self.producers.add(task)
        task.add_done_callback(self.producers.discard)

    async def produce(self, count: int) -> None:
        for seq in range(count):
            await self.channel_layer.group_send(
                self.group, {"type": "stream.chunk", "seq": seq, "text": f"tok{seq} "}
            )
            await asyncio.sleep(0)
        await self.channel_layer.group_send(self.group, {"type": "stream.done", "count": count})

    async def stream_chunk(self, event: dict) -> None:
        await self.send_json({"seq": event["seq"], "text": event["text"]})

    async def stream_done(self, event: dict) -> None:
        await self.send_json({"done": event["count"]})


class WorkerConsumer(AsyncConsumer):
    """``runworker worker-tasks``: replies ``task.result`` with the value to ``reply_to``."""

    async def task_echo(self, message: dict) -> None:
        await self.channel_layer.send(
            message["reply_to"], {"type": "task.result", "value": message["value"]}
        )
