import asyncio
import itertools
import json
import os
import random
import secrets
import time
from collections import Counter
from collections.abc import Coroutine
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
DEMO_CHANNELS = (
    "lobby", "dev", "ops", "design", "random", "memes", "support", "sales", "alerts", "music",
)  # fmt: skip
DEMO_LIMITS = {"traffic": (0, 5_000), "burst": (1, 20_000)}
DEMO_BATCH = 64
DEMO_TICK = 0.05
DEMO_USERS = (
    "Ada Park", "Ben Okafor", "Chloé Martin", "Dev Sharma", "Elif Kaya", "Finn Berg",
    "Grace Liu", "Hugo Silva", "Iris Novak", "Jonas Weber", "Kai Tanaka", "Lena Fischer",
    "Mo Haddad", "Nora Jensen", "Omar Aziz", "Priya Nair", "Quinn Rossi", "Ravi Patel",
    "Sara Lind", "Tom Becker", "Uma Reddy", "Vera Costa", "Wim de Vries", "Yara Haddad",
)  # fmt: skip
DEMO_OPENERS = ("", "", "ok so ", "honestly ", "fyi ", "quick q: ", "lol ", "hmm, ", "btw ")
DEMO_SUBJECTS = (
    "the deploy", "staging", "the new build", "this PR", "the dashboard", "my coffee",
    "standup", "the CI run", "the broker", "lunch", "the release", "the migration",
    "the on-call rota", "the design review", "prod", "the hotfix",
)  # fmt: skip
DEMO_PREDICATES = (
    "is green again", "looks way faster", "just shipped", "needs a review", "is back up",
    "is on fire", "made my day", "is taking forever", "works on my machine",
    "is done, merging now", "got moved to 3pm", "is flaky again", "went out without a hitch",
)  # fmt: skip
DEMO_ENDINGS = ("", "", "!", " 🎉", " 🙏", "?", " :)", " 🚀", "…", " 👀")
DEMO_REACTIONS = ("👍", "🎉", "😂", "🔥", "👀", "❤️")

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


def now_ms() -> float:
    return time.time() * 1000


def bot_event(channel: str) -> dict[str, Any]:
    """A random bot message, reaction or typing event for a demo channel."""
    event = {"type": "demo.event", "channel": channel, "user": random.choice(DEMO_USERS)}  # noqa: S311
    roll = random.random()  # noqa: S311
    if roll < 0.15:
        return {**event, "kind": "react", "emoji": random.choice(DEMO_REACTIONS)}  # noqa: S311
    if roll < 0.19:
        return {**event, "kind": "typing"}
    opener, subject, predicate, ending = map(
        random.choice, (DEMO_OPENERS, DEMO_SUBJECTS, DEMO_PREDICATES, DEMO_ENDINGS)
    )
    return {**event, "kind": "msg", "text": f"{opener}{subject} {predicate}{ending}"}


def valid_post(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and value.keys() == {"channel", "user", "text"}
        and value["channel"] in DEMO_CHANNELS
        and isinstance(value["user"], str)
        and 1 <= len(value["user"]) <= 32
        and isinstance(value["text"], str)
        and 1 <= len(value["text"]) <= 500
    )


class ChatConsumer(AsyncWebsocketConsumer):
    async def connect(self) -> None:
        self.group = f"chat.{self.scope['url_route']['kwargs']['room']}"
        await self.channel_layer.group_add(self.group, self.channel_name)
        await self.accept()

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
        pid = os.getpid()
        await self.notify(f"Process {pid} dropped its broker connection for {DROP_SECONDS:g} s.")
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


class DemoConsumer(AsyncJsonWebsocketConsumer):
    """Live chat demo: a socket in ``demochat.<channel>`` groups that can run the bots."""

    async def connect(self) -> None:
        self.joined: list[str] = []
        self.rate = 0
        self.epochs = itertools.count()
        self.tasks: set[asyncio.Task] = set()
        self.generator: asyncio.Task | None = None
        self.src = secrets.token_hex(4)
        names = self.scope["url_route"]["kwargs"]["channels"].split(",")
        if not 1 <= len(set(names)) == len(names) <= 3 or not set(names) <= set(DEMO_CHANNELS):
            await self.close()
            return
        for name in names:
            await self.channel_layer.group_add(f"demochat.{name}", self.channel_name)
        self.joined = names
        await self.accept()
        await self.send_json({"hello": {"src": self.src}})

    async def disconnect(self, code: int) -> None:
        self.rate = 0
        for task in self.tasks:
            task.cancel()
        for name in self.joined:
            await self.channel_layer.group_discard(f"demochat.{name}", self.channel_name)

    async def receive_json(self, content: Any, **kwargs: Any) -> None:
        if not isinstance(content, dict) or len(content) != 1:
            await self.send_json({"error": "send one command: view, post, traffic or burst"})
            return
        [(command, value)] = content.items()
        if command == "view" and value in DEMO_CHANNELS:
            await self.view(value)
        elif command == "post" and valid_post(value):
            await self.channel_layer.group_send(
                f"demochat.{value['channel']}",
                {"type": "demo.event", "kind": "msg", "sent": now_ms(), "src": "", **value},
            )
        elif command in DEMO_LIMITS and type(value) is int:
            low, high = DEMO_LIMITS[command]
            if not low <= value <= high:
                await self.send_json({"error": f"{command} must be from {low} to {high}"})
            elif command == "traffic":
                self.rate = value
                if value and (self.generator is None or self.generator.done()):
                    self.generator = self.start(self.generate())
            else:
                self.start(self.burst(value))
        else:
            await self.send_json({"error": f"invalid {command} command"})

    def start(self, coroutine: Coroutine[Any, Any, None]) -> asyncio.Task:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def view(self, name: str) -> None:
        for old in self.joined:
            await self.channel_layer.group_discard(f"demochat.{old}", self.channel_name)
        await self.channel_layer.group_add(f"demochat.{name}", self.channel_name)
        self.joined = [name]
        await self.send_json({"view": name})

    async def generate(self) -> None:
        """Posts ``self.rate`` bot events per second, reporting what it sent each second."""
        due, last = 0.0, time.perf_counter()
        while self.rate:
            epoch, start, sent = next(self.epochs), now_ms(), Counter()
            while self.rate and now_ms() - start < 1000:
                await asyncio.sleep(DEMO_TICK)
                now = time.perf_counter()
                due = min(due + self.rate * (now - last), self.rate)
                last = now
                await self.post_bots(int(due), epoch, sent)
                due -= int(due)
            await self.send_json({"report": {"epoch": epoch, "start": start, "sent": sent}})

    async def burst(self, count: int) -> None:
        epoch, start, sent = next(self.epochs), now_ms(), Counter()
        await self.post_bots(count, epoch, sent)
        elapsed = now_ms() - start
        await self.send_json(
            {"done": {"epoch": epoch, "start": start, "sent": sent, "elapsed": elapsed}}
        )

    async def post_bots(self, count: int, epoch: int, sent: Counter[str]) -> None:
        for first in range(0, count, DEMO_BATCH):
            sends = []
            for _ in range(min(DEMO_BATCH, count - first)):
                event = bot_event(random.choice(DEMO_CHANNELS))  # noqa: S311
                sent[event["channel"]] += 1
                event.update(sent=now_ms(), src=self.src, epoch=epoch)
                sends.append(self.channel_layer.group_send(f"demochat.{event['channel']}", event))
            await asyncio.gather(*sends)

    async def demo_event(self, event: dict) -> None:
        await self.send_json(event)


class WorkerConsumer(AsyncConsumer):
    """``runworker worker-tasks``: replies ``task.result`` with the value to ``reply_to``."""

    async def task_echo(self, message: dict) -> None:
        await self.channel_layer.send(
            message["reply_to"], {"type": "task.result", "value": message["value"]}
        )
