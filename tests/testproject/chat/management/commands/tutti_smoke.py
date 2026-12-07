"""``python manage.py tutti_smoke``: a quick end-to-end check of the configured channel layer."""

import asyncio
import time
import uuid
from typing import Any

from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from django.core.management.base import BaseCommand, CommandError, CommandParser


class SmokeError(Exception):
    pass


async def _receive(layer: Any, channel: str, timeout: float) -> dict:
    try:
        return await asyncio.wait_for(layer.receive(channel), timeout)
    except asyncio.TimeoutError:
        raise SmokeError(f"nothing arrived on {channel!r} within {timeout}s") from None


def _expect(got: dict, want: dict, what: str) -> None:
    if got != want:
        raise SmokeError(f"{what}: got {got!r}, expected {want!r}")


async def smoke(layer: Any, timeout: float, fan_out: int) -> None:
    """Send and receive on a specific channel, a normal channel, and through a group."""
    tag = uuid.uuid4().hex[:12]

    specific = await layer.new_channel()
    message = {"type": "smoke.specific", "tag": tag, "data": b"\x00\xff", "n": [1, 2.5, None]}
    await layer.send(specific, message)
    _expect(await _receive(layer, specific, timeout), message, "specific channel")

    normal = f"tutti-smoke.{tag}"
    message = {"type": "smoke.normal", "tag": tag}
    await layer.send(normal, message)
    _expect(await _receive(layer, normal, timeout), message, "normal channel")

    group = f"tutti-smoke.{tag}"
    members = [await layer.new_channel() for _ in range(fan_out)]
    for channel in members:
        await layer.group_add(group, channel)
    try:
        message = {"type": "smoke.group", "tag": tag}
        await layer.group_send(group, message)
        for channel in members:
            _expect(await _receive(layer, channel, timeout), message, f"group member {channel}")
    finally:
        for channel in members:
            await layer.group_discard(group, channel)


class Command(BaseCommand):
    help = "Send and receive on a specific channel, a normal channel and a group (fan-out)."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--timeout", type=float, default=5.0, help="seconds per receive")
        parser.add_argument("--fan-out", type=int, default=3, help="group members (2+)")

    def handle(self, *args: Any, timeout: float, fan_out: int, **options: Any) -> None:
        if fan_out < 2:
            raise CommandError("--fan-out must be at least 2")
        layer = get_channel_layer()
        if layer is None:
            raise CommandError("no channel layer configured (CHANNEL_LAYERS)")
        name = type(layer).__name__
        start = time.perf_counter()
        try:
            async_to_sync(smoke)(layer, timeout, fan_out)
        except SmokeError as exc:
            raise CommandError(f"tutti_smoke FAILED ({name}): {exc}") from None
        except Exception as exc:
            raise CommandError(f"tutti_smoke FAILED ({name}): {exc!r}") from exc
        elapsed = (time.perf_counter() - start) * 1000
        self.stdout.write(
            f"tutti_smoke OK: {name}: specific, normal, group fan-out to {fan_out} "
            f"in {elapsed:.0f} ms"
        )
