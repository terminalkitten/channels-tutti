from __future__ import annotations

import asyncio
import functools
import logging
import weakref
from collections.abc import Iterable
from typing import Any

from channels.layers import BaseChannelLayer

from channels_tutti.core import Client

logger = logging.getLogger("channels_tutti")

_BROKER_DEFAULTS = {"capacity": 100, "channel_capacity": None, "group_expiry": 86400}


class TuttiLayer(BaseChannelLayer):
    """Channel layer backed by a Tutti broker, a drop-in for channels_redis' RedisChannelLayer.

    ``group_expiry``, ``capacity`` and ``channel_capacity`` are enforced by the broker for
    normal channels and groups, so set them there too (``--group-expiry``,
    ``--default-capacity``, ``--capacity``). ``capacity`` also bounds this process's
    specific channels, which drop their oldest message when full, as channels_redis does.
    """

    extensions = ["groups", "flush"]  # noqa: RUF012 (same as BaseChannelLayer)

    def __init__(
        self,
        hosts: Iterable[str] = ("unix:///run/tutti.sock",),
        prefix: str = "asgi",
        expiry: float = 60,
        group_expiry: int = 86400,
        capacity: int = 100,
        channel_capacity: dict[Any, int] | None = None,
        tls: dict[str, str] | None = None,
        connect_timeout: float = 5.0,
    ) -> None:
        super().__init__(expiry=expiry, capacity=capacity, channel_capacity=channel_capacity)
        assert isinstance(prefix, str), "Prefix must be unicode"  # noqa: S101
        self.hosts = [hosts] if isinstance(hosts, str) else list(hosts)
        self.prefix = prefix
        self.group_expiry = group_expiry
        self._wire_prefix = f"{prefix}." if prefix else ""
        self._ttl_ms = int(expiry * 1000)
        if not 0 < self._ttl_ms < 2**32:
            raise ValueError(f"expiry must be between 0.001 and 4294967 seconds, not {expiry}")
        # An LRU of 4096 names covers a process's live consumers; failures aren't cached.
        # The proxy keeps the cache from holding the layer alive.
        check = functools.partial(BaseChannelLayer.require_valid_channel_name, weakref.proxy(self))
        self._checked_channel = functools.lru_cache(maxsize=4096)(check)
        self._client = Client(
            self.hosts,
            tls=tls,
            expiry=float(expiry),
            local_capacity=capacity,
            connect_timeout=connect_timeout,
        )
        settings = {
            "capacity": capacity,
            "channel_capacity": channel_capacity or None,
            "group_expiry": group_expiry,
        }
        overrides = [name for name, value in settings.items() if value != _BROKER_DEFAULTS[name]]
        if overrides:
            logger.warning(
                "%s are enforced by the Tutti broker: set them there too "
                "(--group-expiry, --default-capacity, --capacity)",
                ", ".join(overrides),
            )

    def _wire(self, name: str) -> str:
        return name if "!" in name else self._wire_prefix + name

    def require_valid_channel_name(self, name: str, receive: bool = False) -> bool:
        """Channels' check, cached per name: a consumer receives on one channel again and again."""
        if not isinstance(name, str):
            return super().require_valid_channel_name(name, receive)
        return self._checked_channel(name, receive)

    async def send(self, channel: str, message: dict[str, Any]) -> None:
        assert isinstance(message, dict), "message is not a dict"  # noqa: S101 (as channels_redis)
        self.require_valid_channel_name(channel)
        assert "__asgi_channel__" not in message  # noqa: S101
        await self._client.send(self._wire(channel), message, self._ttl_ms)

    async def receive(self, channel: str) -> dict[str, Any]:
        self.require_valid_channel_name(channel)
        if "!" in channel:
            assert self._client.owns(channel), "Wrong client prefix"  # noqa: S101
        wire = self._wire(channel)
        message = self._client.receive_now(wire)
        if message is not None:
            return message
        future = self._client.receive(wire)
        try:
            return await future
        except asyncio.CancelledError:
            # The task was cancelled after the message arrived but before it resumed:
            # asyncio drops the future's result, so keep the message for the next receive.
            if future.done() and not future.cancelled() and future.exception() is None:
                self._client.put_back(wire, future.result())
            raise

    async def new_channel(self, prefix: str = "specific") -> str:
        return await self._client.new_channel(prefix)

    async def group_add(self, group: str, channel: str) -> None:
        self.require_valid_group_name(group)
        self.require_valid_channel_name(channel)
        await self._client.group_add(self._wire_prefix + group, self._wire(channel))

    async def group_discard(self, group: str, channel: str) -> None:
        self.require_valid_group_name(group)
        self.require_valid_channel_name(channel)
        await self._client.group_discard(self._wire_prefix + group, self._wire(channel))

    async def group_send(self, group: str, message: dict[str, Any]) -> None:
        self.require_valid_group_name(group)
        await self._client.group_send(self._wire_prefix + group, message, self._ttl_ms)

    async def flush(self) -> None:
        await self._client.flush()

    async def close(self) -> None:
        """Closes this process's broker connection. The next call reconnects.

        The new connection has a new process key: specific channels named before
        ``close()`` no longer route here.
        """
        await self._client.close()

    async def close_pools(self) -> None:
        """No-op, for code written against channels_redis.

        channels_redis keeps one connection pool per event loop and this releases the
        current loop's pools, keeping the layer's identity and buffered messages. Tutti has
        one connection per process that every event loop shares, so there's nothing to do.
        """

    def stats(self) -> dict[str, Any]:
        return self._client.stats()

    def __str__(self) -> str:
        return f"{self.__class__.__name__}(hosts={self.hosts})"
