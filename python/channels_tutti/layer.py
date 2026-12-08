from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable
from typing import Any

from channels.layers import BaseChannelLayer

from channels_tutti._core import Client

logger = logging.getLogger("channels_tutti")

_BROKER_DEFAULTS = {"group_expiry": 86400, "capacity": 100, "channel_capacity": None}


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
        if not isinstance(prefix, str):
            raise TypeError("prefix must be a str")
        self.hosts = [hosts] if isinstance(hosts, str) else list(hosts)
        self.prefix = prefix
        self.group_expiry = group_expiry
        self._client = Client(
            self.hosts,
            tls=tls,
            expiry=float(expiry),
            local_capacity=capacity,
            connect_timeout=connect_timeout,
        )
        overrides = {
            name: value
            for name, value in [
                ("group_expiry", group_expiry),
                ("capacity", capacity),
                ("channel_capacity", channel_capacity),
            ]
            if value != _BROKER_DEFAULTS[name]
        }
        if overrides:
            logger.warning(
                "%s are enforced by the Tutti broker: set them there too "
                "(--group-expiry, --default-capacity, --capacity)",
                ", ".join(sorted(overrides)),
            )

    @property
    def _ttl_ms(self) -> int:
        return int(self.expiry * 1000)

    def _wire(self, name: str) -> str:
        """The broker-side name of a normal channel or group: prefixed, like channels_redis' keys.

        Specific channels aren't prefixed: they route to their process by token.
        """
        if "!" in name or not self.prefix:
            return name
        return f"{self.prefix}.{name}"

    async def send(self, channel: str, message: dict) -> None:
        assert isinstance(message, dict), "message is not a dict"  # noqa: S101 (as channels_redis)
        self.require_valid_channel_name(channel)
        await self._client.send(self._wire(channel), message, self._ttl_ms)

    async def receive(self, channel: str) -> dict:
        self.require_valid_channel_name(channel)
        if "!" in channel:
            assert self.non_local_name(channel).endswith(self._client.proc_key), (  # noqa: S101
                "Wrong client prefix"
            )
        wire = self._wire(channel)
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
        await self._client.group_add(self._wire(group), self._wire(channel))

    async def group_discard(self, group: str, channel: str) -> None:
        self.require_valid_group_name(group)
        self.require_valid_channel_name(channel)
        await self._client.group_discard(self._wire(group), self._wire(channel))

    async def group_send(self, group: str, message: dict) -> None:
        self.require_valid_group_name(group)
        await self._client.group_send(self._wire(group), message, self._ttl_ms)

    async def flush(self) -> None:
        await self._client.flush()

    async def close(self) -> None:
        """Closes this process's broker connection. The next call reconnects."""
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
