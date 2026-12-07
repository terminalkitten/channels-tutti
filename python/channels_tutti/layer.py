from __future__ import annotations

from channels.layers import BaseChannelLayer


class TuttiLayer(BaseChannelLayer):
    """Channel layer backed by a Tutti broker.

    Stub until Phase 2: it accepts the config but every operation raises.
    """

    extensions = ["groups", "flush"]  # noqa: RUF012 (matches BaseChannelLayer)

    def __init__(
        self,
        hosts: tuple[str, ...] | list[str] = ("unix:///run/tutti.sock",),
        prefix: str = "asgi",
        expiry: int = 60,
        group_expiry: int = 86400,
        capacity: int = 100,
        channel_capacity: dict[str, int] | None = None,
        secret: bytes | str | None = None,
        secret_file: str | None = None,
        tls: dict[str, str] | None = None,
        connect_timeout: float = 5.0,
    ) -> None:
        super().__init__(expiry=expiry, capacity=capacity, channel_capacity=channel_capacity)
        self.hosts = list(hosts)
        self.prefix = prefix
        self.group_expiry = group_expiry
        self.secret = secret
        self.secret_file = secret_file
        self.tls = tls
        self.connect_timeout = connect_timeout

    async def send(self, channel: str, message: dict) -> None:
        raise NotImplementedError

    async def receive(self, channel: str) -> dict:
        raise NotImplementedError

    async def new_channel(self, prefix: str = "specific.") -> str:
        raise NotImplementedError

    async def group_add(self, group: str, channel: str) -> None:
        raise NotImplementedError

    async def group_discard(self, group: str, channel: str) -> None:
        raise NotImplementedError

    async def group_send(self, group: str, message: dict) -> None:
        raise NotImplementedError

    async def flush(self) -> None:
        raise NotImplementedError
