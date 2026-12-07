"""Brokers for the Python tests: built once per session, started per test on demand."""

from __future__ import annotations

import os
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from channels_tutti import TuttiLayer

ROOT = Path(__file__).resolve().parent.parent
BROKER = ROOT / "target" / "debug" / "tutti-broker"


@pytest.fixture(scope="session")
def broker_binary() -> Path:
    subprocess.run(["cargo", "build", "--quiet", "-p", "tutti-broker"], cwd=ROOT, check=True)  # noqa: S607
    return BROKER


class Broker:
    """A broker process on a temporary Unix socket."""

    def __init__(self, binary: Path, args: list[str]) -> None:
        self._dir = tempfile.TemporaryDirectory(prefix="tutti-")
        self.socket = Path(self._dir.name) / "tutti.sock"
        self.host = f"unix://{self.socket}"
        self.proc = subprocess.Popen(  # noqa: S603
            [binary, "--listen", self.host, *args],
            env={**os.environ, "RUST_LOG": os.environ.get("RUST_LOG", "warn")},
        )
        deadline = time.monotonic() + 10
        while not self.socket.exists():
            if self.proc.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"broker didn't start: {args}")
            time.sleep(0.005)

    def stop(self) -> None:
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self._dir.cleanup()


def broker_args(
    prefix: str = "asgi",
    capacity: int | None = None,
    group_expiry: int | None = None,
    channel_capacity: dict[Any, int] | None = None,
) -> list[str]:
    """Broker flags for the broker-side TuttiLayer settings (deviation #3)."""
    args = []
    if capacity is not None:
        args += ["--default-capacity", str(capacity)]
    if group_expiry is not None:
        args += ["--group-expiry", str(group_expiry)]
    for pattern, n in (channel_capacity or {}).items():
        if not isinstance(pattern, str):
            raise TypeError("the Tutti broker takes glob patterns, not compiled regexes")
        wire = f"{prefix}.{pattern}" if prefix else pattern
        args += ["--capacity", f"{wire}={n}"]
    return args


@pytest.fixture
def start_broker(broker_binary: Path) -> Iterator[Callable[..., Broker]]:
    """`start_broker(*args)`: a broker with these flags, shared within the test."""
    brokers: dict[tuple[str, ...], Broker] = {}
    lock = threading.Lock()

    def start(*args: str) -> Broker:
        with lock:
            if args not in brokers:
                brokers[args] = Broker(broker_binary, list(args))
            return brokers[args]

    yield start
    for broker in brokers.values():
        broker.stop()


@pytest.fixture
def tutti_layer_factory(start_broker: Callable[..., Broker]) -> Callable[..., TuttiLayer]:
    """`tutti_layer_factory(**kwargs)`: a TuttiLayer on a broker configured to match.

    Takes channels_redis' layer kwargs. Calls with the same broker-side settings share
    one broker, so layers in one test can talk to each other. Safe from any thread.
    """

    def factory(**kwargs: Any) -> TuttiLayer:
        names = ("prefix", "capacity", "group_expiry", "channel_capacity")
        broker_kwargs = {k: kwargs[k] for k in names if k in kwargs}
        broker = start_broker(*broker_args(**broker_kwargs))
        return TuttiLayer(hosts=[broker.host], **kwargs)

    return factory


@pytest.fixture
def tutti_layer(tutti_layer_factory: Callable[..., TuttiLayer]) -> TuttiLayer:
    return tutti_layer_factory()
