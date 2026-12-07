"""Fixtures for the channels_redis reference suite (PLAN.md §10.2).

Every test that uses ``make_layer`` (or a fixture built on it) runs once per backend:

- ``tutti``: ``TuttiLayer`` from the ``tutti_layer_factory`` fixture in ``tests/conftest.py``.
- ``redis``: ``channels_redis.core.RedisChannelLayer``.
- ``redis-pubsub``: ``channels_redis.pubsub.RedisPubSubChannelLayer``, only for modules that set
  ``BACKENDS`` to include it (the ported pubsub tests).

A module picks its backends with a module-level ``BACKENDS`` tuple. A test marked
``@pytest.mark.deviation(N)`` is ``xfail(strict=True)`` on ``[tutti]`` only (PLAN.md §13).
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from typing import Any

import pytest
import redis
from channels.layers import BaseChannelLayer
from channels_redis.core import RedisChannelLayer
from channels_redis.pubsub import RedisPubSubChannelLayer

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6380")
DEFAULT_BACKENDS = ("tutti", "redis")

LayerFactory = Callable[..., Any]

_redis_error: str | None = None
_redis_checked = False


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "deviation(n): known deviation #n from channels_redis (PLAN.md §13); "
        "the [tutti] variant is xfail(strict=True)",
    )


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    if "backend" not in metafunc.fixturenames:
        return
    backends = getattr(metafunc.module, "BACKENDS", DEFAULT_BACKENDS)
    deviation = metafunc.definition.get_closest_marker("deviation")
    params = []
    for backend in backends:
        marks = []
        if backend == "tutti" and deviation is not None:
            number = deviation.args[0]
            marks.append(pytest.mark.xfail(strict=True, reason=f"deviation #{number}"))
        params.append(pytest.param(backend, id=backend, marks=marks))
    metafunc.parametrize("backend", params, indirect=True)


@pytest.fixture
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _redis_client() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL, socket_connect_timeout=2)


def _require_redis() -> None:
    """Skip (or fail, with TUTTI_REQUIRE_REDIS=1) when no Redis server is reachable."""
    global _redis_checked, _redis_error
    if not _redis_checked:
        _redis_checked = True
        client = _redis_client()
        try:
            client.ping()
        except redis.RedisError as exc:
            _redis_error = f"Redis not reachable at {REDIS_URL} ({exc}); set REDIS_URL"
        finally:
            client.close()
    if _redis_error is not None:
        if os.environ.get("TUTTI_REQUIRE_REDIS") == "1":
            pytest.fail(f"{_redis_error} (TUTTI_REQUIRE_REDIS=1)", pytrace=False)
        pytest.skip(_redis_error)


def _flush_redis(prefixes: set[str]) -> None:
    client = _redis_client()
    try:
        for prefix in prefixes:
            keys = list(client.scan_iter(match=f"{prefix}*", count=1000))
            if keys:
                client.delete(*keys)
    finally:
        client.close()


@pytest.fixture
def make_layer(request: pytest.FixtureRequest, backend: str) -> Iterator[LayerFactory]:
    """``make_layer(**kwargs)`` builds a layer for the current backend.

    kwargs are the channels_redis ones (capacity, expiry, group_expiry, channel_capacity,
    prefix). For ``tutti`` they go to ``tutti_layer_factory``, which configures the broker.
    """
    if backend == "tutti":
        yield request.getfixturevalue("tutti_layer_factory")
        return

    _require_redis()
    layer_class = RedisPubSubChannelLayer if backend == "redis-pubsub" else RedisChannelLayer
    prefixes = {"asgi"}

    def factory(**kwargs: Any) -> BaseChannelLayer:
        prefixes.add(kwargs.get("prefix", "asgi"))
        return layer_class(hosts=[REDIS_URL], **kwargs)

    _flush_redis(prefixes)
    yield factory
    _flush_redis(prefixes)


@pytest.fixture
def layer(make_layer: LayerFactory) -> Any:
    """A layer with default settings."""
    return make_layer()
