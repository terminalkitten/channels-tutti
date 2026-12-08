"""channels_redis reference suite: ``make_layer`` tests run per backend in ``BACKENDS``.

The Redis backends run only with ``TUTTI_TEST_REDIS=1`` (``just test-redis``).

``@pytest.mark.deviation(N)`` is ``xfail(strict=True)`` on ``[tutti]`` only (PLAN.md §13).
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from typing import Any

import pytest
import redis
from channels_redis.core import RedisChannelLayer
from channels_redis.pubsub import RedisPubSubChannelLayer

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6380")
WITH_REDIS = os.environ.get("TUTTI_TEST_REDIS") == "1"
DEFAULT_BACKENDS = ("tutti", "redis")

LayerFactory = Callable[..., Any]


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
        if backend.startswith("redis") and not WITH_REDIS:
            continue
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
    """``make_layer(**kwargs)``: a layer for the current backend, from channels_redis kwargs."""
    if backend == "tutti":
        yield request.getfixturevalue("tutti_layer_factory")
        return

    layer_class = RedisPubSubChannelLayer if backend == "redis-pubsub" else RedisChannelLayer
    prefixes = {"asgi"}

    def factory(**kwargs: Any) -> RedisChannelLayer | RedisPubSubChannelLayer:
        prefixes.add(kwargs.get("prefix", "asgi"))
        return layer_class(hosts=[REDIS_URL], **kwargs)

    _flush_redis(prefixes)
    yield factory
    _flush_redis(prefixes)


@pytest.fixture
def layer(make_layer: LayerFactory) -> Any:
    return make_layer()
