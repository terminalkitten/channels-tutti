"""The test project under real ASGI servers, two processes each, with real WebSockets.

Two separate server processes per server rather than `--workers 2`: Uvicorn on macOS
hands every connection to one worker, which wouldn't prove cross-process delivery.
"""

import asyncio
import contextlib
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
from websockets.asyncio.client import connect

PROJECT = Path(__file__).parent / "testproject"
BIN = Path(sys.executable).parent
APP = "testproject.asgi:application"
SERVERS = {
    "uvicorn": lambda port: [BIN / "uvicorn", APP, "--port", str(port), "--log-level", "warning"],
    "daphne": lambda port: [BIN / "daphne", "-p", str(port), APP],
    "granian": lambda port: [
        *(BIN / "granian", "--interface", "asgi", "--port", str(port)),
        *("--log-level", "warning", APP),
    ],
}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_listening(port: int, proc: subprocess.Popen, timeout: float = 20) -> None:
    deadline = time.monotonic() + timeout
    while True:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        if proc.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError(f"server on {port} didn't start")
        time.sleep(0.05)


@pytest.fixture(params=list(SERVERS))
def servers(request, start_broker):
    broker = start_broker()
    env = {**os.environ, "TUTTI_TEST_LAYER": "tutti", "TUTTI_TEST_SOCKET": str(broker.socket)}
    ports = [free_port(), free_port()]
    procs = [
        subprocess.Popen(  # noqa: S603
            SERVERS[request.param](port), cwd=PROJECT, env=env, stderr=subprocess.DEVNULL
        )
        for port in ports
    ]
    try:
        for port, proc in zip(ports, procs, strict=True):
            wait_listening(port, proc)
        yield broker, ports
    finally:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


async def texts(ws, n: int, timeout: float = 5) -> list[str]:
    return [json.loads(await asyncio.wait_for(ws.recv(), timeout))["text"] for _ in range(n)]


async def chat_round(clients, tag: str) -> None:
    for i, ws in enumerate(clients):
        await ws.send(f"{tag}-{i}")
    expected = sorted(f"{tag}-{i}" for i in range(len(clients)))
    for ws in clients:
        assert sorted(await texts(ws, len(clients))) == expected


async def test_chat_across_processes_survives_a_broker_restart(servers):
    broker, ports = servers
    async with contextlib.AsyncExitStack() as stack:
        clients = [
            await stack.enter_async_context(connect(f"ws://127.0.0.1:{port}/ws/chat/live/"))
            for port in ports
            for _ in range(2)
        ]
        await asyncio.sleep(0.2)  # every consumer has joined the group
        await chat_round(clients, "before")

        broker.restart(hard=True)

        # Reconnects and group re-adds happen in the background: probe until a message
        # from the first client reaches everyone, then drain the stragglers.
        deadline = time.monotonic() + 15
        while True:
            assert time.monotonic() < deadline, "chat didn't recover after the restart"
            await clients[0].send("probe")
            try:
                for ws in clients:
                    await texts(ws, 1, timeout=0.5)
                break
            except TimeoutError:
                continue
        await asyncio.sleep(0.5)
        for ws in clients:
            with contextlib.suppress(TimeoutError):
                while True:
                    await asyncio.wait_for(ws.recv(), 0.1)

        await chat_round(clients, "after")
