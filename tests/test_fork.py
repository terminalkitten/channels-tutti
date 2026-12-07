"""fork() after using the layer, as gunicorn and uvicorn workers do: both sides work."""

import subprocess
import sys

SCRIPT = r"""
import asyncio, os, sys
from channels_tutti import TuttiLayer

layer = TuttiLayer(hosts=[sys.argv[1]])

async def round_trip(tag):
    channel = await layer.new_channel()
    await layer.send(channel, {"type": tag})
    got = await asyncio.wait_for(layer.receive(channel), 5)
    assert got == {"type": tag}, (tag, got)
    await layer.group_add(f"forked.{tag}", channel)
    await layer.group_send(f"forked.{tag}", {"type": tag + ".group"})
    got = await asyncio.wait_for(layer.receive(channel), 5)
    assert got == {"type": tag + ".group"}, (tag, got)
    await layer.send("shared", {"type": tag})
    return layer._client.proc_key

parent_key = asyncio.run(round_trip("before"))
pid = os.fork()
if pid == 0:
    try:
        child_key = asyncio.run(round_trip("child"))
        assert child_key != parent_key, "the child has its own connection"
    except BaseException as e:
        print(f"child failed: {e!r}", flush=True)
        os._exit(1)
    os._exit(0)
assert asyncio.run(round_trip("parent")) == parent_key, "the parent keeps its connection"
_, status = os.waitpid(pid, 0)
assert os.waitstatus_to_exitcode(status) == 0, "child failed"

async def drain():
    return sorted([(await layer.receive("shared"))["type"] for _ in range(3)])

assert asyncio.run(asyncio.wait_for(drain(), 5)) == ["before", "child", "parent"]
print("ok", flush=True)
"""


def test_layer_works_on_both_sides_of_a_fork(start_broker):
    broker = start_broker()
    out = subprocess.run(  # noqa: S603
        [sys.executable, "-c", SCRIPT, broker.host],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert out.returncode == 0, out.stdout + out.stderr
    assert out.stdout.strip().endswith("ok")
