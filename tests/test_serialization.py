import msgpack
import pytest

from channels_tutti.core import pack, unpack

VALUES = [
    None,
    True,
    False,
    0,
    -1,
    127,
    128,
    -33,
    2**31,
    -(2**63),
    2**64 - 1,
    1.5,
    -0.0,
    float("inf"),
    "",
    "héllo",
    "x" * 40,
    "y" * 300,
    "z" * 70000,
    b"",
    b"\x00\xff",
    b"b" * 300,
    [],
    [1, "a", None],
    (1, 2),
    list(range(20)),
    {},
    {"type": "chat.message", "text": "hi", "n": 3},
    {"nested": {"deep": [{"x": b"y"}]}},
    {b"bytes-key": 1},
    {str(i): i for i in range(20)},
]


@pytest.mark.parametrize("value", VALUES, ids=repr)
def test_pack_matches_msgpack(value):
    assert pack(value) == msgpack.packb(value)


@pytest.mark.parametrize("value", VALUES, ids=repr)
def test_unpack_matches_msgpack(value):
    raw = msgpack.packb(value)
    assert unpack(raw) == msgpack.unpackb(raw)


@pytest.mark.parametrize(
    ("value", "error"),
    [
        ({1, 2}, TypeError),
        (object(), TypeError),
        (2**64, OverflowError),
        (-(2**63) - 1, OverflowError),
    ],
    ids=repr,
)
def test_pack_errors_match_msgpack(value, error):
    with pytest.raises(error):
        msgpack.packb(value)
    with pytest.raises(error):
        pack(value)


@pytest.mark.parametrize(
    ("raw", "match"),
    [
        (msgpack.packb({1: "x"}), "is not allowed for map key"),
        (msgpack.packb({None: 1}), "is not allowed for map key"),
        (b"\x01\x02", "extra data"),
        (b"\x92\x01", "incomplete input"),
        (b"\xa1\xff", "can't decode byte"),
    ],
    ids=repr,
)
def test_unpack_errors_match_msgpack(raw, match):
    with pytest.raises(ValueError, match=match):
        msgpack.unpackb(raw)
    with pytest.raises(ValueError, match=match):
        unpack(raw)


def nested(depth: int) -> list:
    value: list = []
    for _ in range(depth):
        value = [value]
    return value


def test_nesting_limit():
    # Lower than msgpack's 1024: deeper nesting overflows musl's 128 KiB thread stacks.
    assert pack(nested(256)) == msgpack.packb(nested(256))
    assert unpack(pack(nested(256))) == nested(256)
    with pytest.raises(ValueError, match="recursion limit exceeded"):
        pack(nested(257))
    with pytest.raises(ValueError, match="nesting too deep"):
        unpack(msgpack.packb(nested(257)))


def test_very_deep_input_fails_cleanly():
    raw = b"\x91" * 5000 + b"\x90"
    with pytest.raises(msgpack.exceptions.StackError):
        msgpack.unpackb(raw)
    with pytest.raises(ValueError, match="nesting too deep"):
        unpack(raw)
