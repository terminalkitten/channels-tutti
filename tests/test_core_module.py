import pytest

from channels_tutti import TuttiLayer, core


def test_native_module_loads():
    assert core.PROTOCOL_VERSION == 1


def test_layer_accepts_config():
    layer = TuttiLayer(hosts="unix:///tmp/x.sock", prefix="p")
    assert layer.hosts == ["unix:///tmp/x.sock"]
    assert layer.extensions == ["groups", "flush"]


def test_prefix_must_be_a_str():
    with pytest.raises(AssertionError, match="Prefix must be unicode"):
        TuttiLayer(prefix=b"asgi")  # ty: ignore[invalid-argument-type]
