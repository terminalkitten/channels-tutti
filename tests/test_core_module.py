import pytest

from channels_tutti import TuttiLayer, _core


def test_native_module_loads():
    assert _core.PROTOCOL_VERSION == 1


def test_layer_accepts_config():
    layer = TuttiLayer(hosts="unix:///tmp/x.sock", prefix="p")
    assert layer.hosts == ["unix:///tmp/x.sock"]
    assert layer.extensions == ["groups", "flush"]


def test_secret_isnt_supported_yet(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("s3cret\n")
    with pytest.raises(NotImplementedError):
        TuttiLayer(hosts=["unix:///tmp/x.sock"], secret_file=str(secret))


def test_prefix_must_be_a_str():
    with pytest.raises(TypeError):
        TuttiLayer(prefix=b"asgi")  # ty: ignore[invalid-argument-type]
