from channels_tutti import TuttiLayer, _core


def test_native_module_loads():
    assert _core.PROTOCOL_VERSION == 1


def test_layer_accepts_config():
    layer = TuttiLayer(hosts=["unix:///tmp/x.sock"], prefix="p", secret_file="/run/secrets/t")
    assert layer.hosts == ["unix:///tmp/x.sock"]
    assert layer.extensions == ["groups", "flush"]
