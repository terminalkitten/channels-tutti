import pytest
from channels.testing import WebsocketCommunicator

from testproject.asgi import application


@pytest.fixture(autouse=True)
def inmemory_layer(settings):
    # ponytail: inmemory until TuttiLayer works (Phase 2), then parametrize per layer.
    settings.CHANNEL_LAYERS = {"default": {"BACKEND": "channels.layers.InMemoryChannelLayer"}}


async def test_chat_group_fan_out():
    alice = WebsocketCommunicator(application, "/ws/chat/lobby/")
    bob = WebsocketCommunicator(application, "/ws/chat/lobby/")
    assert (await alice.connect())[0]
    assert (await bob.connect())[0]

    await alice.send_to(text_data="hi")

    assert await alice.receive_json_from() == {"text": "hi"}
    assert await bob.receive_json_from() == {"text": "hi"}
    await alice.disconnect()
    await bob.disconnect()


def test_room_page(client):
    response = client.get("/chat/lobby/")
    assert response.status_code == 200
    assert b"/ws/chat/" in response.content
