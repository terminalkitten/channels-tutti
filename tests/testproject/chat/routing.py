from django.urls import path

from chat.consumers import (
    WORKER_CHANNEL,
    ChatConsumer,
    DemoConsumer,
    JsonEchoConsumer,
    StreamConsumer,
    SyncChatConsumer,
    WorkerConsumer,
)

websocket_urlpatterns = [
    path("ws/chat/<str:room>/", ChatConsumer.as_asgi()),
    path("ws/sync-chat/<str:room>/", SyncChatConsumer.as_asgi()),
    path("ws/echo/", JsonEchoConsumer.as_asgi()),
    path("ws/stream/<str:room>/", StreamConsumer.as_asgi()),
    path("ws/demo/<str:channels>/", DemoConsumer.as_asgi()),
]

channel_routes = {
    WORKER_CHANNEL: WorkerConsumer.as_asgi(),
}
