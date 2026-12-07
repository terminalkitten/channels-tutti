from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.http import HttpRequest, HttpResponse, JsonResponse
from django.shortcuts import render
from django.views.decorators.csrf import csrf_exempt


def room(request: HttpRequest, room: str) -> HttpResponse:
    return render(request, "chat/room.html", {"room": room, "layer": settings.TEST_LAYER})


@csrf_exempt
def trigger(request: HttpRequest, room: str) -> JsonResponse:
    """Send a chat message to a room from a plain sync view, as real projects do.

    The text is ``?text=`` (GET) or the request body (POST), default ``"triggered"``.
    """
    if request.method == "POST":
        text = request.body.decode() or "triggered"
    else:
        text = request.GET.get("text", "triggered")
    layer = get_channel_layer()
    if layer is None:
        raise ImproperlyConfigured("CHANNEL_LAYERS has no default layer")
    async_to_sync(layer.group_send)(f"chat.{room}", {"type": "chat.message", "text": text})
    return JsonResponse({"room": room, "text": text})
