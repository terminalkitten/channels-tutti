from django.conf import settings
from django.http import HttpRequest, HttpResponse
from django.shortcuts import render


def room(request: HttpRequest, room: str) -> HttpResponse:
    return render(request, "chat/room.html", {"room": room, "layer": settings.TEST_LAYER})
