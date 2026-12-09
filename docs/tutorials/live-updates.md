---
title: Live news on every page
description: Build a small Django site that pushes news to every open page, across two app processes.
sidebar:
  order: 1
---

In this tutorial you build *newsroom*, a Django site with one page. A management command
announces news, and every open page shows it at once, whichever app process its WebSocket is
on. It takes about ten minutes.

The next two tutorials build on this project.

## Create the project

You need [uv](https://docs.astral.sh/uv/). Create the project and add Django, Channels,
uvicorn and tutti:

```sh
mkdir newsroom && cd newsroom
uv init --bare
uv add --prerelease=allow "channels-tutti[broker]" django channels "uvicorn[standard]"
uv run django-admin startproject newsroom .
uv run python manage.py startapp news
```

`channels-tutti[broker]` brings the layer and the `tutti-broker` binary. `--prerelease=allow`
lets uv pick a release candidate.

## Configure Django

In `newsroom/settings.py`, add `channels` and `news` to `INSTALLED_APPS`:

```python
INSTALLED_APPS = [
    ...
    "channels",
    "news",
]
```

and point Channels at tutti, at the end of the file:

```python
ASGI_APPLICATION = "newsroom.asgi.application"

CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels_tutti.TuttiLayer",
        "CONFIG": {"hosts": ["unix:///tmp/tutti.sock"]},
    }
}
```

## Write the consumer

Each open page holds a WebSocket, and each WebSocket is a consumer with a channel of its own.
The consumer joins the group `news` when the page connects. Create `news/consumers.py`:

```python
from channels.generic.websocket import AsyncJsonWebsocketConsumer


class NewsConsumer(AsyncJsonWebsocketConsumer):
    async def connect(self):
        await self.channel_layer.group_add("news", self.channel_name)
        await self.accept()

    async def disconnect(self, code):
        await self.channel_layer.group_discard("news", self.channel_name)

    async def news_update(self, event):
        await self.send_json({"text": event["text"]})
```

A message with `"type": "news.update"` runs `news_update()`: Channels swaps the dot for an
underscore.

Route WebSockets to it in `newsroom/asgi.py`:

```python
import os

from django.core.asgi import get_asgi_application

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "newsroom.settings")
django_asgi_app = get_asgi_application()

from channels.routing import ProtocolTypeRouter, URLRouter
from django.urls import path

from news.consumers import NewsConsumer

application = ProtocolTypeRouter({
    "http": django_asgi_app,
    "websocket": URLRouter([path("ws/news/", NewsConsumer.as_asgi())]),
})
```

Django has to be set up before the consumer is imported, so those imports come after
`get_asgi_application()`.

## Add the page

Create `news/templates/news/index.html`:

```html
<!doctype html>
<title>Newsroom</title>
<h1>Live news</h1>
<ul id="news"></ul>
<script>
  const socket = new WebSocket(`ws://${location.host}/ws/news/`);
  socket.onmessage = (event) => {
    const item = document.createElement("li");
    item.textContent = JSON.parse(event.data).text;
    document.getElementById("news").prepend(item);
  };
</script>
```

Serve it from `news/views.py`:

```python
from django.shortcuts import render


def index(request):
    return render(request, "news/index.html")
```

and replace `newsroom/urls.py` with:

```python
from django.urls import path

from news.views import index

urlpatterns = [path("", index)]
```

## Add the announce command

Any Django code can send to the group: a view, a signal, a Celery task. Here it's a
management command. Create `news/management/commands/announce.py`:

```python
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from django.core.management.base import BaseCommand


class Command(BaseCommand):
    help = "Sends a news item to every open page."

    def add_arguments(self, parser):
        parser.add_argument("text")

    def handle(self, text, **options):
        async_to_sync(get_channel_layer().group_send)(
            "news", {"type": "news.update", "text": text}
        )
```

## Run it

Start the broker in one terminal:

```sh
uv run tutti-broker --listen unix:///tmp/tutti.sock
```

Then start two app processes, each in its own terminal, as a real deployment would run
several:

```sh
uv run uvicorn newsroom.asgi:application --port 8000
```

```sh
uv run uvicorn newsroom.asgi:application --port 8001
```

Open <http://127.0.0.1:8000/> and <http://127.0.0.1:8001/> side by side, and announce
something from a fifth terminal:

```sh
uv run python manage.py announce "tutti is up"
```

Both pages show the news at once. The command ran in its own process, and the two pages are
on different app processes: the broker routed the message to both.

## Next

- [Newsletters that survive a restart](jobs-that-survive-a-restart.md): a background worker,
  and `--persist`.
- [How fast is it?](how-fast-is-it.md): push news to 200 sockets and measure it.
