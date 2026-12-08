import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

SECRET_KEY = "testproject-not-secret"
DEBUG = True
ALLOWED_HOSTS = ["*"]

INSTALLED_APPS = [
    "daphne",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "channels",
    "chat",
]

MIDDLEWARE = [
    "django.middleware.common.CommonMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
]

ROOT_URLCONF = "testproject.urls"
ASGI_APPLICATION = "testproject.asgi.application"

TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "APP_DIRS": True,
    },
]

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": BASE_DIR / "db.sqlite3",
    }
}

USE_TZ = True

TEST_LAYER = os.environ.get("TUTTI_TEST_LAYER", "tutti")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6380")

# Room for the demo's bursts on every layer; the broker gets --default-capacity to match.
CAPACITY = 10_000

_tutti_config: dict = {
    "hosts": ["unix://" + os.environ.get("TUTTI_TEST_SOCKET", "./tmp/tutti.sock")],
    "capacity": CAPACITY,
}

_LAYERS = {
    "tutti": {"BACKEND": "channels_tutti.TuttiLayer", "CONFIG": _tutti_config},
    "redis": {
        "BACKEND": "channels_redis.core.RedisChannelLayer",
        "CONFIG": {"hosts": [REDIS_URL], "capacity": CAPACITY},
    },
    "redis-pubsub": {
        "BACKEND": "channels_redis.pubsub.RedisPubSubChannelLayer",
        "CONFIG": {"hosts": [REDIS_URL]},
    },
    "inmemory": {
        "BACKEND": "channels.layers.InMemoryChannelLayer",
        "CONFIG": {"capacity": CAPACITY},
    },
}

try:
    CHANNEL_LAYERS = {"default": _LAYERS[TEST_LAYER]}
except KeyError:
    raise ValueError(
        f"TUTTI_TEST_LAYER={TEST_LAYER!r}, expected one of {', '.join(_LAYERS)}"
    ) from None
