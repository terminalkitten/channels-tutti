from django.urls import path
from django.views.generic import RedirectView

from chat import views

urlpatterns = [
    path("", RedirectView.as_view(url="/chat/lobby/")),
    path("chat/<str:room>/", views.room, name="chat-room"),
    path("trigger/<str:room>/", views.trigger, name="chat-trigger"),
]
