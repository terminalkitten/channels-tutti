"""Tutti: a fast Rust-powered channel layer for Django Channels."""

from importlib.metadata import version

from channels_tutti.layer import TuttiLayer

__all__ = ["TuttiLayer"]
__version__ = version("channels-tutti")
