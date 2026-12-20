"""Expose the build version when available in this checkout."""

from __future__ import annotations

from importlib import import_module

try:
    __version__ = import_module("._version", __package__).__version__
except ModuleNotFoundError as exc:
    if exc.name != f"{__package__}._version":
        raise
    __version__ = "unknown"
