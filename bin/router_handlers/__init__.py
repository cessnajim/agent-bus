"""Pluggable domain handlers for bus_router.py."""
from __future__ import annotations

from typing import Any

from .pcc_bugs import PccBugHandler

HANDLERS: tuple[Any, ...] = (PccBugHandler(),)


def handler_for_topic(topic: str) -> Any | None:
    for handler in HANDLERS:
        if handler.matches_topic(topic):
            return handler
    return None
