"""Pluggable domain handlers for bus_router.py."""
from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol

from .pcc_bugs import PccBugHandler


class RouterHandler(Protocol):
    def matches_topic(self, topic: str) -> bool: ...
    def build_prompt_lines(self, event: dict[str, Any], seat: str, hop: int) -> list[str]: ...
    def pre_dispatch_guard(self, root: Path, ev: dict[str, Any], key: str, attempts: int) -> tuple[str | None, str]: ...
    def build_stranded_details(self, root: Path, ev: dict[str, Any], key: str, seat: str, detail: str) -> dict[str, str]: ...
    def reconcile_in_flight(self, root: Path, ev: dict[str, Any], key: str) -> str | None: ...
    def reconcile_dead_letter(self, root: Path, ev: dict[str, Any], key: str) -> str | None: ...
    def annotate_uncertain_failure(self, root: Path, ev: dict[str, Any], key: str, last_error: str) -> str: ...


HANDLERS: tuple[RouterHandler, ...] = (PccBugHandler(),)


def handler_for_topic(topic: str) -> RouterHandler | None:
    for handler in HANDLERS:
        if handler.matches_topic(topic):
            return handler
    return None
