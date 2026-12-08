"""Fault injection primitives shared by the worker and the test harness."""

from __future__ import annotations

import os
import signal
from typing import Any, Callable


class FaultInjected(RuntimeError):
    """Raised by in-process fault hooks to simulate a crash point."""

    def __init__(self, point: str, info: dict[str, Any] | None = None):
        super().__init__(f"fault injected at {point}: {info or {}}")
        self.point = point
        self.info = info or {}


def hard_crash() -> None:
    """Kill the current process with SIGKILL, mimicking a hard process crash.

    No Python cleanup runs: flock is released by the kernel and mmap pages are
    left exactly as the fault point left them.
    """

    os.kill(os.getpid(), signal.SIGKILL)
    os._exit(137)  # pragma: no cover - SIGKILL is delivered first


FaultHook = Callable[[str, dict[str, Any]], None]


def make_fault_hook(spec: dict[str, Any] | None) -> FaultHook | None:
    """Build an engine fault hook from a JSON crash specification.

    spec::
        {"point": "msync_data", "after_pages": 2, "mode": "kill"}

    ``point`` names an engine hook point (see :meth:`DaxStore.commit`).  For
    ``msync_data``, ``after_pages`` is the number of data pages flushed before
    the crash (a partial msync).  ``mode="kill"`` (default) sends SIGKILL to
    the worker; ``mode="raise"`` raises :class:`FaultInjected` for in-process
    tests.
    """

    if not spec:
        return None

    point = spec["point"]
    after_pages = spec.get("after_pages")
    mode = spec.get("mode", "kill")

    def hook(actual_point: str, info: dict[str, Any]) -> None:
        if actual_point != point:
            return
        if point == "msync_data" and after_pages is not None:
            flushed = int(info.get("index", 0)) + 1
            if flushed != int(after_pages):
                return
        if mode == "raise":
            raise FaultInjected(actual_point, info)
        hard_crash()

    return hook


CRASH_POINTS = (
    "txn_begin",
    "data_staged",
    "msync_data",
    "tree_staged",
    "staged_flushed",
    "root_half",
    "root_before_flush",
    "root_flushed",
    "after_receipt",
)
