"""Small subprocess probes used by SLO measurements.

Keeping the probe code in a module avoids fragile ``python -c`` quoting and
makes the fresh-process recovery/memory measurements reproducible.
"""

from __future__ import annotations

import json
import resource
import sys
import time

from .engine import DaxStore


def recovery_probe(path: str) -> dict:
    started = time.perf_counter()
    store = DaxStore.open(path)
    elapsed = time.perf_counter() - started
    detail = {
        "open_s": elapsed,
        "seq": store.seq,
        "txn_id": store.txn_id,
        "length_pages": store.length_pages,
        "root_offset": store.root_offset,
    }
    store.close()
    return detail


def memory_probe(path: str, read_pages: int = 32) -> dict:
    store = DaxStore.open(path)
    try:
        for page in range(read_pages):
            store.read_page(page % 64)
        rss_kb = 0
        hwm_kb = 0
        with open("/proc/self/status", "r", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    rss_kb = int(line.split()[1])
                elif line.startswith("VmHWM:"):
                    hwm_kb = int(line.split()[1])
        return {
            "rss_kb": rss_kb,
            "hwm_kb": hwm_kb,
            "maxrss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "length": store.length_pages,
            "slots": store.arena_slots,
        }
    finally:
        store.close()


def main(argv: list[str] | None = None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    if len(args) < 2:
        print("usage: python -m dax_recovery.probes {recovery|memory} PATH", file=sys.stderr)
        return 2
    kind, path = args[0], args[1]
    if kind == "recovery":
        detail = recovery_probe(path)
    elif kind == "memory":
        detail = memory_probe(path)
    else:
        print(f"unknown probe {kind!r}", file=sys.stderr)
        return 2
    print(json.dumps(detail))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
