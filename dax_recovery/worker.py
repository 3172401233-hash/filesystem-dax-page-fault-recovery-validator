"""Subprocess worker used by the fault-injection and multi-process campaigns.

Run as::

    python3 -m dax_recovery.worker --job job.json

The job JSON selects the mode:

* ``{"mode": "engine", "store": PATH, "receipts": PATH, "txns": [...]}``
* ``{"mode": "naive", ...}`` (see :mod:`dax_recovery.naive`)

A transaction may carry a ``crash`` spec; the worker installs the matching
fault hook and the engine kills the process with SIGKILL at the point.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import traceback
from typing import Any

from .engine import DaxStore
from .faults import make_fault_hook
from .naive import run_naive_worker
from .oracle import pattern_payload


def _page_bytes(spec: dict[str, Any], txn_id: int, page_id: int) -> bytes:
    if "hex" in spec:
        return bytes.fromhex(spec["hex"])
    if "text" in spec:
        raw = spec["text"].encode("utf-8")
        if len(raw) > 4096:
            raise ValueError("text payload too large")
        return raw + b"\x00" * (4096 - len(raw))
    return pattern_payload(
        txn_id,
        page_id,
        worker_id=int(spec.get("worker", 0)),
        local_seq=int(spec.get("seq", 0)),
        nonce=int(spec.get("nonce", 0)),
    )


def _append_receipt(receipts_path: str | None, receipt: dict[str, Any]) -> None:
    if not receipts_path:
        return
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
    fd = os.open(receipts_path, flags, 0o644)
    try:
        line = json.dumps(receipt, separators=(",", ":")) + "\n"
        os.write(fd, line.encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)


def run_engine_job(job: dict[str, Any]) -> dict[str, Any]:
    store_path = job["store"]
    receipts_path = job.get("receipts")
    worker_id = int(job.get("worker_id", 0))
    store = DaxStore.open(store_path) if os.path.exists(store_path) else DaxStore.create(
        store_path, arena_slots=int(job.get("arena_slots", 8192))
    )
    committed: list[dict[str, Any]] = []
    try:
        for txn in job.get("txns", []):
            txn_id = int(txn["txn_id"])
            crash = txn.get("crash")
            hook = make_fault_hook(crash)
            flush_mode = "per_page" if crash and crash.get("point") == "msync_data" else "coalesced"
            inject_torn_root = bool(crash and crash.get("point") == "root_half")
            mutations = []
            receipt_pages = []
            for page_spec in txn["pages"]:
                pid = int(page_spec["page"])
                data = _page_bytes(page_spec, txn_id, pid)
                offset = int(page_spec.get("offset", 0))
                mutations.append((pid, offset, data))
                receipt_pages.append(
                    {
                        "page": pid,
                        "worker": int(page_spec.get("worker", worker_id)),
                        "seq": int(page_spec.get("seq", txn.get("local_seq", 0))),
                        "nonce": int(page_spec.get("nonce", 0)),
                    }
                )
            info = store.commit(
                mutations,
                txn_id=txn_id,
                length_pages=txn.get("length_pages"),
                fault=hook,
                flush_mode=flush_mode,
                inject_torn_root=inject_torn_root,
            )
            receipt = {
                "worker": worker_id,
                "seq": info.seq,
                "txn_id": txn_id,
                "length_pages": info.length_pages,
                "pages": receipt_pages,
            }
            _append_receipt(receipts_path, receipt)
            committed.append({"txn_id": txn_id, "seq": info.seq})
            if crash and crash.get("point") == "after_receipt":
                from .faults import hard_crash

                hard_crash()
        return {"ok": True, "worker_id": worker_id, "committed": committed}
    finally:
        store.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="dax_recovery fault-injection worker")
    parser.add_argument("--job", required=True, help="path to job JSON file")
    args = parser.parse_args(argv)
    with open(args.job, "r", encoding="utf-8") as handle:
        job = json.load(handle)
    try:
        mode = job.get("mode", "engine")
        if mode == "engine":
            result = run_engine_job(job)
        elif mode == "naive":
            result = run_naive_worker(job)
        else:
            raise ValueError(f"unknown worker mode {mode!r}")
        print(json.dumps(result))
        return 0
    except Exception:  # noqa: BLE001 - report worker-side failure to stderr
        traceback.print_exc()
        return 2


if __name__ == "__main__":
    sys.exit(main())
