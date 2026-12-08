"""Reference buggy DAX protocol used as the validator's negative control.

This module deliberately implements the anti-pattern described in the incident:

* the DAX data file is mmap'd and pages are overwritten in place;
* the authoritative length is a single un-CRC'd word in a metadata file and is
  published without an atomic dual-slot commit;
* page flushes are a per-page ``msync`` loop that a crash can interrupt after a
  subset;
* recovery trusts the length word and has no per-page committed/uncommitted
  distinction, so zeroed tail pages and older-generation pages can both be
  presented as current.

The acceptance runner executes these scenarios in real worker subprocesses and
kills them with ``SIGKILL`` at the fault point, then runs the same oracle used
for :class:`~dax_recovery.engine.DaxStore`.  The negative control must produce
detected ``tail_hole`` / ``stale_resurrection`` violations; otherwise the
validation campaign would be toothless.
"""

from __future__ import annotations

import os
import struct
from dataclasses import dataclass, field

from .backend import MmapFile
from .faults import hard_crash
from .format import PAGE_SIZE
from .oracle import classify_raw_page, pattern_payload

META_LENGTH_OFF = 0
MARKER_RING_OFF = 64
MARKER_SIZE = 64
MARKER_MAGIC = 0x4B52414D  # b"MARK"
MARKER_STRUCT = struct.Struct("<IQQQI")  # magic, txn_id, length_pages, seq, crc

GENESIS_TXN = 100
EXTENSION_TXN = 200


@dataclass
class NaiveInspection:
    scenario: str
    declared_length_pages: int
    expected_txn: int
    classifications: dict[int, str] = field(default_factory=dict)
    tail_holes: list[int] = field(default_factory=list)
    stale_pages: list[int] = field(default_factory=list)
    current_pages: list[int] = field(default_factory=list)
    unrecognized: list[int] = field(default_factory=list)

    @property
    def violation_count(self) -> int:
        return len(self.tail_holes) + len(self.stale_pages) + len(self.unrecognized)

    def as_dict(self) -> dict:
        return {
            "scenario": self.scenario,
            "declared_length_pages": self.declared_length_pages,
            "expected_txn": self.expected_txn,
            "tail_holes": self.tail_holes,
            "stale_pages": self.stale_pages,
            "current_pages": self.current_pages,
            "unrecognized": self.unrecognized,
            "classifications": {str(k): v for k, v in self.classifications.items()},
            "violation_count": self.violation_count,
        }


def _paths(directory: str) -> tuple[str, str]:
    return os.path.join(directory, "naive-data.dax"), os.path.join(directory, "naive-meta.bin")


def _write_length(meta: MmapFile, length_pages: int) -> None:
    meta.write(META_LENGTH_OFF, struct.pack("<Q", length_pages))
    meta.msync(META_LENGTH_OFF, PAGE_SIZE)


def _write_marker(meta: MmapFile, slot: int, txn_id: int, length_pages: int, seq: int) -> None:
    record = MARKER_STRUCT.pack(MARKER_MAGIC, txn_id, length_pages, seq, 0)
    off = MARKER_RING_OFF + slot * MARKER_SIZE
    meta.write(off, record)
    meta.msync(off & ~(PAGE_SIZE - 1), PAGE_SIZE)


def inspect_naive_dir(directory: str, scenario: str) -> NaiveInspection:
    """Reopen the crashed naive files and classify every visible page."""

    data_path, meta_path = _paths(directory)
    data = MmapFile(data_path)
    meta = MmapFile(meta_path)
    try:
        length_pages = struct.unpack_from("<Q", meta.read(META_LENGTH_OFF, 8), 0)[0]
        expected_txn = EXTENSION_TXN
        result = NaiveInspection(scenario=scenario, declared_length_pages=length_pages,
                                 expected_txn=expected_txn)
        for pid in range(length_pages):
            page = data.read(pid * PAGE_SIZE, PAGE_SIZE)
            kind = classify_raw_page(page, expected_txn)
            result.classifications[pid] = kind
            if kind == "tail_hole":
                result.tail_holes.append(pid)
            elif kind == "stale_resurrection":
                result.stale_pages.append(pid)
            elif kind == "current":
                result.current_pages.append(pid)
            else:
                result.unrecognized.append(pid)
        return result
    finally:
        data.close()
        meta.close()


def run_naive_worker(job: dict) -> dict:
    """Execute a scripted naive incident scenario inside a worker process.

    The scenario always ends with ``SIGKILL`` at the injected crash point; the
    return value is only reached for configurations that disable the kill.
    """

    directory = job["dir"]
    scenario = job.get("scenario", "early_length_tail_hole")
    crash_after_pages = int(job.get("crash_after_pages", 3))
    os.makedirs(directory, exist_ok=True)
    data_path, meta_path = _paths(directory)
    for path in (data_path, meta_path):
        if os.path.exists(path):
            os.remove(path)

    data = MmapFile(data_path, create=True, size=8 * PAGE_SIZE)
    meta = MmapFile(meta_path, create=True, size=PAGE_SIZE)
    try:
        # --- Generation 1: committed 4-page image (txn 100). ---
        for pid in range(4):
            data.write(pid * PAGE_SIZE, pattern_payload(GENESIS_TXN, pid, worker_id=0, local_seq=1))
        data.msync(0, 4 * PAGE_SIZE)
        _write_length(meta, 4)
        _write_marker(meta, 0, GENESIS_TXN, 4, seq=1)

        # --- Generation 2 extension (txn 200), buggy protocol ordering. ---
        if scenario == "early_length_tail_hole":
            # Root-cause ordering A: length metadata is published and flushed
            # BEFORE the new page data completes its msync loop.
            _write_length(meta, 8)
            for pid in range(8):
                data.write(
                    pid * PAGE_SIZE,
                    pattern_payload(EXTENSION_TXN, pid, worker_id=1, local_seq=2),
                )
                data.msync(pid * PAGE_SIZE, PAGE_SIZE)
                if pid + 1 == crash_after_pages:
                    hard_crash()
            # Unreachable in crash configurations: finish the "commit".
            _write_marker(meta, 1, EXTENSION_TXN, 8, seq=2)
            return {"scenario": scenario, "completed": True}

        if scenario == "late_length_stale":
            # Root-cause ordering B: data msync loop is interrupted before the
            # new length metadata is persisted; recovery keeps the old length
            # and the partially overwritten prefix mixes generations.
            for pid in range(4):
                data.write(
                    pid * PAGE_SIZE,
                    pattern_payload(EXTENSION_TXN, pid, worker_id=1, local_seq=2),
                )
                data.msync(pid * PAGE_SIZE, PAGE_SIZE)
                if pid + 1 == crash_after_pages:
                    hard_crash()
            _write_length(meta, 4)
            _write_marker(meta, 1, EXTENSION_TXN, 4, seq=2)
            return {"scenario": scenario, "completed": True}

        raise ValueError(f"unknown naive scenario {scenario!r}")
    finally:
        data.close()
        meta.close()
