"""Deterministic workload payloads and recovery correctness oracle."""

from __future__ import annotations

import hashlib
import json
import struct
from dataclasses import dataclass
from typing import Any, Iterable

from .format import PAGE_SIZE

PAYLOAD_MAGIC = b"DAXPG01"
PAYLOAD_HEADER = struct.Struct("<8sQQIIQ")  # magic, txn_id, page_id, worker, seq, nonce
assert PAYLOAD_HEADER.size == 40


def pattern_payload(
    txn_id: int,
    page_id: int,
    *,
    worker_id: int = 0,
    local_seq: int = 0,
    nonce: int = 0,
) -> bytes:
    """Build a self-describing, deterministic 4 KiB page image.

    The header carries the committing transaction and logical page id so an
    auditor can detect torn pages, tail holes and old-page resurrection even
    without the planner's model.
    """

    seed = hashlib.blake2b(
        f"daxrec|{txn_id}|{page_id}|{worker_id}|{local_seq}|{nonce}".encode(),
        digest_size=8,
    ).digest()
    fill_byte = seed[0]
    header = PAYLOAD_HEADER.pack(
        PAYLOAD_MAGIC,
        txn_id & 0xFFFFFFFFFFFFFFFF,
        page_id & 0xFFFFFFFFFFFFFFFF,
        worker_id & 0xFFFFFFFF,
        local_seq & 0xFFFFFFFF,
        nonce & 0xFFFFFFFFFFFFFFFF,
    )
    body = bytes((fill_byte + i * 7 + page_id) & 0xFF for i in range(PAGE_SIZE - len(header)))
    return header + body


def parse_payload(page: bytes) -> dict[str, int | bytes] | None:
    if len(page) < PAYLOAD_HEADER.size or page[: len(PAYLOAD_MAGIC)] != PAYLOAD_MAGIC:
        return None
    magic, txn_id, page_id, worker_id, local_seq, nonce = PAYLOAD_HEADER.unpack_from(page, 0)
    return {
        "magic": magic,
        "txn_id": txn_id,
        "page_id": page_id,
        "worker_id": worker_id,
        "local_seq": local_seq,
        "nonce": nonce,
    }


@dataclass
class Violation:
    kind: str
    detail: str
    page: int | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "page": self.page, "detail": self.detail}


def replay_receipts(receipts: Iterable[dict[str, Any]], page_count: int) -> dict[int, bytes]:
    """Replay committed receipts in commit (append) order.

    Each receipt contains ``txn_id`` and ``pages``: a list of
    ``{"page": pid, "worker": w, "seq": s, "nonce": n}`` describing payloads.
    """

    image: dict[int, bytes] = {}
    for receipt in receipts:
        txn_id = int(receipt["txn_id"])
        for item in receipt["pages"]:
            pid = int(item["page"])
            image[pid] = pattern_payload(
                txn_id,
                pid,
                worker_id=int(item.get("worker", 0)),
                local_seq=int(item.get("seq", 0)),
                nonce=int(item.get("nonce", 0)),
            )
    return image


def load_receipts(path: str) -> list[dict[str, Any]]:
    receipts: list[dict[str, Any]] = []
    try:
        with open(path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if line:
                    receipts.append(json.loads(line))
    except FileNotFoundError:
        return receipts
    return receipts


def check_image_against_model(
    store,
    expected: dict[int, bytes],
    *,
    expected_length_pages: int,
    allow_extra_zero_pages: bool = True,
) -> list[Violation]:
    """Compare a recovered :class:`DaxStore` with the oracle image.

    Checks the authoritative length, every modelled page and the absence of
    visible bytes beyond the committed length.
    """

    violations: list[Violation] = []
    actual_len = store.length_pages
    if actual_len != expected_length_pages:
        violations.append(
            Violation(
                "illegal_tail_extension",
                f"committed length {actual_len} pages != oracle {expected_length_pages}",
            )
        )

    check_len = max(actual_len, expected_length_pages)
    for pid in range(check_len):
        try:
            actual = store.read_page(pid)
        except EOFError:
            violations.append(
                Violation(
                    "illegal_tail_extension",
                    f"page {pid} beyond recovered length {actual_len}",
                    page=pid,
                )
            )
            continue
        expected_page = expected.get(pid, b"\x00" * PAGE_SIZE)
        if actual != expected_page:
            parsed = parse_payload(actual)
            if parsed is not None and pid in expected and parsed["txn_id"] != _expected_txn(
                expected[pid]
            ):
                violations.append(
                    Violation(
                        "old_page_resurrection",
                        f"page {pid} holds txn {parsed['txn_id']} but oracle expects "
                        f"txn {_expected_txn(expected[pid])}",
                        page=pid,
                    )
                )
            else:
                violations.append(
                    Violation(
                        "torn_page",
                        f"page {pid} mismatch (actual payload txn "
                        f"{parsed['txn_id'] if parsed else 'unknown'})",
                        page=pid,
                    )
                )

    # The API must refuse reads past the authoritative committed length.
    try:
        store.read_page(actual_len)
        violations.append(
            Violation(
                "illegal_tail_extension",
                f"read at page {actual_len} (== length) did not raise EOF",
            )
        )
    except EOFError:
        pass
    return violations


def _expected_txn(expected_page: bytes) -> int | None:
    parsed = parse_payload(expected_page)
    return int(parsed["txn_id"]) if parsed else None


def classify_raw_page(page: bytes, expected_txn: int | None) -> str:
    """Classify a raw recovered page for the naive-lab negative control."""

    if page == b"\x00" * PAGE_SIZE:
        return "tail_hole"
    parsed = parse_payload(page)
    if parsed is None:
        return "unrecognized"
    if expected_txn is not None and parsed["txn_id"] != expected_txn:
        return "stale_resurrection"
    return "current"
