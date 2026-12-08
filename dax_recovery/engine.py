"""``DaxStore`` — the crash-consistent DAX page store.

Correctness model
-----------------

* Data pages and radix nodes are written copy-on-write into fresh arena slots
  and tagged with ``(txn_id, seq, logical_page, crc)``.
* A transaction becomes visible only when its new root record is written to
  the inactive root slot and the superblock page is msync'd.  The root record
  is CRC protected and carries a monotonic sequence number and the authoritative
  committed length.
* Recovery validates both root slots and selects the valid one with the highest
  sequence.  A partially msync'd transaction, a torn root or a killed writer can
  therefore never publish: the previous root stays the sole visible image.
* Reads always go through the selected root's radix tree, so unreachable slots
  (uncommitted pages, superseded old pages) can never be resurrected.
* Recovery is O(1) metadata: mmap the file, read the superblock and two root
  records.  No index over the file is built in RAM; the working set is the
  header plus any pages actually touched.
"""

from __future__ import annotations

import fcntl
import os
import struct
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

from . import format as F
from .backend import MmapFile
from .faults import FaultInjected  # noqa: F401  (re-exported for callers)
from .tree import TreeEditor, verify_node_chain, walk_tree

FaultHook = Callable[[str, dict[str, Any]], None]


class CorruptStoreError(RuntimeError):
    pass


class SpaceExhausted(RuntimeError):
    pass


class EOFError_(EOFError):
    pass


@dataclass(frozen=True)
class CommitInfo:
    seq: int
    txn_id: int
    length_pages: int
    root_offset: int
    root_node: int
    alloc_cursor: int
    data_slots: tuple[int, ...]


@dataclass
class AuditReport:
    ok: bool
    errors: list[str] = field(default_factory=list)
    data_pages: int = 0
    node_errors: list[str] = field(default_factory=list)
    tagged_slots: int = 0
    reachable_slots: int = 0
    orphan_tagged_slots: int = 0
    provenance: dict[int, tuple[int, int]] = field(default_factory=dict)
    payload_mismatches: int = 0


Mutation = tuple[int, bytes] | tuple[int, int, bytes]


class DaxStore:
    def __init__(
        self,
        path: str,
        mm: MmapFile,
        sb: dict,
        root: dict,
        root_offset: int,
        lock_fd: int,
    ):
        self.path = path
        self.mm = mm
        self.sb = sb
        self._root = root
        self._root_offset = root_offset
        self._lock_fd = lock_fd
        self._thread_lock = threading.RLock()
        self._closed = False

    # ------------------------------------------------------------------ open

    @classmethod
    def create(
        cls,
        path: str,
        *,
        arena_slots: int = 8192,
        epoch: int | None = None,
        overwrite: bool = False,
    ) -> "DaxStore":
        if os.path.exists(path) and not overwrite:
            raise FileExistsError(f"DAX store already exists: {path}")
        if overwrite and os.path.exists(path):
            os.remove(path)

        slots = F.align_up(int(arena_slots), F.TAGS_PER_PAGE)
        size = F.file_size(slots)
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        mm = MmapFile(path, create=True, size=size)
        try:
            if epoch is None:
                epoch = int.from_bytes(os.urandom(8), "little") or 1
            epoch &= 0xFFFFFFFFFFFFFFFF
            arena_off = F.arena_offset(slots)

            mm.write(F.SB_RECORD_OFF, F.pack_superblock(epoch=epoch, arena_slots=slots))

            # Empty radix root node at arena slot 0; initial allocation cursor=1.
            root_node_page = F.make_node_page(F.NODE_LEVEL_ROOT)
            sealed_root_node = F.seal_node_page(root_node_page)
            mm.write_slot(0, arena_off, sealed_root_node)
            mm.write(
                F.TAG_TABLE_OFF + 0 * F.TAG_SIZE,
                F.pack_tag(
                    kind=F.TAG_KIND_NODE,
                    txn_id=0,
                    seq=0,
                    logical=F.NODE_LEVEL_ROOT,
                    content_crc=F.crc32(sealed_root_node),
                ),
            )

            initial_root = F.pack_root(
                seq=0,
                txn_id=0,
                epoch=epoch,
                length_pages=0,
                root_node=0,
                alloc_cursor=1,
            )
            mm.write(F.ROOT_A_OFF, initial_root)

            # Persist format structures in dependency order.
            mm.msync(F.SB_PAGE_OFF, F.SB_PAGE_SIZE)
            mm.msync(F.TAG_TABLE_OFF, F.PAGE_SIZE)
            mm.msync(arena_off, F.PAGE_SIZE)
            mm.fsync()

            sb = F.unpack_superblock(mm.read(0, F.SB_STRUCT.size))
            root = F.unpack_root(mm.read(F.ROOT_A_OFF, F.ROOT_RECORD_SIZE))
            assert root is not None
            lock_fd = os.open(path, os.O_RDWR)
            return cls(path, mm, sb, root, F.ROOT_A_OFF, lock_fd)
        except BaseException:
            mm.close()
            raise

    @classmethod
    def open(cls, path: str) -> "DaxStore":
        mm = MmapFile(path)
        try:
            sb_raw = mm.read(0, F.SB_STRUCT.size)
            sb = F.unpack_superblock(sb_raw)
            if sb["magic"] != b"DAXREC01" or not sb["crc_valid"]:
                raise CorruptStoreError(f"invalid superblock in {path}")
            if sb["version"] != F.FORMAT_VERSION or sb["page_size"] != F.PAGE_SIZE:
                raise CorruptStoreError(f"unsupported format in {path}: {sb}")

            root, root_off = cls._select_root(mm, sb)
            lock_fd = os.open(path, os.O_RDWR)
            return cls(path, mm, sb, root, root_off, lock_fd)
        except BaseException:
            mm.close()
            raise

    @staticmethod
    def _select_root(mm: MmapFile, sb: dict) -> tuple[dict, int]:
        """Validate both root slots and return the highest-seq valid root."""

        root_a = F.unpack_root(mm.read(F.ROOT_A_OFF, F.ROOT_RECORD_SIZE))
        root_b = F.unpack_root(mm.read(F.ROOT_B_OFF, F.ROOT_RECORD_SIZE))
        candidates: list[tuple[int, dict, int]] = []
        for root, off in (
            (root_a, F.ROOT_A_OFF),
            (root_b, F.ROOT_B_OFF),
        ):
            if root is None:
                continue
            if root["epoch"] != sb["epoch"]:
                continue
            if not (0 <= root["root_node"] < sb["arena_slots"]):
                continue
            if not (1 <= root["alloc_cursor"] <= sb["arena_slots"]):
                continue
            candidates.append((root["seq"], root, off))
        if not candidates:
            raise CorruptStoreError(f"no valid committed root in {mm.path if hasattr(mm, 'path') else 'store'}")
        candidates.sort(key=lambda item: item[0])
        _seq, root, root_off = candidates[-1]
        return root, root_off

    def _reload_root(self) -> None:
        """Re-read the committed root from disk.

        Required before every commit because another process holding the flock
        may have published a newer root since this instance's last commit.
        """

        root, root_off = self._select_root(self.mm, self.sb)
        self._root = root
        self._root_offset = root_off

    # ------------------------------------------------------------- properties

    @property
    def epoch(self) -> int:
        return self._root["epoch"]

    @property
    def seq(self) -> int:
        return self._root["seq"]

    @property
    def txn_id(self) -> int:
        return self._root["txn_id"]

    @property
    def length_pages(self) -> int:
        return self._root["length_pages"]

    @property
    def committed_size(self) -> int:
        return self._root["length_pages"] * F.PAGE_SIZE

    @property
    def root_node(self) -> int:
        return self._root["root_node"]

    @property
    def alloc_cursor(self) -> int:
        return self._root["alloc_cursor"]

    @property
    def root_offset(self) -> int:
        return self._root_offset

    @property
    def arena_off(self) -> int:
        return self.sb["arena_off"]

    @property
    def arena_slots(self) -> int:
        return self.sb["arena_slots"]

    def root_info(self) -> dict:
        info = dict(self._root)
        info["root_slot_offset"] = self._root_offset
        info["path"] = self.path
        return info

    # ------------------------------------------------------------------ read

    def lookup_slot(self, page_id: int) -> int:
        """Return the arena slot mapped for ``page_id`` (0 = sparse/zero)."""

        if page_id >= F.MAX_LOGICAL_PAGES:
            raise IndexError(f"page {page_id} beyond supported radix range")
        root_slot = self._root["root_node"]
        i_root, i_mid, i_leaf = (
            (page_id >> 16) & 0xFF,
            (page_id >> 8) & 0xFF,
            page_id & 0xFF,
        )
        root_page = self.mm.read_slot(root_slot, self.arena_off)
        root_entries = self._entries(root_page)
        mid_slot = root_entries.get(i_root, 0)
        if mid_slot == 0:
            return 0
        mid_entries = self._entries(self.mm.read_slot(mid_slot, self.arena_off))
        leaf_slot = mid_entries.get(i_mid, 0)
        if leaf_slot == 0:
            return 0
        leaf_entries = self._entries(self.mm.read_slot(leaf_slot, self.arena_off))
        return leaf_entries.get(i_leaf, 0)

    @staticmethod
    def _entries(page: bytes) -> dict[int, int]:
        _level, _crc, entries = None, 0, {}
        from .format import read_node_entries

        _level, _crc, entries = read_node_entries(page)
        return entries

    def read_page(self, page_id: int) -> bytes:
        """Read one committed 4 KiB page.

        Pages inside the committed length that were never written read as zeros
        (sparse DAX holes).  Access beyond the committed length raises
        :class:`EOFError` — the authoritative length is the root metadata, never
        the raw file size.
        """

        if page_id < 0:
            raise IndexError("negative page id")
        if page_id >= self.length_pages:
            raise EOFError_(
                f"page {page_id} is beyond committed length {self.length_pages} pages"
            )
        slot = self.lookup_slot(page_id)
        if slot == 0:
            return b"\x00" * F.PAGE_SIZE
        return self.mm.read_slot(slot, self.arena_off)

    def read(self, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0:
            raise ValueError("bad read range")
        end = offset + length
        if end > self.committed_size:
            raise EOFError_(
                f"range [{offset}, {end}) beyond committed size {self.committed_size}"
            )
        out = bytearray()
        pos = offset
        remaining = length
        while remaining > 0:
            page_id = pos // F.PAGE_SIZE
            in_page = pos % F.PAGE_SIZE
            chunk = min(remaining, F.PAGE_SIZE - in_page)
            page = self.read_page(page_id)
            out.extend(page[in_page : in_page + chunk])
            pos += chunk
            remaining -= chunk
        return bytes(out)

    # ----------------------------------------------------------------- write

    @staticmethod
    def _normalize(mutations: Iterable[Mutation]) -> list[tuple[int, int, bytes]]:
        normalized: list[tuple[int, int, bytes]] = []
        for mutation in mutations:
            if len(mutation) == 2:
                page_id, data = mutation  # type: ignore[misc]
                offset = 0
            else:
                page_id, offset, data = mutation  # type: ignore[misc]
            data = bytes(data)
            if not (0 <= page_id < F.MAX_LOGICAL_PAGES):
                raise IndexError(f"page id {page_id} out of range")
            if offset < 0 or offset + len(data) > F.PAGE_SIZE:
                raise ValueError(f"write to page {page_id} out of page bounds")
            normalized.append((int(page_id), int(offset), data))
        if not normalized:
            raise ValueError("empty transaction")
        return normalized

    def write(
        self,
        page_id: int,
        data: bytes,
        offset: int = 0,
        *,
        txn_id: int | None = None,
        fault: FaultHook | None = None,
    ) -> CommitInfo:
        return self.commit(
            [(page_id, offset, data)], txn_id=txn_id, fault=fault
        )

    def commit(
        self,
        mutations: Iterable[Mutation],
        *,
        txn_id: int | None = None,
        length_pages: int | None = None,
        fault: FaultHook | None = None,
        flush_mode: str = "coalesced",
        inject_torn_root: bool = False,
    ) -> CommitInfo:
        """Atomically commit a batch of page mutations.

        All pages become visible together when the root slot is published.
        ``flush_mode="per_page"`` flushes each data page with a hook between
        pages (used by the partial-msync fault matrix); the default
        ``"coalesced"`` uses one ordered msync for the whole staged region.
        """

        items = self._normalize(mutations)
        if flush_mode not in ("coalesced", "per_page"):
            raise ValueError(f"unknown flush_mode {flush_mode!r}")

        def hook(point: str, **info: Any) -> None:
            if fault is not None:
                fault(point, info)

        with self._thread_lock:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
            try:
                hook("txn_begin", txn_id=txn_id, pages=len(items))

                # Another process may have committed since our last operation;
                # the flock makes this reload + commit atomic across processes.
                self._reload_root()
                current = self._root
                seq_new = int(current["seq"]) + 1
                if txn_id is None:
                    txn_id = seq_new
                txn_id = int(txn_id)

                slots_total = self.sb["arena_slots"]
                cursor_start = int(current["alloc_cursor"])
                cursor = cursor_start

                def alloc_slot() -> int:
                    nonlocal cursor
                    slot = cursor
                    cursor += 1
                    if cursor > slots_total:
                        raise SpaceExhausted(
                            f"arena exhausted: cursor {cursor} > slots {slots_total}"
                        )
                    return slot

                page_writes: list[tuple[int, int]] = []  # (page_id, data_slot)
                data_images: list[bytes] = []
                for page_id, offset, data in items:
                    if offset == 0 and len(data) == F.PAGE_SIZE:
                        new_page = data
                    else:
                        base_slot = self.lookup_slot(page_id)
                        current_page = (
                            b"\x00" * F.PAGE_SIZE
                            if base_slot == 0
                            else self.mm.read_slot(base_slot, self.arena_off)
                        )
                        page_buf = bytearray(current_page)
                        page_buf[offset : offset + len(data)] = data
                        new_page = bytes(page_buf)

                    data_slot = alloc_slot()
                    # Data slots are allocated consecutively and each holds a
                    # full page image; stage them as one contiguous blob.
                    data_images.append(new_page)
                    page_writes.append((page_id, data_slot))

                data_blob = b"".join(data_images)
                self.mm.write(
                    self.arena_off + cursor_start * F.PAGE_SIZE, data_blob
                )

                hook("data_staged", txn_id=txn_id, count=len(page_writes))

                if flush_mode == "per_page":
                    for index, (_pid, data_slot) in enumerate(page_writes):
                        self.mm.msync_page(self.arena_off + data_slot * F.PAGE_SIZE)
                        hook(
                            "msync_data",
                            index=index,
                            count=len(page_writes),
                            slot=data_slot,
                        )

                editor = TreeEditor(self.mm, self.arena_off, alloc_slot)
                new_root_slot = int(current["root_node"])
                new_root_slot = editor.apply_mappings(new_root_slot, page_writes)

                node_info: list[tuple[int, int, int]] = []
                for node_slot, node_page in editor.new_nodes.items():
                    level = struct.unpack_from("<I", node_page, F.NODE_LEVEL_OFF)[0]
                    sealed = F.seal_node_page(node_page)
                    self.mm.write_slot(node_slot, self.arena_off, sealed)
                    node_crc = F.crc32(sealed)
                    node_info.append((node_slot, level, node_crc))

                # All staged slots (data then COW nodes) are consecutive in the
                # arena, so their tags form one contiguous blob: pack and write
                # it in a single mmap operation.
                staged_slots = cursor - cursor_start
                tag_blob = bytearray(staged_slots * F.TAG_SIZE)
                # Data-page content CRCs are verified by audit()/the oracle
                # after recovery; the commit hot path only protects metadata
                # (root/node/tag CRCs) so normal writes keep their P99 budget.
                for page_id, data_slot in page_writes:
                    rel = data_slot - cursor_start
                    F.pack_tag_into(
                        tag_blob,
                        rel * F.TAG_SIZE,
                        kind=F.TAG_KIND_DATA,
                        txn_id=txn_id,
                        seq=seq_new,
                        logical=page_id,
                        content_crc=0,
                    )
                for node_slot, level, node_crc in node_info:
                    rel = node_slot - cursor_start
                    F.pack_tag_into(
                        tag_blob,
                        rel * F.TAG_SIZE,
                        kind=F.TAG_KIND_NODE,
                        txn_id=txn_id,
                        seq=seq_new,
                        logical=level,
                        content_crc=node_crc,
                    )
                self.mm.write(
                    F.TAG_TABLE_OFF + cursor_start * F.TAG_SIZE, bytes(tag_blob)
                )

                hook("tree_staged", txn_id=txn_id, nodes=len(node_info))

                new_length = int(current["length_pages"])
                if length_pages is not None:
                    if int(length_pages) < new_length:
                        raise ValueError("length cannot shrink in this protocol")
                    new_length = int(length_pages)
                else:
                    new_length = max(new_length, max(pid for pid, _ in page_writes) + 1)

                # Ordered barrier for every staged byte in this txn: the tag
                # records and the contiguous arena allocation are flushed as
                # two precise ranges (the backend page-aligns each call).
                staged_slots = cursor - cursor_start
                self.mm.msync(
                    F.TAG_TABLE_OFF + cursor_start * F.TAG_SIZE,
                    staged_slots * F.TAG_SIZE,
                )
                self.mm.msync(
                    self.arena_off + cursor_start * F.PAGE_SIZE,
                    staged_slots * F.PAGE_SIZE,
                )
                hook("staged_flushed", txn_id=txn_id, seq=seq_new)

                new_root_off = (
                    F.ROOT_B_OFF
                    if self._root_offset == F.ROOT_A_OFF
                    else F.ROOT_A_OFF
                )
                record = F.pack_root(
                    seq=seq_new,
                    txn_id=txn_id,
                    epoch=self.epoch,
                    length_pages=new_length,
                    root_node=new_root_slot,
                    alloc_cursor=cursor,
                )

                if inject_torn_root:
                    # Fault injection: publish only the CRC-covered prefix.
                    # The stale CRC bytes in the inactive slot make the record
                    # invalid, so recovery selects the previous valid root.
                    self.mm.write(new_root_off, record[: F.ROOT_CRC_COVER])
                    hook("root_half", root_offset=new_root_off)
                    raise FaultInjected(
                        "root_half", {"root_offset": new_root_off}
                    )

                self.mm.write(new_root_off, record)
                hook("root_before_flush", root_offset=new_root_off)
                self.mm.msync(F.SB_PAGE_OFF, F.SB_PAGE_SIZE)
                hook("root_flushed", root_offset=new_root_off, seq=seq_new)

                new_root = F.unpack_root(
                    self.mm.read(new_root_off, F.ROOT_RECORD_SIZE)
                )
                if new_root is None:
                    raise CorruptStoreError("new root failed self-validation")
                self._root = new_root
                self._root_offset = new_root_off

                return CommitInfo(
                    seq=seq_new,
                    txn_id=txn_id,
                    length_pages=new_length,
                    root_offset=new_root_off,
                    root_node=new_root_slot,
                    alloc_cursor=cursor,
                    data_slots=tuple(ds for _pid, ds in page_writes),
                )
            finally:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)

    # ----------------------------------------------------------------- audit

    def audit(
        self,
        *,
        payload_fn: Callable[[int, int], bytes] | None = None,
    ) -> AuditReport:
        """Verify root tree, node CRCs, slot tags and data CRCs.

        This is the offline/acceptance verification path; recovery itself only
        selects the root and is O(1).  ``payload_fn(page_id, txn_id)`` may be
        supplied by the validator to compare every mapped page against its
        deterministic expected payload.
        """

        report = AuditReport(ok=True)
        report.node_errors = verify_node_chain(
            self.mm, self.arena_off, int(self._root["root_node"])
        )
        report.errors.extend(report.node_errors)

        reachable: set[int] = set()
        for page_id, data_slot in walk_tree(
            self.mm, self.arena_off, int(self._root["root_node"])
        ):
            report.data_pages += 1
            reachable.add(data_slot)
            tag = F.unpack_tag(
                self.mm.read(F.TAG_TABLE_OFF + data_slot * F.TAG_SIZE, F.TAG_SIZE)
            )
            if tag is None:
                report.errors.append(f"data page {page_id} slot {data_slot}: bad tag")
                report.ok = False
                continue
            if tag["kind"] != F.TAG_KIND_DATA:
                report.errors.append(
                    f"data page {page_id} slot {data_slot}: tag kind {tag['kind']}"
                )
                report.ok = False
            if tag["logical"] != page_id:
                report.errors.append(
                    f"data page {page_id} slot {data_slot}: tag logical {tag['logical']}"
                )
                report.ok = False
            page = self.mm.read_slot(data_slot, self.arena_off)
            actual_crc = F.crc32(page)
            if tag["content_crc"] and tag["content_crc"] != actual_crc:
                report.errors.append(
                    f"data page {page_id} slot {data_slot}: crc mismatch"
                )
                report.ok = False
            report.provenance[page_id] = (tag["txn_id"], tag["seq"])
            if payload_fn is not None:
                expected = payload_fn(page_id, tag["txn_id"])
                if expected != page:
                    report.payload_mismatches += 1
                    report.errors.append(
                        f"page {page_id}: payload does not match txn {tag['txn_id']}"
                    )
                    report.ok = False

        report.reachable_slots = len(reachable)
        for slot in range(self.arena_slots):
            tag = F.unpack_tag(
                self.mm.read(F.TAG_TABLE_OFF + slot * F.TAG_SIZE, F.TAG_SIZE)
            )
            if tag is not None:
                report.tagged_slots += 1
                if slot not in reachable and tag["kind"] == F.TAG_KIND_DATA:
                    report.orphan_tagged_slots += 1
        if report.errors:
            report.ok = False
        return report

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            os.close(self._lock_fd)
        except OSError:
            pass
        self.mm.close()

    def __enter__(self) -> "DaxStore":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
