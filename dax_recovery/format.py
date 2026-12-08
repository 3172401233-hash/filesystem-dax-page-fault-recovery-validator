"""On-media format for the daxrec DAX page store.

The format is deliberately small and metadata-bounded: recovery only reads the
superblock and two root slots.  All page/table data lives in mmap'd regions and
is never indexed into RAM proportional to the file size.

File layout (byte offsets)::

    0x0000            Superblock page (4096 B)
                        +0x000  Superblock record (60 B, CRC protected)
                        +0x100  Root commit slot A (128 B)
                        +0x200  Root commit slot B (128 B)
    0x1000            Slot tag table: ``arena_slots * 64 B``
    ARENA_OFF         Arena: ``arena_slots`` 4096 B slots
                        slot ``s`` lives at ``ARENA_OFF + s * 4096``

Every arena slot is either a data page or a radix-tree node.  Each slot has a
64 B tag in the tag table carrying its transaction id, commit sequence, kind
and content CRC.  The root record points at the current radix root node and
carries the authoritative committed length and allocation cursor.

Commit protocol (see :mod:`dax_recovery.engine`)::

    stage data slots + tags + COW nodes in mmap
        -> one ordered msync over the staged tag/arena range
        -> write the new root record into the *inactive* root slot
        -> msync the superblock page

The root record is the linearization point.  Two alternating slots plus a
monotonic sequence and CRC mean a torn/partial root is never accepted:
recovery selects the valid root with the highest sequence.
"""

from __future__ import annotations

import struct
import zlib

PAGE_SIZE = 4096

# Superblock page layout.
SB_PAGE_OFF = 0
SB_PAGE_SIZE = PAGE_SIZE
SB_RECORD_OFF = 0
SB_CRC_COVER = 56  # bytes [0, 56) covered by sb_crc at offset 56

ROOT_A_OFF = 0x0100
ROOT_B_OFF = 0x0200
ROOT_RECORD_SIZE = 128
ROOT_CRC_COVER = 64  # bytes [0, 64) covered by root_crc at offset 64

TAG_TABLE_OFF = 0x1000
TAG_SIZE = 64
TAGS_PER_PAGE = PAGE_SIZE // TAG_SIZE  # 64

# Radix tree: 8 bits per level, three levels -> 2^24 logical pages (64 GiB).
NODE_ENTRY_OFF = 64
NODE_BRANCH = 256
NODE_LEVEL_LEAF = 0
NODE_LEVEL_MID = 1
NODE_LEVEL_ROOT = 2
MAX_LOGICAL_PAGES = NODE_BRANCH**3

FORMAT_VERSION = 1

# Magic constants (little-endian byte tags).
MAGIC_SB = int.from_bytes(b"DAXREC01", "little")
MAGIC_ROOT = 0x544F4F52  # b"ROOT"
MAGIC_TAG = 0x31474154  # b"TAG1"
MAGIC_NODE = 0x45444F4E  # b"NODE"

ROOT_STATE_COMMITTED = 1

TAG_KIND_DATA = 1
TAG_KIND_NODE = 2

# Struct layouts (native order disabled -> fixed little-endian wire format).
SB_STRUCT = struct.Struct("<8sIIQQIIQQI")
assert SB_STRUCT.size == 60

ROOT_STRUCT = struct.Struct("<IIIIQQQQQQI")
assert ROOT_STRUCT.size == 68

TAG_STRUCT = struct.Struct("<IIQQQIII20x")
assert TAG_STRUCT.size == TAG_SIZE

NODE_HEADER_STRUCT = struct.Struct("<IIIIQ")
assert NODE_HEADER_STRUCT.size == 24
NODE_CRC_OFF = 8
NODE_LEVEL_OFF = 4


def crc32(data: bytes | bytearray | memoryview, initial: int = 0) -> int:
    """Return the unsigned CRC-32 (IEEE) of ``data``."""

    return zlib.crc32(data, initial) & 0xFFFFFFFF


def align_up(value: int, alignment: int) -> int:
    return (value + alignment - 1) & ~(alignment - 1)


def arena_offset(arena_slots: int) -> int:
    """Byte offset of arena slot 0.

    ``arena_slots`` is rounded up to a multiple of :data:`TAGS_PER_PAGE` so the
    tag table itself is page aligned and the whole file stays page aligned.
    """

    slots = align_up(arena_slots, TAGS_PER_PAGE)
    return TAG_TABLE_OFF + slots * TAG_SIZE


def file_size(arena_slots: int) -> int:
    slots = align_up(arena_slots, TAGS_PER_PAGE)
    return arena_offset(slots) + slots * PAGE_SIZE


def pack_superblock(*, epoch: int, arena_slots: int, flags: int = 0) -> bytes:
    body = SB_STRUCT.pack(
        b"DAXREC01",
        FORMAT_VERSION,
        PAGE_SIZE,
        epoch & 0xFFFFFFFFFFFFFFFF,
        arena_slots,
        TAG_SIZE,
        ROOT_RECORD_SIZE,
        arena_offset(arena_slots),
        flags,
        0,  # sb_crc placeholder
    )
    crc = crc32(body[:SB_CRC_COVER])
    return SB_STRUCT.pack(
        b"DAXREC01",
        FORMAT_VERSION,
        PAGE_SIZE,
        epoch & 0xFFFFFFFFFFFFFFFF,
        arena_slots,
        TAG_SIZE,
        ROOT_RECORD_SIZE,
        arena_offset(arena_slots),
        flags,
        crc,
    )


def unpack_superblock(buf: bytes) -> dict:
    magic, version, page_size, epoch, arena_slots, tag_size, root_size, a_off, flags, sb_crc = (
        SB_STRUCT.unpack(buf[: SB_STRUCT.size])
    )
    expected_crc = crc32(buf[:SB_CRC_COVER])
    return {
        "magic": magic,
        "version": version,
        "page_size": page_size,
        "epoch": epoch,
        "arena_slots": arena_slots,
        "tag_size": tag_size,
        "root_size": root_size,
        "arena_off": a_off,
        "flags": flags,
        "crc": sb_crc,
        "crc_valid": sb_crc == expected_crc,
    }


def pack_root(
    *,
    seq: int,
    txn_id: int,
    epoch: int,
    length_pages: int,
    root_node: int,
    alloc_cursor: int,
    flags: int = 0,
) -> bytes:
    body = ROOT_STRUCT.pack(
        MAGIC_ROOT,
        FORMAT_VERSION,
        ROOT_STATE_COMMITTED,
        flags,
        seq & 0xFFFFFFFFFFFFFFFF,
        txn_id & 0xFFFFFFFFFFFFFFFF,
        epoch & 0xFFFFFFFFFFFFFFFF,
        length_pages & 0xFFFFFFFFFFFFFFFF,
        root_node & 0xFFFFFFFFFFFFFFFF,
        alloc_cursor & 0xFFFFFFFFFFFFFFFF,
        0,  # crc placeholder
    )
    crc = crc32(body[:ROOT_CRC_COVER])
    record = ROOT_STRUCT.pack(
        MAGIC_ROOT,
        FORMAT_VERSION,
        ROOT_STATE_COMMITTED,
        flags,
        seq & 0xFFFFFFFFFFFFFFFF,
        txn_id & 0xFFFFFFFFFFFFFFFF,
        epoch & 0xFFFFFFFFFFFFFFFF,
        length_pages & 0xFFFFFFFFFFFFFFFF,
        root_node & 0xFFFFFFFFFFFFFFFF,
        alloc_cursor & 0xFFFFFFFFFFFFFFFF,
        crc,
    )
    return record + b"\x00" * (ROOT_RECORD_SIZE - len(record))


def unpack_root(buf: bytes) -> dict | None:
    """Parse a root slot; return ``None`` when magic/CRC/shape is invalid."""

    if len(buf) < ROOT_STRUCT.size:
        return None
    fields = ROOT_STRUCT.unpack(buf[: ROOT_STRUCT.size])
    (
        magic,
        version,
        state,
        flags,
        seq,
        txn_id,
        epoch,
        length_pages,
        root_node,
        alloc_cursor,
        crc,
    ) = fields
    if magic != MAGIC_ROOT or version != FORMAT_VERSION or state != ROOT_STATE_COMMITTED:
        return None
    if crc32(buf[:ROOT_CRC_COVER]) != crc:
        return None
    return {
        "magic": magic,
        "version": version,
        "state": state,
        "flags": flags,
        "seq": seq,
        "txn_id": txn_id,
        "epoch": epoch,
        "length_pages": length_pages,
        "root_node": root_node,
        "alloc_cursor": alloc_cursor,
        "crc": crc,
    }


def pack_tag(
    *,
    kind: int,
    txn_id: int,
    seq: int,
    logical: int,
    content_crc: int,
    flags: int = 0,
) -> bytes:
    record = bytearray(TAG_SIZE)
    TAG_STRUCT.pack_into(
        record,
        0,
        MAGIC_TAG,
        kind,
        txn_id & 0xFFFFFFFFFFFFFFFF,
        seq & 0xFFFFFFFFFFFFFFFF,
        logical & 0xFFFFFFFFFFFFFFFF,
        content_crc & 0xFFFFFFFF,
        flags & 0xFFFFFFFF,
        0,  # tag crc placeholder
    )
    tag_crc = crc32(record[:40])
    struct.pack_into("<I", record, 40, tag_crc)
    return bytes(record)


def pack_tag_into(
    buf: bytearray,
    offset: int,
    *,
    kind: int,
    txn_id: int,
    seq: int,
    logical: int,
    content_crc: int,
    flags: int = 0,
) -> None:
    """Pack a tag directly into ``buf[offset:offset+TAG_SIZE]``."""

    TAG_STRUCT.pack_into(
        buf,
        offset,
        MAGIC_TAG,
        kind,
        txn_id & 0xFFFFFFFFFFFFFFFF,
        seq & 0xFFFFFFFFFFFFFFFF,
        logical & 0xFFFFFFFFFFFFFFFF,
        content_crc & 0xFFFFFFFF,
        flags & 0xFFFFFFFF,
        0,
    )
    tag_crc = crc32(buf[offset : offset + 40])
    struct.pack_into("<I", buf, offset + 40, tag_crc)


def unpack_tag(buf: bytes) -> dict | None:
    if len(buf) < TAG_SIZE:
        return None
    magic, kind, txn_id, seq, logical, content_crc, flags, tag_crc = TAG_STRUCT.unpack(
        buf[:TAG_STRUCT.size]
    )
    if magic != MAGIC_TAG or crc32(buf[:40]) != tag_crc:
        return None
    return {
        "kind": kind,
        "txn_id": txn_id,
        "seq": seq,
        "logical": logical,
        "content_crc": content_crc,
        "flags": flags,
        "tag_crc": tag_crc,
    }


def make_node_page(level: int, entries: dict[int, int] | None = None) -> bytearray:
    """Build a fresh zeroed radix node page with header and optional entries."""

    page = bytearray(PAGE_SIZE)
    NODE_HEADER_STRUCT.pack_into(page, 0, MAGIC_NODE, level, 0, 0, 0)
    if entries:
        for index, slot in entries.items():
            page[NODE_ENTRY_OFF + index * 8 : NODE_ENTRY_OFF + index * 8 + 8] = (
                struct.pack("<Q", slot)
            )
    return page


def seal_node_page(page: bytearray) -> bytes:
    """Set the node CRC (over the whole page with the CRC field zeroed)."""

    struct.pack_into("<I", page, NODE_CRC_OFF, 0)
    node_crc = crc32(page)
    struct.pack_into("<I", page, NODE_CRC_OFF, node_crc)
    return bytes(page)


def read_node_entries(page: bytes | bytearray) -> tuple[int, int, dict[int, int]]:
    magic, level, node_crc, _flags, _reserved = NODE_HEADER_STRUCT.unpack_from(page, 0)
    if magic != MAGIC_NODE:
        raise ValueError("bad node magic")
    check = bytearray(page)
    struct.pack_into("<I", check, NODE_CRC_OFF, 0)
    if crc32(check) != node_crc:
        raise ValueError("node crc mismatch")
    entries: dict[int, int] = {}
    for index in range(NODE_BRANCH):
        slot = struct.unpack_from("<Q", page, NODE_ENTRY_OFF + index * 8)[0]
        if slot:
            entries[index] = slot
    return level, node_crc, entries
