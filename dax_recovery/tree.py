"""Copy-on-write radix page table for :class:`dax_recovery.engine.DaxStore`.

Logical page ids are split into three 8-bit indices (root/mid/leaf).  A
transaction never mutates a node reachable from the committed root: every node
on a modified path is copied into a freshly allocated arena slot and the new
root is published by the engine as the commit point.  A crash before the root
commit therefore leaves the old root and all its nodes intact.
"""

from __future__ import annotations

import struct

from .format import (
    NODE_BRANCH,
    NODE_ENTRY_OFF,
    NODE_LEVEL_LEAF,
    NODE_LEVEL_MID,
    NODE_LEVEL_ROOT,
    MAGIC_NODE,
    PAGE_SIZE,
    make_node_page,
    read_node_entries,
)


def entry_at(page: bytes | bytearray, index: int) -> int:
    return struct.unpack_from("<Q", page, NODE_ENTRY_OFF + index * 8)[0]


def set_entry(page: bytearray, index: int, slot: int) -> None:
    struct.pack_into("<Q", page, NODE_ENTRY_OFF + index * 8, slot)


def indices_for(page_id: int) -> tuple[int, int, int]:
    return ((page_id >> 16) & 0xFF, (page_id >> 8) & 0xFF, page_id & 0xFF)


class TreeEditor:
    """Builds a new root node set for a batch of logical-page mappings."""

    def __init__(self, mm, arena_off: int, allocator):
        self.mm = mm
        self.arena_off = arena_off
        self.allocator = allocator  # callable() -> fresh arena slot
        # New slot -> mutable node page for nodes created/copied in this txn.
        self.new_nodes: dict[int, bytearray] = {}

    def _fresh_node(self, level: int) -> tuple[bytearray, int]:
        slot = self.allocator()
        page = make_node_page(level)
        self.new_nodes[slot] = page
        return page, slot

    def _mutable_child(
        self, parent: bytearray, index: int, child_level: int
    ) -> tuple[bytearray, int]:
        """Return a mutable COW copy of ``parent[index]`` and update parent."""

        old_slot = entry_at(parent, index)
        if old_slot == 0:
            child, new_slot = self._fresh_node(child_level)
            set_entry(parent, index, new_slot)
            return child, new_slot
        if old_slot in self.new_nodes:
            return self.new_nodes[old_slot], old_slot
        raw = self.mm.read_slot(old_slot, self.arena_off)
        _level, _crc, _entries = read_node_entries(raw)
        page = bytearray(raw)
        new_slot = self.allocator()
        self.new_nodes[new_slot] = page
        set_entry(parent, index, new_slot)
        return page, new_slot

    def map_page(self, root_slot: int, page_id: int, data_slot: int) -> int:
        """Apply one logical->physical mapping; return the new root slot."""

        i_root, i_mid, i_leaf = indices_for(page_id)
        if root_slot in self.new_nodes:
            root_page = self.new_nodes[root_slot]
            new_root_slot = root_slot
        else:
            raw = self.mm.read_slot(root_slot, self.arena_off)
            _level, _crc, _entries = read_node_entries(raw)
            root_page = bytearray(raw)
            new_root_slot = self.allocator()
            self.new_nodes[new_root_slot] = root_page
        mid_page, _mid_slot = self._mutable_child(root_page, i_root, NODE_LEVEL_MID)
        leaf_page, _leaf_slot = self._mutable_child(mid_page, i_mid, NODE_LEVEL_LEAF)
        set_entry(leaf_page, i_leaf, data_slot)
        return new_root_slot

    def apply_mappings(
        self, root_slot: int, mappings: list[tuple[int, int]]
    ) -> int:
        """Apply many ``(page_id, data_slot)`` mappings in one COW pass.

        Mappings are grouped by their root/mid indices so each distinct node on
        a modified path is copied at most once per transaction; leaf entries
        are then applied in a tight loop.
        """

        if root_slot in self.new_nodes:
            root_page = self.new_nodes[root_slot]
            new_root_slot = root_slot
        else:
            root_page = bytearray(self.mm.read_slot(root_slot, self.arena_off))
            new_root_slot = self.allocator()
            self.new_nodes[new_root_slot] = root_page

        groups: dict[tuple[int, int], list[tuple[int, int]]] = {}
        for page_id, data_slot in mappings:
            i_root, i_mid, i_leaf = indices_for(page_id)
            groups.setdefault((i_root, i_mid), []).append((i_leaf, data_slot))

        for (i_root, i_mid), leaf_updates in groups.items():
            mid_page, _mid_slot = self._mutable_child(
                root_page, i_root, NODE_LEVEL_MID
            )
            leaf_page, _leaf_slot = self._mutable_child(
                mid_page, i_mid, NODE_LEVEL_LEAF
            )
            for i_leaf, data_slot in leaf_updates:
                set_entry(leaf_page, i_leaf, data_slot)
        return new_root_slot


def walk_tree(mm, arena_off: int, root_slot: int):
    """Yield ``(logical_page_id, data_slot)`` for every mapped data page."""

    if root_slot == 0:
        return
    root_raw = mm.read_slot(root_slot, arena_off)
    _rl, _rc, root_entries = read_node_entries(root_raw)
    for i_root, mid_slot in root_entries.items():
        mid_raw = mm.read_slot(mid_slot, arena_off)
        _ml, _mc, mid_entries = read_node_entries(mid_raw)
        for i_mid, leaf_slot in mid_entries.items():
            leaf_raw = mm.read_slot(leaf_slot, arena_off)
            _ll, _lc, leaf_entries = read_node_entries(leaf_raw)
            for i_leaf, data_slot in leaf_entries.items():
                page_id = (i_root << 16) | (i_mid << 8) | i_leaf
                yield page_id, data_slot


def verify_node_chain(mm, arena_off: int, root_slot: int) -> list[str]:
    """CRC-check every reachable node; return a list of error strings."""

    errors: list[str] = []
    seen: set[int] = set()

    def check(slot: int, what: str) -> dict | None:
        if slot in seen:
            return None
        seen.add(slot)
        try:
            raw = mm.read_slot(slot, arena_off)
            _level, _crc, entries = read_node_entries(raw)
            return entries
        except (ValueError, struct.error) as exc:
            errors.append(f"{what} slot {slot}: {exc}")
            return None

    root_entries = check(root_slot, "root node") or {}
    for i_root, mid_slot in root_entries.items():
        mid_entries = check(mid_slot, f"mid node[{i_root}]") or {}
        for i_mid, leaf_slot in mid_entries.items():
            check(leaf_slot, f"leaf node[{i_root}:{i_mid}]")
    return errors


def node_count(mm, arena_off: int, root_slot: int) -> int:
    count = 0
    root_entries = read_node_entries(mm.read_slot(root_slot, arena_off))[2] if root_slot else {}
    count += 1
    for mid_slot in root_entries.values():
        count += 1
        mid_entries = read_node_entries(mm.read_slot(mid_slot, arena_off))[2]
        for leaf_slot in mid_entries.values():
            count += 1
    return count


# Re-exported for callers that want the magic constant without format import.
__all__ = [
    "MAGIC_NODE",
    "PAGE_SIZE",
    "TreeEditor",
    "entry_at",
    "indices_for",
    "set_entry",
    "walk_tree",
    "verify_node_chain",
    "node_count",
]
