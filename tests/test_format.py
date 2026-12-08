import struct
import unittest

from dax_recovery import format as F
from dax_recovery.oracle import parse_payload, pattern_payload


class TestCrc(unittest.TestCase):
    def test_crc32_known_vector(self):
        self.assertEqual(F.crc32(b"123456789"), 0xCBF43926)


class TestStructures(unittest.TestCase):
    def test_superblock_roundtrip_and_corruption(self):
        blob = F.pack_superblock(epoch=0x1234, arena_slots=4096)
        sb = F.unpack_superblock(blob)
        self.assertTrue(sb["crc_valid"])
        self.assertEqual(sb["epoch"], 0x1234)
        self.assertEqual(sb["arena_slots"], 4096)
        corrupted = bytearray(blob)
        corrupted[20] ^= 0xFF
        self.assertFalse(F.unpack_superblock(bytes(corrupted))["crc_valid"])

    def test_root_roundtrip_torn_record_rejected(self):
        record = F.pack_root(
            seq=7, txn_id=42, epoch=99, length_pages=12,
            root_node=3, alloc_cursor=50,
        )
        root = F.unpack_root(record)
        self.assertIsNotNone(root)
        self.assertEqual(root["seq"], 7)
        self.assertEqual(root["length_pages"], 12)

        # A torn prefix leaves the stale CRC in place -> invalid.
        torn = record[: F.ROOT_CRC_COVER] + b"\x00" * (F.ROOT_RECORD_SIZE - F.ROOT_CRC_COVER)
        self.assertIsNone(F.unpack_root(torn))

        # Flip a data byte inside the CRC-covered region.
        bad = bytearray(record)
        bad[20] ^= 0x01
        self.assertIsNone(F.unpack_root(bytes(bad)))

    def test_tag_roundtrip_and_bad_crc(self):
        tag = F.pack_tag(
            kind=F.TAG_KIND_DATA, txn_id=5, seq=6, logical=11, content_crc=1234
        )
        parsed = F.unpack_tag(tag)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["txn_id"], 5)
        self.assertEqual(parsed["logical"], 11)
        bad = bytearray(tag)
        bad[16] ^= 0x80
        self.assertIsNone(F.unpack_tag(bytes(bad)))

    def test_node_seal_verify_and_tamper(self):
        page = F.make_node_page(F.NODE_LEVEL_ROOT, {0: 7, 3: 9})
        sealed = F.seal_node_page(page)
        level, crc, entries = F.read_node_entries(sealed)
        self.assertEqual(level, F.NODE_LEVEL_ROOT)
        self.assertEqual(entries, {0: 7, 3: 9})
        tampered = bytearray(sealed)
        tampered[F.NODE_ENTRY_OFF] ^= 0xFF
        with self.assertRaises(ValueError):
            F.read_node_entries(bytes(tampered))

    def test_layout_page_alignment(self):
        for slots in (1, 63, 64, 65, 1000):
            size = F.file_size(slots)
            self.assertEqual(size % F.PAGE_SIZE, 0)
            off = F.arena_offset(slots)
            self.assertEqual(off % F.PAGE_SIZE, 0)
            self.assertGreaterEqual(F.align_up(slots, F.TAGS_PER_PAGE), slots)

    def test_payload_self_describing(self):
        page = pattern_payload(123, 7, worker_id=2, local_seq=9)
        self.assertEqual(len(page), F.PAGE_SIZE)
        parsed = parse_payload(page)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["txn_id"], 123)
        self.assertEqual(parsed["page_id"], 7)
        self.assertEqual(parsed["worker_id"], 2)
        self.assertEqual(parsed["local_seq"], 9)


if __name__ == "__main__":
    unittest.main()
