import os
import tempfile
import threading
import unittest

from dax_recovery.engine import DaxStore
from dax_recovery.faults import FaultInjected
from dax_recovery.format import arena_offset
from dax_recovery.format import PAGE_SIZE
from dax_recovery.oracle import pattern_payload


class EngineProtocolTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="dax-unit-")
        self.path = os.path.join(self.tmp.name, "store.dax")

    def tearDown(self):
        self.tmp.cleanup()

    def test_write_read_reopen_and_length_authority(self):
        store = DaxStore.create(self.path, arena_slots=4096)
        payload = pattern_payload(1, 3)
        info = store.commit([(3, payload)], txn_id=1)
        self.assertEqual(info.length_pages, 4)
        self.assertEqual(store.read_page(3), payload)
        self.assertEqual(store.read_page(0), b"\x00" * PAGE_SIZE)
        with self.assertRaises(EOFError):
            store.read_page(4)
        store.close()

        reopened = DaxStore.open(self.path)
        self.assertEqual(reopened.seq, 1)
        self.assertEqual(reopened.length_pages, 4)
        self.assertEqual(reopened.read_page(3), payload)
        with self.assertRaises(EOFError):
            reopened.read(0, 5 * PAGE_SIZE)
        reopened.close()

    def test_partial_page_write_preserves_other_bytes(self):
        store = DaxStore.create(self.path, arena_slots=4096)
        store.commit([(0, b"A" * PAGE_SIZE)], txn_id=1)
        store.commit([(0, 100, b"PATCHED")], txn_id=2)
        page = store.read_page(0)
        self.assertEqual(page[:100], b"A" * 100)
        self.assertEqual(page[100:107], b"PATCHED")
        self.assertEqual(page[107:], b"A" * (PAGE_SIZE - 107))
        store.close()

    def test_dual_root_alternation_and_highest_seq_wins(self):
        store = DaxStore.create(self.path, arena_slots=4096)
        offsets = []
        for txn in range(1, 5):
            info = store.commit([(txn, pattern_payload(txn, txn))], txn_id=txn)
            offsets.append(info.root_offset)
        self.assertEqual(offsets[0], 0x200)  # initial root lives in slot A
        self.assertEqual(len(set(offsets)), 2)
        store.close()

        reopened = DaxStore.open(self.path)
        self.assertEqual(reopened.seq, 4)
        self.assertEqual(reopened.txn_id, 4)
        self.assertEqual(reopened.read_page(4), pattern_payload(4, 4))
        reopened.close()

    def test_crash_at_root_half_keeps_previous_root(self):
        store = DaxStore.create(self.path, arena_slots=4096)
        store.commit([(0, pattern_payload(1, 0))], txn_id=1)
        store.close()

        victim = DaxStore.open(self.path)

        def hook(point, info):
            if point == "root_half":
                raise FaultInjected(point, info)

        with self.assertRaises(FaultInjected):
            victim.commit(
                [(0, pattern_payload(2, 0))],
                txn_id=2,
                fault=hook,
                inject_torn_root=True,
            )
        victim.close()

        recovered = DaxStore.open(self.path)
        self.assertEqual(recovered.seq, 1)
        self.assertEqual(recovered.txn_id, 1)
        self.assertEqual(recovered.read_page(0), pattern_payload(1, 0))
        report = recovered.audit(
            payload_fn=lambda pid, txn: pattern_payload(txn, pid)
        )
        self.assertTrue(report.ok, report.errors)
        recovered.close()

    def test_crash_before_commit_keeps_old_image(self):
        store = DaxStore.create(self.path, arena_slots=4096)
        store.commit([(1, pattern_payload(1, 1))], txn_id=1)
        store.close()

        victim = DaxStore.open(self.path)

        def hook(point, info):
            if point == "data_staged":
                raise FaultInjected(point, info)

        with self.assertRaises(FaultInjected):
            victim.commit([(1, pattern_payload(2, 1)), (2, pattern_payload(2, 2))],
                          txn_id=2, fault=hook)
        victim.close()

        recovered = DaxStore.open(self.path)
        self.assertEqual(recovered.txn_id, 1)
        self.assertEqual(recovered.read_page(1), pattern_payload(1, 1))
        with self.assertRaises(EOFError):
            recovered.read_page(2)
        recovered.close()

    def test_concurrent_threads_linearize_with_flock(self):
        DaxStore.create(self.path, arena_slots=32768).close()
        workers = 4
        txns_per_worker = 8
        pool = 64
        errors = []
        registry = {}

        def worker(w):
            try:
                store = DaxStore.open(self.path)
                try:
                    for t in range(txns_per_worker):
                        txn_id = 1000 + w * 100 + t
                        pid = (w * 7 + t * 3) % pool
                        payload = pattern_payload(txn_id, pid, worker_id=w, local_seq=t)
                        registry[txn_id] = (pid, payload)
                        store.commit([(pid, payload)], txn_id=txn_id)
                finally:
                    store.close()
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(w,)) for w in range(workers)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertEqual(errors, [])

        store = DaxStore.open(self.path)
        report = store.audit()
        self.assertTrue(report.ok, report.errors[:5])
        # Every committed page is CRC/tag consistent; the final image is a
        # valid root state regardless of thread interleaving.
        self.assertGreaterEqual(report.data_pages, 1)
        store.close()

    def test_audit_detects_tampered_data(self):
        store = DaxStore.create(self.path, arena_slots=4096)
        store.commit([(0, pattern_payload(1, 0))], txn_id=1)
        store.close()

        with open(self.path, "r+b") as handle:
            # Arena slot 1 is the data slot for page 0 (slot 0 is the root node).
            data_offset = arena_offset(4096) + 1 * PAGE_SIZE + 10
            handle.seek(data_offset)
            handle.write(b"X")
        store = DaxStore.open(self.path)
        report = store.audit(
            payload_fn=lambda pid, txn: pattern_payload(txn, pid)
        )
        self.assertFalse(report.ok)
        self.assertTrue(
            any("crc" in err or "payload" in err for err in report.errors),
            report.errors,
        )
        store.close()


if __name__ == "__main__":
    unittest.main()
