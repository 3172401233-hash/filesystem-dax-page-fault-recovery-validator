import os
import tempfile
import unittest

from dax_recovery.campaign import (
    run_crash_matrix,
    run_multiprocess,
    run_naive_negative_control,
    run_restart_cycles,
)


class CampaignIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(prefix="dax-campaign-test-")
        cls.workdir = cls.tmp.name

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_naive_lab_reproduces_both_incident_classes(self):
        reports = run_naive_negative_control(self.workdir)
        self.assertEqual(len(reports), 2)
        by_scenario = {item["scenario"]: item for item in reports}
        early = by_scenario["early_length_tail_hole"]["inspection"]
        late = by_scenario["late_length_stale"]["inspection"]
        self.assertEqual(by_scenario["early_length_tail_hole"]["worker_returncode"], -9)
        self.assertTrue(early["tail_holes"], "early-length scenario must show tail holes")
        self.assertTrue(early["stale_pages"], "early-length scenario must show stale pages")
        self.assertTrue(late["stale_pages"], "late-length scenario must show resurrection")

    def test_crash_matrix_has_zero_violations(self):
        report = run_crash_matrix(os.path.join(self.workdir, "matrix"), rounds=1)
        self.assertEqual(len(report.scenarios), 8)
        self.assertEqual(report.violations, [])
        self.assertEqual(report.audit_errors, [])
        self.assertTrue(all(s.returncode == -9 for s in report.scenarios))
        self.assertTrue(report.passed)

    def test_restart_cycles_match_oracle(self):
        report = run_restart_cycles(os.path.join(self.workdir, "cycles"), cycles=4)
        self.assertEqual(len(report.scenarios), 4)
        self.assertEqual(report.violations, [])
        self.assertEqual(report.audit_errors, [])

    def test_multiprocess_clean_exact_replay(self):
        report = run_multiprocess(
            os.path.join(self.workdir, "mp-clean"),
            workers=2, txns_per_worker=6, batch=4, pool_pages=64, crash=False,
        )
        self.assertTrue(report.passed, report.violations)
        result = report.scenarios[0]
        self.assertEqual(result.detail["sigkill_workers"], 0)
        self.assertEqual(result.detail["committed_receipts"], 12)

    def test_multiprocess_crash_zero_violations(self):
        report = run_multiprocess(
            os.path.join(self.workdir, "mp-crash"),
            workers=2, txns_per_worker=6, batch=4, pool_pages=64, crash=True,
        )
        self.assertTrue(report.passed, report.violations + report.audit_errors)
        self.assertGreaterEqual(report.scenarios[0].detail["sigkill_workers"], 1)


if __name__ == "__main__":
    unittest.main()
