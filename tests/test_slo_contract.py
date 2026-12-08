import os
import tempfile
import unittest

from dax_recovery.slo import (
    P99_OVERHEAD_LIMIT,
    RECOVERY_LIMIT_S,
    bench_write_overhead,
    build_recovery_fixture,
    measure_memory_scaling,
    measure_recovery_time,
)


class SloContractTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="dax-slo-")
        self.workdir = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_recovery_time_under_5_seconds(self):
        path = os.path.join(self.workdir, "recovery.dax")
        build_recovery_fixture(path, txn_count=80, pages_per_txn=4)
        result = measure_recovery_time(path, repeats=1)
        self.assertLess(result["fresh_process_max_s"], RECOVERY_LIMIT_S)
        self.assertTrue(result["passed"])

    def test_memory_rss_does_not_scale_with_file_size(self):
        result = measure_memory_scaling(self.workdir)
        self.assertTrue(result["passed"], result)
        self.assertLess(result["rss_growth_mib"], 64.0)
        rss_values = [point["rss_mib"] for point in result["points"]]
        self.assertLess(max(rss_values), 256.0)

    def test_benchmark_reports_p99_ratio_and_respects_contract_constant(self):
        self.assertEqual(P99_OVERHEAD_LIMIT, 0.10)
        result = bench_write_overhead(
            os.path.join(self.workdir, "bench"),
            batch_pages=32, iterations=20, rounds=2, warmup=3,
        )
        for key in ("engine_p99_us", "raw_p99_us", "median_round_p99_ratio",
                    "pooled_p99_ratio", "rounds_detail", "passed"):
            self.assertIn(key, result)
        self.assertEqual(result["samples_per_mode"], 40)


if __name__ == "__main__":
    unittest.main()
