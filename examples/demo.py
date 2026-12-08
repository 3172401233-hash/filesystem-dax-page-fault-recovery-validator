#!/usr/bin/env python3
"""Narrative end-to-end demo of the DAX recovery validator.

Runs, in a temporary directory:

1. the naive buggy protocol under real SIGKILL injection, reproducing the
   tail-hole and old-page-resurrection symptoms from the incident;
2. the fixed ``DaxStore`` across every crash point (one round each), proving
   zero violations;
3. a short crash/restart cycle sequence.

Usage: ``python3 examples/demo.py`` from the repository root.
"""

from __future__ import annotations

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dax_recovery.campaign import (  # noqa: E402
    run_crash_matrix,
    run_naive_negative_control,
    run_restart_cycles,
)
from dax_recovery.backend import detect_dax  # noqa: E402


def main() -> int:
    workdir = tempfile.mkdtemp(prefix="dax-demo-")
    dax = detect_dax(workdir)
    print("=" * 72)
    print("DAX page-fault / msync / crash-recovery validator — demo")
    print(f"workdir: {workdir}")
    print(f"backend: {'REAL DAX (' + str(dax.mountpoint) + ')' if dax.is_dax else 'mmap/msync regular file (no DAX mount detected)'}")
    print("=" * 72)

    print("\n[1] Negative control: the naive protocol from the bug report")
    for item in run_naive_negative_control(workdir):
        insp = item["inspection"]
        print(
            f"  - {item['scenario']}: worker SIGKILL rc={item['worker_returncode']}, "
            f"declared length={insp['declared_length_pages']} pages, "
            f"tail holes={insp['tail_holes']}, stale pages={insp['stale_pages']}"
        )
    print("  => the oracle detects both incident classes in the buggy design.")

    print("\n[2] Fixed DaxStore: crash matrix (all flush/commit/root points)")
    matrix = run_crash_matrix(os.path.join(workdir, "matrix"), rounds=1)
    print(
        f"  scenarios={len(matrix.scenarios)} "
        f"violations={len(matrix.violations)} audit_errors={len(matrix.audit_errors)} "
        f"passed={matrix.passed}"
    )
    outcomes: dict[str, int] = {}
    for scenario in matrix.scenarios:
        outcomes[scenario.outcome] = outcomes.get(scenario.outcome, 0) + 1
    print(f"  recovery outcomes: {outcomes}")

    print("\n[3] Crash -> recover -> write restart cycles on one store")
    cycles = run_restart_cycles(os.path.join(workdir, "cycles"), cycles=6)
    print(
        f"  cycles={len(cycles.scenarios)} violations={len(cycles.violations)} "
        f"audit_errors={len(cycles.audit_errors)} passed={cycles.passed}"
    )

    print("\n" + "=" * 72)
    if matrix.passed and cycles.passed:
        print("DEMO RESULT: fixed store preserves the committed image at every crash point.")
        print("Run `./run_checks.sh` for the full suite + SLO gates and JSON report.")
        return 0
    print("DEMO RESULT: unexpected violations — see output above.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
