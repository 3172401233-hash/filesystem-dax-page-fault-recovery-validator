"""Fault-injection and multi-process writeback campaigns.

Every crash scenario runs a real ``python3 -m dax_recovery.worker`` subprocess
that kills itself with SIGKILL at the injected point.  The orchestrator then
reopens the store through :class:`DaxStore` (real recovery) and checks the
recovered image against an independent oracle.
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .engine import DaxStore
from .oracle import Violation, check_image_against_model, pattern_payload, replay_receipts

REPO_ROOT = Path(__file__).resolve().parent.parent

# Crash points exercised by the matrix.  ``msync_data`` additionally takes
# ``after_pages`` so the msync loop is interrupted after a partial flush.
MATRIX_POINTS: tuple[str, ...] = (
    "txn_begin",
    "data_staged",
    "msync_data",
    "tree_staged",
    "staged_flushed",
    "root_half",
    "root_before_flush",
    "root_flushed",
)

PRE_COMMIT_POINTS: tuple[str, ...] = (
    "txn_begin",
    "data_staged",
    "msync_data",
    "tree_staged",
    "staged_flushed",
    "root_half",
    "root_before_flush",
)


@dataclass
class ScenarioResult:
    name: str
    passed: bool
    returncode: int | None
    outcome: str
    violations: list[dict] = field(default_factory=list)
    audit_errors: list[str] = field(default_factory=list)
    elapsed_s: float = 0.0
    detail: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "passed": self.passed,
            "returncode": self.returncode,
            "outcome": self.outcome,
            "violations": self.violations,
            "audit_errors": self.audit_errors,
            "elapsed_s": round(self.elapsed_s, 4),
            "detail": self.detail,
        }


@dataclass
class CampaignReport:
    name: str
    scenarios: list[ScenarioResult] = field(default_factory=list)

    @property
    def violations(self) -> list[dict]:
        out: list[dict] = []
        for scenario in self.scenarios:
            out.extend(scenario.violations)
        return out

    @property
    def audit_errors(self) -> list[str]:
        out: list[str] = []
        for scenario in self.scenarios:
            out.extend(scenario.audit_errors)
        return out

    @property
    def passed(self) -> bool:
        return all(s.passed for s in self.scenarios) and not self.violations

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "passed": self.passed,
            "scenario_count": len(self.scenarios),
            "violation_count": len(self.violations),
            "audit_error_count": len(self.audit_errors),
            "scenarios": [s.as_dict() for s in self.scenarios],
        }


def _spawn_worker(job: dict[str, Any], job_dir: Path, timeout: float = 120.0):
    job_dir.mkdir(parents=True, exist_ok=True)
    job_path = job_dir / f"job-{uuid.uuid4().hex}.json"
    job_path.write_text(json.dumps(job), encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "dax_recovery.worker", "--job", str(job_path)],
        cwd=str(REPO_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout, stderr = proc.communicate()
        raise RuntimeError(f"worker timed out: {job_path}\n{stderr[-2000:]}")
    return proc.returncode, stdout, stderr, job_path


def _genesis() -> tuple[list[tuple[int, list[int]]], dict[int, bytes], int, dict[int, dict]]:
    """Three committed genesis transactions building an 8-page image.

    Returns ``(txns, model, length_pages, payload_registry)`` where every
    genesis payload uses :func:`pattern_payload` default kwargs so the parent
    commit bytes and the oracle model are constructed identically.
    """

    txns: list[tuple[int, list[int]]] = [
        (1, list(range(0, 4))),
        (2, list(range(2, 6))),
        (3, list(range(4, 8))),
    ]
    model: dict[int, bytes] = {}
    for txn_id, pages in txns:
        for pid in pages:
            model[pid] = pattern_payload(txn_id, pid)
    registry: dict[int, dict] = {1: {}, 2: {}, 3: {}}
    return txns, model, 8, registry


def _payload_fn(registry: dict[int, dict]):
    def fn(page_id: int, txn_id: int) -> bytes:
        kwargs = registry.get(txn_id, {})
        return pattern_payload(txn_id, page_id, **kwargs)

    return fn


def _crash_spec(point: str, round_index: int, pages: int) -> dict[str, Any]:
    spec: dict[str, Any] = {"point": point, "mode": "kill"}
    if point == "msync_data":
        spec["after_pages"] = 1 + (round_index % max(1, pages - 1))
    return spec


def run_crash_matrix(workdir: str | Path, rounds: int = 4) -> CampaignReport:
    """Every crash point x ``rounds`` on a fresh store with known genesis."""

    root = Path(workdir) / "matrix"
    root.mkdir(parents=True, exist_ok=True)
    report = CampaignReport("crash-matrix")

    for point in MATRIX_POINTS:
        for r in range(rounds):
            name = f"{point}#r{r}"
            scenario_dir = root / f"{point}-{r}"
            scenario_dir.mkdir(parents=True, exist_ok=True)
            store_path = str(scenario_dir / "store.dax")
            started = time.perf_counter()
            result = ScenarioResult(name=name, passed=False, returncode=None, outcome="")
            store: DaxStore | None = None
            try:
                genesis_txns, gen_model, gen_len, registry = _genesis()
                store = DaxStore.create(store_path, arena_slots=4096, overwrite=True)
                for txn_id, pages in genesis_txns:
                    mutations = [
                        (pid, pattern_payload(txn_id, pid)) for pid in pages
                    ]
                    info = store.commit(mutations, txn_id=txn_id)
                    assert info.length_pages == max(pages) + 1
                store.close()
                store = None

                victim_txn = 900 + r
                victim_pages = list(range(4, 12))  # extends length 8 -> 12
                registry[victim_txn] = {"worker_id": 7, "local_seq": 9}
                spec = _crash_spec(point, r, len(victim_pages))
                job = {
                    "mode": "engine",
                    "store": store_path,
                    "worker_id": 9,
                    "txns": [
                        {
                            "txn_id": victim_txn,
                            "pages": [
                                {"page": pid, "worker": 7, "seq": 9} for pid in victim_pages
                            ],
                            "crash": spec,
                        }
                    ],
                }
                rc, stdout, stderr, _job_path = _spawn_worker(job, scenario_dir)
                result.returncode = rc
                result.detail["stderr_tail"] = stderr[-500:] if stderr else ""
                if rc != -9:
                    result.violations.append(
                        Violation(
                            "injection_failed",
                            f"worker did not die from SIGKILL (returncode={rc}); "
                            f"stdout={stdout[-300:]} stderr={stderr[-300:]}",
                        ).as_dict()
                    )

                store = DaxStore.open(store_path)
                accepted_victim = store.txn_id == victim_txn
                result.outcome = "victim-committed" if accepted_victim else "victim-aborted"
                if accepted_victim:
                    expected = dict(gen_model)
                    expected_len = 12
                    for pid in victim_pages:
                        expected[pid] = pattern_payload(
                            victim_txn, pid, worker_id=7, local_seq=9
                        )
                else:
                    if store.txn_id != 3:
                        result.violations.append(
                            Violation(
                                "recovery_state",
                                f"unexpected recovered txn {store.txn_id} (expected 3 or {victim_txn})",
                            ).as_dict()
                        )
                    expected = dict(gen_model)
                    expected_len = gen_len

                violations = check_image_against_model(
                    store, expected, expected_length_pages=expected_len
                )
                result.violations.extend(v.as_dict() for v in violations)
                audit = store.audit(payload_fn=_payload_fn(registry))
                result.audit_errors.extend(audit.errors)
                result.detail["audit"] = {
                    "data_pages": audit.data_pages,
                    "tagged_slots": audit.tagged_slots,
                    "orphan_data_slots": audit.orphan_tagged_slots,
                    "payload_mismatches": audit.payload_mismatches,
                }
                result.passed = not result.violations and not audit.errors and rc == -9
            except Exception as exc:  # noqa: BLE001
                result.violations.append(
                    Violation("harness_error", f"{type(exc).__name__}: {exc}").as_dict()
                )
                result.passed = False
            finally:
                if store is not None:
                    store.close()
                result.elapsed_s = time.perf_counter() - started
            report.scenarios.append(result)
    return report


def run_restart_cycles(workdir: str | Path, cycles: int = 16, seed: int = 42) -> CampaignReport:
    """Crash -> recover -> write in fresh processes on one long-lived store."""

    root = Path(workdir) / "restart-cycles"
    root.mkdir(parents=True, exist_ok=True)
    store_path = str(root / "store.dax")
    rng = random.Random(seed)
    report = CampaignReport("restart-cycles")

    store = DaxStore.create(store_path, arena_slots=16384, overwrite=True)
    model: dict[int, bytes] = {}
    expected_len = 0
    registry: dict[int, dict] = {}
    store.close()

    for cycle in range(cycles):
        name = f"cycle-{cycle:02d}"
        result = ScenarioResult(name=name, passed=False, returncode=None, outcome="")
        started = time.perf_counter()
        store = None
        try:
            txn_id = 2000 + cycle
            page_count = rng.randint(1, 12)
            pages = rng.sample(range(64), page_count)
            worker_id = cycle % 4
            registry[txn_id] = {"worker_id": worker_id, "local_seq": cycle}
            use_crash = rng.random() < 0.75
            point = rng.choice(MATRIX_POINTS) if use_crash else None
            spec = _crash_spec(point, cycle, len(pages)) if point else None
            job = {
                "mode": "engine",
                "store": store_path,
                "worker_id": worker_id,
                "txns": [
                    {
                        "txn_id": txn_id,
                        "pages": [
                            {"page": pid, "worker": worker_id, "seq": cycle} for pid in pages
                        ],
                        "crash": spec,
                    }
                ],
            }
            rc, stdout, stderr, _ = _spawn_worker(job, root)
            result.returncode = rc
            if spec is not None:
                if rc != -9:
                    result.violations.append(
                        Violation("injection_failed", f"crash cycle rc={rc}").as_dict()
                    )
            elif rc != 0:
                result.violations.append(
                    Violation(
                        "worker_failed",
                        f"clean cycle rc={rc} stderr={stderr[-400:]}",
                    ).as_dict()
                )

            store = DaxStore.open(store_path)
            accepted = store.txn_id == txn_id
            result.outcome = "committed" if accepted else "rolled-back"
            if accepted:
                for pid in pages:
                    model[pid] = pattern_payload(
                        txn_id, pid, worker_id=worker_id, local_seq=cycle
                    )
                expected_len = store.length_pages
            else:
                expected_len = store.length_pages

            violations = check_image_against_model(
                store, model, expected_length_pages=expected_len
            )
            result.violations.extend(v.as_dict() for v in violations)
            audit = store.audit(payload_fn=_payload_fn(registry))
            result.audit_errors.extend(audit.errors)
            result.detail["audit"] = {
                "data_pages": audit.data_pages,
                "tagged_slots": audit.tagged_slots,
            }
            result.passed = not result.violations and not audit.errors
        except Exception as exc:  # noqa: BLE001
            result.violations.append(
                Violation("harness_error", f"{type(exc).__name__}: {exc}").as_dict()
            )
        finally:
            if store is not None:
                store.close()
            result.elapsed_s = time.perf_counter() - started
        report.scenarios.append(result)
    return report


def _build_mp_jobs(
    store_path: str,
    receipts_path: str,
    workers: int,
    txns_per_worker: int,
    batch: int,
    pool_pages: int,
    crash: bool,
    seed: int = 7,
) -> tuple[list[dict], dict[int, dict[int, bytes]], dict[int, dict]]:
    jobs: list[dict] = []
    planned_payloads: dict[int, dict[int, bytes]] = {}
    registry: dict[int, dict] = {}
    for w in range(workers):
        rng = random.Random(seed + w * 101)
        txn_specs: list[dict] = []
        crash_txn_index = rng.randrange(txns_per_worker) if crash else -1
        crash_point = rng.choice(PRE_COMMIT_POINTS) if crash else None
        crash_after = rng.randint(1, batch) if crash_point == "msync_data" else None
        for t in range(txns_per_worker):
            txn_id = 5000 + w * 1000 + t
            pages = rng.sample(range(pool_pages), min(batch, pool_pages))
            page_specs = []
            planned: dict[int, bytes] = {}
            for pid in pages:
                page_specs.append({"page": pid, "worker": w, "seq": t})
                planned[pid] = pattern_payload(txn_id, pid, worker_id=w, local_seq=t)
            planned_payloads[txn_id] = planned
            registry[txn_id] = {"worker_id": w, "local_seq": t}
            txn_spec: dict[str, Any] = {"txn_id": txn_id, "pages": page_specs}
            if crash and t == crash_txn_index:
                spec: dict[str, Any] = {"point": crash_point, "mode": "kill"}
                if crash_after is not None:
                    spec["after_pages"] = crash_after
                txn_spec["crash"] = spec
            txn_specs.append(txn_spec)
        jobs.append(
            {
                "mode": "engine",
                "store": store_path,
                "receipts": receipts_path,
                "worker_id": w,
                "txns": txn_specs,
            }
        )
    return jobs, planned_payloads, registry


def run_multiprocess(
    workdir: str | Path,
    *,
    workers: int = 6,
    txns_per_worker: int = 30,
    batch: int = 8,
    pool_pages: int = 256,
    crash: bool = False,
) -> CampaignReport:
    """Concurrent multi-process writeback, optionally with random kills."""

    label = "multiprocess-crash" if crash else "multiprocess-clean"
    root = Path(workdir) / label
    root.mkdir(parents=True, exist_ok=True)
    store_path = str(root / "store.dax")
    receipts_path = str(root / "receipts.jsonl")
    if os.path.exists(receipts_path):
        os.remove(receipts_path)
    if os.path.exists(store_path):
        os.remove(store_path)
    bootstrap = DaxStore.create(store_path, arena_slots=32768)
    bootstrap.close()

    jobs, planned_payloads, registry = _build_mp_jobs(
        store_path,
        receipts_path,
        workers,
        txns_per_worker,
        batch,
        pool_pages,
        crash,
    )
    report = CampaignReport(label)
    result = ScenarioResult(
        name=f"{workers}workersx{txns_per_worker}txns{'_crash' if crash else ''}",
        passed=False,
        returncode=None,
        outcome="concurrent-writeback",
    )
    started = time.perf_counter()
    procs: list[tuple[int, subprocess.Popen, Path]] = []
    job_dir = root / "jobs"
    job_dir.mkdir(exist_ok=True)
    try:
        for w, job in enumerate(jobs):
            job_path = job_dir / f"job-w{w}.json"
            job_path.write_text(json.dumps(job), encoding="utf-8")
            proc = subprocess.Popen(
                [sys.executable, "-m", "dax_recovery.worker", "--job", str(job_path)],
                cwd=str(REPO_ROOT),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            procs.append((w, proc, job_path))

        death_count = 0
        rc_map: dict[int, int] = {}
        for w, proc, _path in procs:
            stdout, stderr = proc.communicate(timeout=180)
            rc_map[w] = proc.returncode
            if proc.returncode == -9:
                death_count += 1
            elif proc.returncode != 0:
                result.violations.append(
                    Violation(
                        "worker_failed",
                        f"worker {w} rc={proc.returncode} stderr={stderr[-500:]}",
                    ).as_dict()
                )
        result.detail["returncodes"] = {str(w): rc for w, rc in rc_map.items()}
        result.detail["sigkill_workers"] = death_count

        store = DaxStore.open(store_path)
        try:
            if not crash:
                receipts = []
                with open(receipts_path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        if line.strip():
                            receipts.append(json.loads(line))
                model = replay_receipts(receipts, pool_pages)
                expected_len = max(int(r["length_pages"]) for r in receipts)
                result.detail["committed_receipts"] = len(receipts)
                violations = check_image_against_model(
                    store, model, expected_length_pages=expected_len
                )
                result.violations.extend(v.as_dict() for v in violations)
                audit = store.audit(
                    payload_fn=lambda pid, txn: _mp_payload(planned_payloads, pid, txn)
                )
                result.audit_errors.extend(audit.errors)
                if death_count:
                    result.violations.append(
                        Violation("unexpected_crash", f"{death_count} clean-run workers killed")
                        .as_dict()
                    )
            else:
                audit = store.audit(
                    payload_fn=lambda pid, txn: _mp_payload(planned_payloads, pid, txn)
                )
                result.audit_errors.extend(audit.errors)
                # Receipt-model comparison with reconciliation for crash txns
                # whose root was atomically accepted before the kill.
                receipts = []
                if os.path.exists(receipts_path):
                    with open(receipts_path, "r", encoding="utf-8") as handle:
                        for line in handle:
                            if line.strip():
                                receipts.append(json.loads(line))
                model = replay_receipts(receipts, pool_pages)
                for pid in range(store.length_pages):
                    actual = store.read_page(pid)
                    expected = model.get(pid, b"\x00" * 4096)
                    if actual == expected:
                        continue
                    provenance = audit.provenance.get(pid)
                    if provenance is None:
                        result.violations.append(
                            Violation("uncommitted_visible", f"page {pid} has no provenance").as_dict()
                        )
                        continue
                    txn_id = provenance[0]
                    planned_page = planned_payloads.get(txn_id, {}).get(pid)
                    if planned_page is not None and actual == planned_page:
                        continue  # crash txn was atomically committed by its root
                    result.violations.append(
                        Violation(
                            "mixed_or_stale_page",
                            f"page {pid} mismatch vs receipts and planned txn {txn_id}",
                            page=pid,
                        ).as_dict()
                    )
                if death_count == 0:
                    result.violations.append(
                        Violation("injection_failed", "crash campaign killed no workers").as_dict()
                    )
                result.detail["committed_receipts"] = len(receipts)
                result.detail["recovered_seq"] = store.seq
            result.detail["audit"] = {
                "data_pages": audit.data_pages,
                "tagged_slots": audit.tagged_slots,
                "orphan_data_slots": audit.orphan_tagged_slots,
                "payload_mismatches": audit.payload_mismatches,
            }
            result.passed = not result.violations and not result.audit_errors
        finally:
            store.close()
    except Exception as exc:  # noqa: BLE001
        result.violations.append(
            Violation("harness_error", f"{type(exc).__name__}: {exc}").as_dict()
        )
        result.passed = False
    finally:
        result.elapsed_s = time.perf_counter() - started
    report.scenarios.append(result)
    return report


def _mp_payload(planned: dict[int, dict[int, bytes]], page_id: int, txn_id: int) -> bytes:
    if txn_id in planned and page_id in planned[txn_id]:
        return planned[txn_id][page_id]
    return pattern_payload(txn_id, page_id)


def run_naive_negative_control(workdir: str | Path) -> list[dict[str, Any]]:
    """Run both naive incident scenarios via SIGKILL workers and inspect."""

    from .naive import inspect_naive_dir

    root = Path(workdir) / "naive-negative-control"
    root.mkdir(parents=True, exist_ok=True)
    reports: list[dict[str, Any]] = []
    for scenario, crash_after in (
        ("early_length_tail_hole", 3),
        ("late_length_stale", 2),
    ):
        scenario_dir = root / scenario
        scenario_dir.mkdir(parents=True, exist_ok=True)
        job = {"mode": "naive", "dir": str(scenario_dir), "scenario": scenario,
               "crash_after_pages": crash_after}
        rc, stdout, stderr, _ = _spawn_worker(job, scenario_dir)
        inspection = inspect_naive_dir(str(scenario_dir), scenario)
        reports.append(
            {
                "scenario": scenario,
                "worker_returncode": rc,
                "inspection": inspection.as_dict(),
                "stderr_tail": stderr[-300:],
            }
        )
    return reports
