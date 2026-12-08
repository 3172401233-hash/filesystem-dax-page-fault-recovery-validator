"""Command line interface for dax_recovery."""

from __future__ import annotations

import argparse
import json
import os
import sys

from .acceptance import run_acceptance
from .engine import DaxStore
from .slo import bench_write_overhead, measure_memory_scaling, measure_recovery_time


def _cmd_acceptance(args: argparse.Namespace) -> int:
    report = run_acceptance(workdir=args.dir, quick=args.quick, report_path=args.report)
    return 0 if report["passed"] else 1


def _cmd_init(args: argparse.Namespace) -> int:
    store = DaxStore.create(args.path, arena_slots=args.slots, overwrite=args.force)
    print(json.dumps(store.root_info(), indent=2, sort_keys=True))
    store.close()
    return 0


def _cmd_inspect(args: argparse.Namespace) -> int:
    store = DaxStore.open(args.path)
    try:
        report = store.audit()
        out = {
            "root": store.root_info(),
            "audit": {
                "ok": report.ok,
                "data_pages": report.data_pages,
                "tagged_slots": report.tagged_slots,
                "reachable_slots": report.reachable_slots,
                "orphan_data_slots": report.orphan_tagged_slots,
                "errors": report.errors[:50],
            },
        }
        print(json.dumps(out, indent=2, sort_keys=True))
        return 0 if report.ok else 2
    finally:
        store.close()


def _cmd_recover(args: argparse.Namespace) -> int:
    import time

    started = time.perf_counter()
    store = DaxStore.open(args.path)
    elapsed = time.perf_counter() - started
    print(
        json.dumps(
            {
                "path": args.path,
                "open_recover_s": round(elapsed, 6),
                "seq": store.seq,
                "txn_id": store.txn_id,
                "length_pages": store.length_pages,
                "committed_size": store.committed_size,
                "root_offset": store.root_offset,
                "root_node": store.root_node,
                "alloc_cursor": store.alloc_cursor,
            },
            indent=2,
        )
    )
    store.close()
    return 0


def _cmd_read(args: argparse.Namespace) -> int:
    store = DaxStore.open(args.path)
    try:
        if args.page is not None:
            data = store.read_page(args.page)
        else:
            data = store.read(args.offset, args.length)
        if args.hex:
            print(data.hex())
        else:
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.write(b"\n")
        return 0
    finally:
        store.close()


def _cmd_write(args: argparse.Namespace) -> int:
    if os.path.exists(args.path):
        store = DaxStore.open(args.path)
    else:
        store = DaxStore.create(args.path, arena_slots=args.slots)
    try:
        if args.hex:
            data = bytes.fromhex(args.hex)
        elif args.text is not None:
            raw = args.text.encode("utf-8")
            data = raw + b"\x00" * max(0, 4096 - len(raw))
        else:
            data = b"\x00" * 4096
        info = store.write(args.page, data, offset=args.offset, txn_id=args.txn)
        print(json.dumps(info.__dict__, indent=2))
        return 0
    finally:
        store.close()


def _cmd_bench(args: argparse.Namespace) -> int:
    result = bench_write_overhead(
        args.dir or os.path.dirname(os.path.abspath(args.path or ".")),
        batch_pages=args.batch,
        iterations=args.iterations,
        rounds=args.rounds,
    )
    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


def _cmd_memory(args: argparse.Namespace) -> int:
    result = measure_memory_scaling(args.dir or ".")
    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


def _cmd_recovery_time(args: argparse.Namespace) -> int:
    result = measure_recovery_time(args.path, repeats=args.repeats)
    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dax_recovery",
        description="Crash-consistent DAX page store + fault/recovery validator",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_acc = sub.add_parser("acceptance", help="run the full acceptance suite")
    p_acc.add_argument("--quick", action="store_true")
    p_acc.add_argument("--dir", default=None)
    p_acc.add_argument("--report", default=None)
    p_acc.set_defaults(func=_cmd_acceptance)

    p_init = sub.add_parser("init", help="create an empty DAX store")
    p_init.add_argument("path")
    p_init.add_argument("--slots", type=int, default=8192)
    p_init.add_argument("--force", action="store_true")
    p_init.set_defaults(func=_cmd_init)

    p_inspect = sub.add_parser("inspect", help="open and fully audit a store")
    p_inspect.add_argument("path")
    p_inspect.set_defaults(func=_cmd_inspect)

    p_rec = sub.add_parser("recover", help="recover and print authoritative root state")
    p_rec.add_argument("path")
    p_rec.set_defaults(func=_cmd_recover)

    p_read = sub.add_parser("read", help="read a committed page or byte range")
    p_read.add_argument("path")
    p_read.add_argument("--page", type=int, default=None)
    p_read.add_argument("--offset", type=int, default=0)
    p_read.add_argument("--length", type=int, default=4096)
    p_read.add_argument("--hex", action="store_true")
    p_read.set_defaults(func=_cmd_read)

    p_write = sub.add_parser("write", help="commit one page write")
    p_write.add_argument("path")
    p_write.add_argument("--page", type=int, required=True)
    p_write.add_argument("--offset", type=int, default=0)
    p_write.add_argument("--hex", default=None)
    p_write.add_argument("--text", default=None)
    p_write.add_argument("--txn", type=int, default=None)
    p_write.add_argument("--slots", type=int, default=8192)
    p_write.set_defaults(func=_cmd_write)

    p_bench = sub.add_parser("bench", help="measure write P99 overhead vs raw mmap")
    p_bench.add_argument("--dir", default=None)
    p_bench.add_argument("--batch", type=int, default=128)
    p_bench.add_argument("--iterations", type=int, default=120)
    p_bench.add_argument("--rounds", type=int, default=7)
    p_bench.add_argument("--path", default=None, help=argparse.SUPPRESS)
    p_bench.set_defaults(func=_cmd_bench)

    p_mem = sub.add_parser("memory", help="measure RSS scaling with file size")
    p_mem.add_argument("--dir", default=None)
    p_mem.set_defaults(func=_cmd_memory)

    p_rt = sub.add_parser("recovery-time", help="time fresh-process recovery")
    p_rt.add_argument("path")
    p_rt.add_argument("--repeats", type=int, default=3)
    p_rt.set_defaults(func=_cmd_recovery_time)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
