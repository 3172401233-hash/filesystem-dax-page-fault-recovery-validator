#!/usr/bin/env bash
# One-command verification for the DAX page-fault / msync crash-recovery validator.
#
#   ./run_checks.sh            # unittest suite + quick acceptance (all scenarios)
#   ./run_checks.sh --full     # use the larger full campaign profile
#   ./run_checks.sh --quick    # explicitly select the quick profile
#   DAX_ACCEPT_DIR=/mnt/dax ./run_checks.sh   # run against a real DAX mount
#
# The acceptance step writes artifacts/acceptance-report.json and exits non-zero
# if any invariant or SLO gate fails.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

PYTHON_BIN="${PYTHON:-python3}"

echo "==> [1/2] unit + integration tests (stdlib unittest)"
"$PYTHON_BIN" -m unittest discover -s tests -v

echo
echo "==> [2/2] acceptance: real mmap/msync, SIGKILL fault injection, multi-process writeback, SLO gates"
FULL=0
PASS_ARGS=()
for arg in "$@"; do
  if [ "$arg" = "--full" ]; then
    FULL=1
  else
    PASS_ARGS+=("$arg")
  fi
done
if [ "$FULL" -eq 0 ]; then
  PASS_ARGS=(--quick "${PASS_ARGS[@]}")
fi
"$PYTHON_BIN" -m dax_recovery.cli acceptance "${PASS_ARGS[@]}"
