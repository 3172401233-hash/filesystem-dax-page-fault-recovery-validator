"""dax_recovery — crash-consistent DAX page-fault / msync recovery validator.

The package implements ``DaxStore``, a shadow-paged (COW) page store for
DAX-mapped files whose commit point is an atomically published, CRC-protected
dual root slot.  It also provides the fault-injection campaign, multi-process
writeback driver and SLO benchmarks used by the acceptance runner.

Public entry points:

* :class:`dax_recovery.engine.DaxStore` — the recovered DAX page store.
* :func:`dax_recovery.acceptance.run_acceptance` — the full acceptance suite.
* ``python3 -m dax_recovery.cli acceptance`` — command line runner.
"""

__version__ = "1.0.0"

from .engine import CommitInfo, DaxStore, FaultInjected
from .oracle import Violation, pattern_payload, replay_receipts

__all__ = [
    "DaxStore",
    "CommitInfo",
    "FaultInjected",
    "Violation",
    "pattern_payload",
    "replay_receipts",
    "__version__",
]
