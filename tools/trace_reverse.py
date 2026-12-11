#!/usr/bin/env python3
"""Trace one production CLI invocation with ``tracemalloc``.

This is the measurement boundary wrapper used by ``tools/measure_suffix.py``
and usable directly::

    MLD_TRACE_OUT=peak.json python3 -B tools/trace_reverse.py reverse SRC -o DST

``tracemalloc`` starts before the package is imported, so the recorded Python
allocation peak covers interpreter/import setup plus the whole production
interval (source acceptance, bounded-memory reversal, pre-publish stage
verification and publication return).  The CLI's JSON result is printed on
stdout as usual; the peak sample is written to the path in
``MLD_TRACE_OUT``.
"""
import json
import os
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

tracemalloc.start(1)

from minimal_lexicon_dag.__main__ import main  # noqa: E402

try:
    rc = main()
except SystemExit as exc:  # pragma: no cover - main returns int today
    rc = exc.code if isinstance(exc.code, int) else 1

_current, peak = tracemalloc.get_traced_memory()
trace_path = os.environ.get('MLD_TRACE_OUT')
if trace_path:
    with open(trace_path, 'w', encoding='utf-8') as handle:
        json.dump({'rc': rc, 'current_bytes': _current, 'peak_bytes': peak}, handle)

sys.exit(rc or 0)
