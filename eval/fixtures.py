#!/usr/bin/env python3
"""Write the demo fixtures: a baseline, a clean batch, and a broken one.

    python eval/fixtures.py

Produces, under data/:

    baseline.jsonl        35 clean runs, summary only, no row data
    2026-11-25.csv        a normal Wednesday
    2026-11-25-broken.csv the same day with three real defects stacked

The broken batch carries one defect of each kind on purpose: a structural break
that must stop the pipeline, and two drifts that must not. A demo that shows
only the dramatic failure does not show the decision the tool is actually for.
"""

from __future__ import annotations

import csv
import json
import sys
from dataclasses import asdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "drift"))
sys.path.insert(0, str(ROOT))

from datetime import timedelta

import contract as contract_mod
from checks import observe

from eval.cases import (
    DEFECT_DATE,
    HISTORY_DAYS,
    HISTORY_END,
    generate,
    null_jump,
    rows_dropped,
    unknown_category,
)

DATA = ROOT / "data"


def write_csv(path: Path, batch) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(batch.columns)
        w.writerows(batch.rows)


def main() -> int:
    DATA.mkdir(exist_ok=True)
    c = contract_mod.load(ROOT / "contracts" / "learner_events.yml")

    bl_path = DATA / "baseline.jsonl"
    with bl_path.open("w", encoding="utf-8") as fh:
        for i in range(HISTORY_DAYS):
            d = (HISTORY_END - timedelta(days=HISTORY_DAYS - 1 - i)).isoformat()
            fh.write(json.dumps(asdict(observe(c, generate(d)))) + "\n")

    clean = generate(DEFECT_DATE)
    write_csv(DATA / f"{DEFECT_DATE}.csv", clean)

    broken = generate(DEFECT_DATE)
    unknown_category(broken)      # breaking: value outside a closed set
    rows_dropped(broken)          # suspect: 40% of rows silently filtered
    null_jump(broken)             # suspect: null rate jumped on device
    write_csv(DATA / f"{DEFECT_DATE}-broken.csv", broken)

    for p in sorted(DATA.iterdir()):
        print(f"  {p.relative_to(ROOT)}  {p.stat().st_size:,} bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
