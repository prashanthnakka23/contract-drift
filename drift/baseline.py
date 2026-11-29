"""Rolling baseline of what this dataset normally looks like.

The row-count check is the reason this file exists, and it is the check most
pipelines get wrong.

A fixed threshold ("fail if fewer than 10M rows") is the usual approach and it
fails in both directions. It fires every Sunday on a weekday-shaped dataset, so
people widen it until it never fires, at which point an upstream filter can drop
a third of the data and the count still clears the bar. Row count is the single
most dangerous check in a pipeline precisely because a wrong one looks
plausible: nothing errors, the DAG is green, and the number is simply smaller
than it should be.

So the baseline is seasonal. Monday is compared against other Mondays. Anything
else compares a dataset against a week that does not look like it.

Stored as JSONL, one observation per run, appended. A database would be the
obvious choice and the wrong one: this has to run in an Airflow worker that
somebody else owns, and a file on the DAG's own storage is one less thing to
provision before the check can run at all.
"""

from __future__ import annotations

import json
import statistics
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path

# Fewer than this many same-weekday observations and the baseline declines to
# judge. A check that starts alerting from a single prior run is a check whose
# first week is pure noise, which is the week people decide whether to keep it.
MIN_OBSERVATIONS = 3


@dataclass
class Observation:
    run_date: str                  # YYYY-MM-DD
    weekday: int                   # 0 = Monday
    row_count: int
    null_rates: dict = field(default_factory=dict)
    means: dict = field(default_factory=dict)
    categories: dict = field(default_factory=dict)   # column -> sorted values seen


class Baseline:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.observations: list = []
        if self.path.exists():
            for line in self.path.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    self.observations.append(Observation(**json.loads(line)))

    def append(self, obs: Observation) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(asdict(obs)) + "\n")
        self.observations.append(obs)

    def same_weekday(self, weekday: int) -> list:
        return [o for o in self.observations if o.weekday == weekday]

    def expected_rows(self, weekday: int):
        """Median and spread of row count for this weekday.

        Median rather than mean, and median absolute deviation rather than
        standard deviation. One catastrophic run, which is exactly the kind of
        run that gets recorded during an incident, drags a mean far enough to
        hide the next one.
        """
        peers = self.same_weekday(weekday)
        if len(peers) < MIN_OBSERVATIONS:
            return None
        counts = [o.row_count for o in peers]
        med = statistics.median(counts)
        mad = statistics.median([abs(c - med) for c in counts]) or 1.0
        return med, mad, len(counts)

    def expected_null_rate(self, column: str):
        rates = [o.null_rates[column] for o in self.observations if column in o.null_rates]
        if len(rates) < MIN_OBSERVATIONS:
            return None
        return statistics.median(rates)

    def expected_mean(self, column: str):
        vals = [o.means[column] for o in self.observations if column in o.means]
        if len(vals) < MIN_OBSERVATIONS:
            return None
        med = statistics.median(vals)
        mad = statistics.median([abs(v - med) for v in vals]) or 1e-9
        return med, mad

    def known_categories(self, column: str) -> set:
        """Every value ever seen in this column, across all runs.

        Union rather than most-recent, so a category that appears monthly is not
        reported as new every month.
        """
        seen: set = set()
        for o in self.observations:
            seen.update(o.categories.get(column, []))
        return seen


def weekday_of(run_date: str) -> int:
    return datetime.strptime(run_date, "%Y-%m-%d").weekday()
