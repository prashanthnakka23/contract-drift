"""Data contracts: what a dataset is supposed to look like.

A contract is a YAML file per dataset, checked into the repo next to the code
that consumes the data. That placement is the point. The producing team's schema
lives in their repo and changes on their schedule; this file records what the
consumer actually depends on, which is almost always a subset, and which is the
only thing worth alerting on.

Severity is declared per check, not per finding, and there are exactly two
levels:

    BREAKING  the pipeline should stop. A column vanished, a type changed, a
              primary key duplicated. Downstream output would be wrong, not
              merely different.
    SUSPECT   the pipeline should continue and someone should look. A null rate
              moved, a new category appeared, the row count is off trend.

Two levels rather than five, and distribution shifts never block. A checker that
halts production because a mean moved two sigma gets switched off within a week,
and then it catches nothing at all. The cost of a false block is not one failed
run; it is the whole check being disabled.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

BREAKING, SUSPECT = "breaking", "suspect"

UPSTREAM, US = "upstream", "us"

TYPES = {
    "int": lambda v: re.fullmatch(r"-?\d+", v) is not None,
    "float": lambda v: re.fullmatch(r"-?\d+(\.\d+)?([eE][-+]?\d+)?", v) is not None,
    "str": lambda v: True,
    "bool": lambda v: v.lower() in {"true", "false", "0", "1", "t", "f"},
    # Accepts a UTC "Z" and a numeric offset. The eval caught this rejecting
    # 2026-11-25T10:00:00Z, which is the most common serialisation there is; a
    # type checker that halts the pipeline on a correct timestamp is worse than
    # no type checker, because it gets switched off along with everything else.
    "timestamp": lambda v: re.fullmatch(
        r"\d{4}-\d{2}-\d{2}"
        r"([ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[-+]\d{2}:?\d{2})?)?", v) is not None,
}


@dataclass
class Column:
    name: str
    type: str = "str"
    nullable: bool = True
    min: float | None = None
    max: float | None = None
    allowed: list = field(default_factory=list)
    # Null rate we already live with. Drift is measured against this, not against
    # zero, because a column that is 12% null today is not an incident.
    expected_null_rate: float | None = None


@dataclass
class Contract:
    dataset: str
    owner_upstream: str
    columns: list
    primary_key: list = field(default_factory=list)
    timestamp_column: str | None = None
    freshness_hours: float | None = None
    # How far the row count may move from its seasonal baseline before it is
    # suspect. Generous by default: real traffic moves.
    row_count_tolerance: float = 0.30
    # Columns whose distribution is worth watching. Deliberately opt-in, because
    # watching every numeric column produces noise nobody reads.
    watch_distribution: list = field(default_factory=list)

    def column(self, name: str) -> Column | None:
        return next((c for c in self.columns if c.name == name), None)

    @property
    def names(self) -> list:
        return [c.name for c in self.columns]


def _parse_scalar(raw: str):
    s = raw.strip()
    if s.startswith(("'", '"')) and s.endswith(("'", '"')) and len(s) > 1:
        return s[1:-1]
    low = s.lower()
    if low in {"true", "yes"}:
        return True
    if low in {"false", "no"}:
        return False
    if low in {"null", "~", ""}:
        return None
    if re.fullmatch(r"-?\d+", s):
        return int(s)
    if re.fullmatch(r"-?\d+\.\d+", s):
        return float(s)
    if s.startswith("[") and s.endswith("]"):
        inner = s[1:-1].strip()
        if not inner:
            return []
        return [_parse_scalar(p) for p in inner.split(",")]
    return s


def load(path: str | Path) -> Contract:
    """Minimal YAML subset parser.

    Deliberately not PyYAML. This runs inside an Airflow worker image that
    somebody else owns, where adding a dependency means a ticket and a rebuild.
    The contract format is small enough to parse honestly, and the parser raises
    on anything it does not understand rather than guessing, because silently
    misreading a contract is worse than failing to read it.
    """
    text = Path(path).read_text(encoding="utf-8")
    top: dict = {}
    columns: list = []
    current: dict | None = None
    in_columns = False

    for lineno, raw in enumerate(text.splitlines(), 1):
        line = raw.split(" #")[0].rstrip() if " #" in raw else raw.rstrip()
        if not line.strip() or line.lstrip().startswith("#"):
            continue

        indent = len(line) - len(line.lstrip())

        if indent == 0:
            in_columns = False
            current = None
            if line.strip() == "columns:":
                in_columns = True
                continue
            if ":" not in line:
                raise ValueError(f"{path}:{lineno}: expected key: value, got {line!r}")
            k, _, v = line.partition(":")
            top[k.strip()] = _parse_scalar(v)
            continue

        if not in_columns:
            raise ValueError(f"{path}:{lineno}: indented line outside columns: {line!r}")

        stripped = line.lstrip()
        if stripped.startswith("- "):
            current = {}
            columns.append(current)
            stripped = stripped[2:]
            if not stripped:
                continue
        if current is None:
            raise ValueError(f"{path}:{lineno}: column field before any '- ' entry")
        if ":" not in stripped:
            raise ValueError(f"{path}:{lineno}: expected key: value, got {stripped!r}")
        k, _, v = stripped.partition(":")
        current[k.strip()] = _parse_scalar(v)

    missing = [k for k in ("dataset", "owner_upstream") if k not in top]
    if missing:
        raise ValueError(f"{path}: contract is missing required keys: {missing}")
    if not columns:
        raise ValueError(f"{path}: contract declares no columns")

    cols = []
    for c in columns:
        if "name" not in c:
            raise ValueError(f"{path}: a column entry has no name: {c}")
        bad = set(c) - {"name", "type", "nullable", "min", "max", "allowed",
                        "expected_null_rate"}
        if bad:
            raise ValueError(f"{path}: column {c['name']} has unknown keys {sorted(bad)}")
        if c.get("type", "str") not in TYPES:
            raise ValueError(f"{path}: column {c['name']} has unknown type "
                             f"{c.get('type')!r}; known: {sorted(TYPES)}")
        allowed = c.get("allowed") or []
        cols.append(Column(
            name=c["name"], type=c.get("type", "str"),
            nullable=bool(c.get("nullable", True)),
            min=c.get("min"), max=c.get("max"),
            allowed=[str(a) for a in (allowed if isinstance(allowed, list) else [allowed])],
            expected_null_rate=c.get("expected_null_rate"),
        ))

    known_top = {"dataset", "owner_upstream", "primary_key", "timestamp_column",
                 "freshness_hours", "row_count_tolerance", "watch_distribution"}
    bad_top = set(top) - known_top
    if bad_top:
        raise ValueError(f"{path}: unknown top-level keys {sorted(bad_top)}")

    def as_list(v):
        if v is None:
            return []
        return v if isinstance(v, list) else [v]

    contract = Contract(
        dataset=str(top["dataset"]),
        owner_upstream=str(top["owner_upstream"]),
        columns=cols,
        primary_key=[str(x) for x in as_list(top.get("primary_key"))],
        timestamp_column=top.get("timestamp_column"),
        freshness_hours=top.get("freshness_hours"),
        row_count_tolerance=float(top.get("row_count_tolerance", 0.30)),
        watch_distribution=[str(x) for x in as_list(top.get("watch_distribution"))],
    )

    for ref, label in [(contract.primary_key, "primary_key"),
                       (contract.watch_distribution, "watch_distribution")]:
        unknown = [c for c in ref if contract.column(c) is None]
        if unknown:
            raise ValueError(f"{path}: {label} names columns not in the contract: {unknown}")
    if contract.timestamp_column and contract.column(contract.timestamp_column) is None:
        raise ValueError(f"{path}: timestamp_column {contract.timestamp_column!r} "
                         f"is not in the contract")

    return contract


def to_json(contract: Contract) -> str:
    from dataclasses import asdict
    return json.dumps(asdict(contract), indent=2)
