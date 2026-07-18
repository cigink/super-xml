"""Shared benchmark harness (Phase 0 of the "fastest Spark XML implementation"
campaign). One module, imported by every benchmark notebook, instead of the
copy-pasted timing/comparison boilerplate scattered across earlier
one-off `databricks/*.py` scripts in this repo's history.

Encodes the methodology this project's own mistakes taught it:

- A single-shot timing is not a result. `run_n_times` discards the first run
  (warm-up/JIT/cache effects) and reports median + spread across the rest —
  the discipline that would have caught the cold-vs-warm-cluster confusion
  seen earlier (two consecutive numbers differing by ~25% turned out to be
  a real, reproducible gap, not noise, only because TWO runs were compared,
  not one).
- `interleaved_ab` runs candidates in strict round-robin (A, B, A, B, ...)
  rather than "all of A, then all of B" — so cluster drift/autoscaling state
  hits every candidate equally instead of biasing whichever ran later.
- `correctness_gate` is a hard failure, not a footnote: a benchmark result
  with a different row count or content checksum than its peers is
  disqualified, not reported as "also fast."
"""

from dataclasses import dataclass, field
from statistics import median
from typing import Callable, Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def checksum_dataframe(df: DataFrame) -> int:
    """An order-independent content checksum, scalable to any size.

    Order independence matters because partition-based collection order can
    differ run to run even for identical content — sorting a huge DataFrame
    just to checksum it would also be wasteful. Instead: hash each row
    (Spark's built-in `hash()`, deterministic per row's column values) and
    SUM the hashes across all rows. Sum is commutative/order-independent,
    computed as a single distributed aggregate (no driver-side collect of
    row data), and cheap even at hundreds of GB. This trades cryptographic
    collision-resistance for scalability, which is the right trade for a
    benchmark correctness gate, not a security boundary.
    """
    row = df.select(F.sum(F.hash(*df.columns).cast("long")).alias("chk")).collect()[0]
    return int(row["chk"] or 0)


@dataclass
class RunResult:
    seconds: float
    record_count: int
    checksum: int


@dataclass
class BenchmarkSummary:
    label: str
    runs: List[RunResult] = field(default_factory=list)

    @property
    def median_seconds(self) -> float:
        return median(r.seconds for r in self.runs)

    @property
    def spread_pct(self) -> float:
        secs = [r.seconds for r in self.runs]
        if not secs or median(secs) == 0:
            return 0.0
        return round((max(secs) - min(secs)) / median(secs) * 100, 1)

    @property
    def record_count(self) -> int:
        counts = {r.record_count for r in self.runs}
        if len(counts) != 1:
            raise ValueError(
                f"{self.label}: record count varied across its own runs ({counts}) "
                f"-- this candidate is non-deterministic, not just possibly wrong "
                f"relative to other candidates."
            )
        return counts.pop()

    @property
    def checksum(self) -> int:
        sums = {r.checksum for r in self.runs}
        if len(sums) != 1:
            raise ValueError(
                f"{self.label}: content checksum varied across its own runs "
                f"({sums}) -- same red flag as record_count varying."
            )
        return sums.pop()

    def to_dict(self) -> dict:
        return {
            "label": self.label,
            "n_runs": len(self.runs),
            "median_seconds": round(self.median_seconds, 1),
            "spread_pct": self.spread_pct,
            "record_count": self.record_count,
            "checksum": self.checksum,
            "all_seconds": [round(r.seconds, 1) for r in self.runs],
        }


def run_n_times(
    fn: Callable[[], DataFrame],
    n: int = 4,
    discard_first: bool = True,
    timer: Optional[Callable[[], float]] = None,
) -> List[RunResult]:
    """Run `fn()` (which returns a lazy DataFrame; this triggers materialization
    via checksum + count) `n` times, discarding the first by default.

    `n=4, discard_first=True` -> 3 kept runs, matching this project's own
    established convention (median-of-3) used throughout its benchmarking.
    """
    import time

    _now = timer or time.time
    results: List[RunResult] = []
    for i in range(n):
        t0 = _now()
        df = fn()
        # checksum_dataframe triggers the actual computation (an action);
        # count() alone would trigger a SECOND, separate execution -- reuse
        # one materialization for both by counting from the same aggregate.
        cnt_row = df.select(F.count(F.lit(1)).alias("n")).collect()[0]
        chk = checksum_dataframe(df)
        secs = _now() - t0
        if discard_first and i == 0:
            continue  # still paid the cost (representative of real warm-up), just not counted
        results.append(RunResult(seconds=secs, record_count=int(cnt_row["n"]), checksum=chk))
    return results


def interleaved_ab(
    candidates: Dict[str, Callable[[], DataFrame]],
    rounds: int = 4,
    discard_first_round: bool = True,
) -> Dict[str, BenchmarkSummary]:
    """Run every candidate once per round, in the SAME fixed order each round
    (round-robin: A, B, C, A, B, C, ...), rather than "all of A, then all of
    B" -- so cluster warm-up/autoscaling/drift hits every candidate at the
    same points in the timeline instead of favoring whichever went last.
    First round discarded by default (warm-up), matching run_n_times.
    """
    import time

    summaries = {label: BenchmarkSummary(label=label) for label in candidates}
    for round_idx in range(rounds):
        for label, fn in candidates.items():
            t0 = time.time()
            df = fn()
            cnt_row = df.select(F.count(F.lit(1)).alias("n")).collect()[0]
            chk = checksum_dataframe(df)
            secs = time.time() - t0
            if discard_first_round and round_idx == 0:
                continue
            summaries[label].runs.append(
                RunResult(seconds=secs, record_count=int(cnt_row["n"]), checksum=chk)
            )
    return summaries


def correctness_gate(summaries: Dict[str, BenchmarkSummary]) -> None:
    """Hard failure if candidates disagree on record count or content
    checksum. A benchmark result that's fast but wrong is disqualified, not
    reported as "also fast" -- this must be called (and allowed to raise)
    before any speedup ratio is reported.
    """
    counts = {label: s.record_count for label, s in summaries.items()}
    if len(set(counts.values())) > 1:
        raise ValueError(f"record counts disagree across candidates: {counts}")
    checksums = {label: s.checksum for label, s in summaries.items()}
    if len(set(checksums.values())) > 1:
        raise ValueError(
            f"content checksums disagree across candidates: {checksums} -- "
            f"counts matched but content differs, which is arguably worse "
            f"(silently wrong data, not just an obviously-different count)."
        )


def summarize_comparison(summaries: Dict[str, BenchmarkSummary], baseline: str) -> dict:
    """Run correctness_gate, then produce the final report: per-candidate
    median/spread plus speedup vs. `baseline`. Raises (does not silently
    proceed) if correctness_gate fails.
    """
    correctness_gate(summaries)
    baseline_secs = summaries[baseline].median_seconds
    out = {"baseline": baseline, "candidates": {}}
    for label, s in summaries.items():
        d = s.to_dict()
        d["speedup_vs_baseline"] = (
            round(baseline_secs / s.median_seconds, 2) if s.median_seconds else None
        )
        out["candidates"][label] = d
    return out
