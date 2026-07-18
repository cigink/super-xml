"""Tests for the Phase 0 benchmark harness: N-run stats, interleaved A/B,
and the correctness gate that must fail closed on disagreement.
"""

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from xml_succinct.benchmarking import (  # noqa: E402
    BenchmarkSummary,
    RunResult,
    checksum_dataframe,
    correctness_gate,
    interleaved_ab,
    run_n_times,
    summarize_comparison,
)


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("xmlsuccinct-benchmarking-test")
        .getOrCreate()
    )
    yield s
    s.stop()


def test_checksum_is_order_independent(spark):
    df1 = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], "id int, v string")
    df2 = spark.createDataFrame([(3, "c"), (1, "a"), (2, "b")], "id int, v string")
    assert checksum_dataframe(df1) == checksum_dataframe(df2)


def test_checksum_differs_on_different_content(spark):
    df1 = spark.createDataFrame([(1, "a"), (2, "b")], "id int, v string")
    df2 = spark.createDataFrame([(1, "a"), (2, "z")], "id int, v string")
    assert checksum_dataframe(df1) != checksum_dataframe(df2)


def test_run_n_times_discards_first_by_default(spark):
    calls = []

    def fn():
        calls.append(1)
        return spark.createDataFrame([(1,)], "id int")

    results = run_n_times(fn, n=4, discard_first=True)
    assert len(calls) == 4  # still executed 4 times (real warm-up cost paid)
    assert len(results) == 3  # but only 3 kept/reported


def test_summary_median_and_spread():
    s = BenchmarkSummary(label="x", runs=[
        RunResult(seconds=10.0, record_count=5, checksum=42),
        RunResult(seconds=12.0, record_count=5, checksum=42),
        RunResult(seconds=11.0, record_count=5, checksum=42),
    ])
    assert s.median_seconds == 11.0
    assert s.record_count == 5
    assert s.checksum == 42


def test_summary_raises_on_internally_inconsistent_record_count():
    s = BenchmarkSummary(label="x", runs=[
        RunResult(seconds=1.0, record_count=5, checksum=1),
        RunResult(seconds=1.0, record_count=6, checksum=1),  # non-deterministic!
    ])
    with pytest.raises(ValueError, match="varied across its own runs"):
        _ = s.record_count


def test_interleaved_ab_runs_every_candidate_each_round(spark):
    order = []

    def make(label, n):
        def fn():
            order.append(label)
            return spark.range(n).toDF("id")
        return fn

    summaries = interleaved_ab(
        {"a": make("a", 3), "b": make("b", 3)}, rounds=3, discard_first_round=True
    )
    # 3 rounds x 2 candidates = 6 calls total; strict round-robin order
    assert order == ["a", "b", "a", "b", "a", "b"]
    assert len(summaries["a"].runs) == 2  # first round discarded
    assert len(summaries["b"].runs) == 2


def test_correctness_gate_passes_when_all_agree():
    summaries = {
        "a": BenchmarkSummary(label="a", runs=[RunResult(1.0, 10, 99)]),
        "b": BenchmarkSummary(label="b", runs=[RunResult(2.0, 10, 99)]),
    }
    correctness_gate(summaries)  # should not raise


def test_correctness_gate_fails_on_count_mismatch():
    summaries = {
        "a": BenchmarkSummary(label="a", runs=[RunResult(1.0, 10, 99)]),
        "b": BenchmarkSummary(label="b", runs=[RunResult(2.0, 11, 99)]),  # different count!
    }
    with pytest.raises(ValueError, match="record counts disagree"):
        correctness_gate(summaries)


def test_correctness_gate_fails_on_checksum_mismatch_even_if_counts_match():
    # The "arguably worse" case: same row count, silently different content.
    summaries = {
        "a": BenchmarkSummary(label="a", runs=[RunResult(1.0, 10, 99)]),
        "b": BenchmarkSummary(label="b", runs=[RunResult(2.0, 10, 12345)]),
    }
    with pytest.raises(ValueError, match="content checksums disagree"):
        correctness_gate(summaries)


def test_summarize_comparison_computes_speedup(spark):
    def fast():
        return spark.range(5).toDF("id")

    def slow():
        return spark.range(5).toDF("id")

    summaries = interleaved_ab({"slow": slow, "fast": fast}, rounds=2, discard_first_round=False)
    # force known timings so the speedup math is checkable
    summaries["slow"].runs = [RunResult(10.0, 5, summaries["slow"].runs[0].checksum)]
    summaries["fast"].runs = [RunResult(5.0, 5, summaries["fast"].runs[0].checksum)]
    report = summarize_comparison(summaries, baseline="slow")
    assert report["candidates"]["fast"]["speedup_vs_baseline"] == 2.0
    assert report["candidates"]["slow"]["speedup_vs_baseline"] == 1.0


def test_summarize_comparison_raises_on_bad_correctness(spark):
    def a():
        return spark.range(5).toDF("id")

    def b():
        return spark.range(6).toDF("id")  # different count -> must not report a speedup

    summaries = interleaved_ab({"a": a, "b": b}, rounds=2, discard_first_round=False)
    with pytest.raises(ValueError):
        summarize_comparison(summaries, baseline="a")
