"""Unit tests for the maxPartitionBytes="auto" sizing heuristic.

Pure Python -- no Spark session needed, since _resolve_target is a plain
function on the reader's already-collected options + file listing. Verifies
the two directions the input-based heuristic is supposed to move in: many
small files should shrink the target (open-cost-per-file dominates), and a
large total volume should grow it (up to the clamp) -- without ever needing
to know cluster/executor count.
"""

import pytest

pytest.importorskip("pyspark")

from xml_succinct.datasource import _XmlSuccinctReader  # noqa: E402


def _reader(**opts):
    base = {"rowtag": "page", "columns": "[]"}
    base.update(opts)
    return _XmlSuccinctReader(base)


def test_explicit_value_bypasses_auto():
    r = _reader(maxpartitionbytes="64000000")
    assert r._resolve_target([("f", 1)]) == 64_000_000


def test_default_is_auto():
    r = _reader()
    assert r.target_option == "auto"


def test_auto_shrinks_for_many_tiny_files():
    # What actually matters isn't the target scalar in isolation -- it's
    # whether many tiny files get spread across multiple partitions instead
    # of all piling into one bin sized by real (tiny) bytes. This exercises
    # the open-cost-padded bin-packing loop directly (not just _resolve_target),
    # since that's where the earlier version of this test caught a real bug:
    # padding only the target scalar, and not the accumulation that fills
    # bins, left 100,000 x 1 KB files landing in a single partition.
    files = [(f"f{i}", 1024) for i in range(100_000)]
    r = _reader()
    r.target = r._resolve_target(files)
    parts = r._route_files(files)
    assert len(parts) > 1, "100,000 tiny files should not all land in one partition"
    # Each partition should hold a bounded, roughly similar number of files
    # (open-cost padding -> ~self.target // open_cost files per bin), not an
    # arbitrary lopsided split.
    sizes = [len(p.paths) for p in parts]
    assert max(sizes) < len(files)  # no single partition owns everything


def test_auto_grows_for_huge_total_volume():
    # A handful of very large files -> total bytes dominate, target should
    # grow toward (and clamp at) the 512 MB ceiling.
    files = [("big1", 200 * 1024**3), ("big2", 200 * 1024**3)]
    r = _reader()
    target = r._resolve_target(files)
    assert target == 512 * 1024 * 1024  # ceiling


def test_auto_moderate_input_lands_between_floor_and_ceiling():
    # 200 files x 50 MB = 10 GB total, default targetPartitions=200 ->
    # roughly 50 MB/partition before open-cost padding -- comfortably
    # inside the clamp range, not pinned to either extreme.
    files = [(f"f{i}", 50 * 1024 * 1024) for i in range(200)]
    r = _reader()
    target = r._resolve_target(files)
    assert 16 * 1024 * 1024 < target < 512 * 1024 * 1024


def test_target_partitions_option_changes_the_result():
    files = [(f"f{i}", 10 * 1024 * 1024) for i in range(50)]  # 500 MB total
    coarse = _reader(targetpartitions="10")._resolve_target(files)   # fewer, bigger partitions
    fine = _reader(targetpartitions="100")._resolve_target(files)    # more, smaller partitions
    assert coarse > fine
