"""Regression test for the OOM found on real Databricks Serverless: a large
bin-packing target (from auto-sizing clamping to its 512 MB ceiling) must
NOT be used directly as a byte-range chunk size for splitting large files,
because real bytes-per-task scale 1:1 with chunk size (unlike bin-packing's
open-cost-padded comparison, where a big target still yields tiny real
per-task bytes for small files).
"""

import pytest

pytest.importorskip("pyspark")

from xml_succinct import _sizing  # noqa: E402
from xml_succinct.datasource import RangePartition, _XmlSuccinctReader  # noqa: E402


def test_split_chunk_target_is_capped_below_bin_pack_ceiling():
    # A bin-packing target at the 512 MB ceiling must not become a 512 MB
    # byte-range chunk size.
    assert _sizing.compute_split_chunk_target(512 * 1024 * 1024) <= 128 * 1024 * 1024


def test_large_file_bulk_produces_safe_chunk_sizes_under_auto_sizing():
    # Reproduces the crashing scenario directly: 100 x ~1.8 GB files, the
    # same shape as the real dataset that OOM'd. With auto-sizing, the
    # bin-packing target clamps to 512 MB, but every RangePartition's chunk
    # must still be capped at the safe (empirically-proven) ceiling.
    files = [(f"f{i}", 1_800_000_000) for i in range(100)]
    r = _XmlSuccinctReader({"rowtag": "page", "columns": "[]"})
    r.target = r._resolve_target(files)
    assert r.target == 512 * 1024 * 1024  # confirms this test exercises the clamp

    parts = r._route_files(files)
    range_parts = [p for p in parts if isinstance(p, RangePartition)]
    assert range_parts, "expected large files to be byte-range split"
    max_chunk = max(p.length for p in range_parts)
    assert max_chunk <= 128 * 1024 * 1024, (
        f"chunk size {max_chunk} exceeds the safe ceiling — this is exactly "
        f"the shape of input that OOM'd a real Databricks Serverless worker"
    )
