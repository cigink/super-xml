"""Shared input-based partition-sizing heuristic, used by both
`XmlSuccinctSource` (its own bin-packing/split logic) and
`read_many_small_files` (which sets Spark's own `spark.sql.files.*` file-
source configs so `binaryFile`'s built-in partitioning benefits too).

Mirrors the heuristic Spark's own built-in file sources use internally
(FileSourceScanExec's split-size calculation via
`spark.sql.files.maxPartitionBytes` / `openCostInBytes`): total bytes are
padded by a fixed per-file "open cost" (modeling per-file overhead as
phantom bytes, so many small files push the target down just as effectively
as one huge file pushes it up), then divided by a target partition count.

Deliberately does NOT try to detect executor/core count: Databricks
Serverless has no `sparkContext` to query (`spark.sparkContext` raises
`JVM_ATTRIBUTE_NOT_SUPPORTED` there), and Spark's own scheduler already
handles "more partitions than executors" cleanly (proven by this project's
own scaling-curve test: 14 tasks ran fine over ~7.5 concurrent slots).
`target_partitions` (default 200, matching `spark.sql.shuffle.partitions`'s
own default) is a size-planning input, not a promise about actual
parallelism.

Measured effect on the default XmlSuccinctSource reader: 2.01x throughput
(499.7s -> 248.9s) on a 65,536-small-file dataset, purely from switching to
this heuristic as the default — see ../databricks/RESULTS.md.
"""

# Mirrors spark.sql.files.openCostInBytes. Applying this padding in only the
# target-size calculation and not wherever files actually get grouped into a
# partition is a real bug, not a style choice — found and fixed via a test
# with 100,000 tiny files: the target shrank correctly but real bin-packing
# used raw bytes only, so nearly all of them landed in one partition anyway.
OPEN_COST_BYTES = 4 * 1024 * 1024
_FLOOR_BYTES = 16 * 1024 * 1024
_CEILING_BYTES = 512 * 1024 * 1024

# A SEPARATE, more conservative ceiling for anything where target bytes map
# DIRECTLY (1:1) to real bytes one native call must hold in memory at once
# — as opposed to the bin-packing target above, which is compared against
# OPEN-COST-PADDED effective size and so stays safe even at 512 MB (a 512 MB
# target still only accumulates ~19 MB of REAL bytes for ~123 tiny 156 KB
# files — open cost dominates).
#
# This distinction is load-bearing, found via a real OOM crash on
# Databricks Serverless, not a style choice: using the (auto-sized, possibly
# 512 MB) bin-packing target directly as a byte-range CHUNK size — where
# `chunk = file_size / ceil(file_size / target)` maps straight to real bytes
# a task must buffer + build a succinct DOM over + serialize to Arrow —
# crashed a Databricks Serverless Python worker with an OOM on a 100 x 1.8 GB
# dataset. The 128 MB value was implicitly validated safe by every
# large-file test in this project's own benchmark history (up to 171 GB,
# 813 MB/s, zero crashes) before auto-sizing existed.
#
# Reused for the SAME reason by read_many_small_files's file-batching
# accumulator (batch multiple whole files into one native call to amortize
# per-call FFI/Arrow-conversion overhead — real bytes across the whole batch
# also map 1:1 to what one call holds in memory, same risk, same fix).
SAFE_REAL_BYTES_PER_CALL = 128 * 1024 * 1024


def compute_auto_target(total_bytes: int, num_files: int, target_partitions: int) -> int:
    """The input-based BIN-PACKING target (small/medium files), clamped to a
    sane range. NOT safe to use directly for byte-range chunk sizing on
    large files — see `compute_split_chunk_target` and this module's
    `SAFE_REAL_BYTES_PER_CALL` docstring for why.
    """
    padded_total = total_bytes + num_files * OPEN_COST_BYTES
    computed = padded_total // max(target_partitions, 1)
    return int(min(max(computed, _FLOOR_BYTES), _CEILING_BYTES))


def compute_split_chunk_target(bin_pack_target: int) -> int:
    """The byte-range chunk size to use when splitting a large file,
    derived from (but capped well below) the bin-packing target — real
    bytes per task scale 1:1 with this value, unlike bin-packing's
    open-cost-padded comparison, so it needs its own, lower, empirically-
    validated ceiling.
    """
    return min(bin_pack_target, SAFE_REAL_BYTES_PER_CALL)
