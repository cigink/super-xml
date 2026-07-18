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


def compute_auto_target(total_bytes: int, num_files: int, target_partitions: int) -> int:
    """The input-based partition-size target, clamped to a sane range."""
    padded_total = total_bytes + num_files * OPEN_COST_BYTES
    computed = padded_total // max(target_partitions, 1)
    return int(min(max(computed, _FLOOR_BYTES), _CEILING_BYTES))
