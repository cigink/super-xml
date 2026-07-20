"""Many-small-files reader: `binaryFile` + `mapInArrow`.

This is a *separate entry point* from `SuperXmlSource`
(`spark.read.format("superxml")`), not a mode of it — and that separation
is deliberate, not a shortcut. `DataSourceReader.read(partition)` runs inside
an executor task with no `SparkSession` available, so it cannot itself call
`spark.read.format("binaryFile")`; that call has to happen at the driver
while composing the DataFrame. Keeping this as its own function means:

  - `format("superxml")` reads (single files, byte-range-split large
    files, file-trigger/streaming micro-batches) are a completely different
    code path that never imports this module — zero overhead, not "the
    branch isn't taken" but "the code isn't in the call graph at all."
  - This function is opt-in, used only when you explicitly call it for a
    many-small-files directory.

Measured on Databricks Serverless (65,536 x 156 KB files, 10 GB total):
758.9s (this project's manifest+sequential reader) -> 237.2s using this
approach — Spark's own JVM-side `binaryFile` source does the file listing and
opens (its natively-parallel I/O path), avoiding the Python-side open()-per-
file cost and the FUSE-mount concurrency ceiling that capped client-side
threading at ~1.4x. See ../databricks/RESULTS.md for the full comparison.

This reader also applies the same input-based auto-sizing that gave
SuperXmlSource a 2.01x speedup (see _sizing.py) — but to `binaryFile`'s
OWN partitioning, via the real `spark.sql.files.maxPartitionBytes` config,
since `binaryFile` is Spark's built-in source and has no `.option()` hook of
ours to receive a target through. This is a DELIBERATE, DOCUMENTED SIDE
EFFECT, not a scoped setting: Spark configs are read lazily at query-PLAN
time (i.e. when the caller later triggers an action like `.count()`), which
happens after this function has already returned — so there is no way to
"set the config, build the DataFrame, then restore it" from inside this
function; restoring here would revert the config before the caller's action
ever sees it. The config is therefore left set for the rest of the Spark
session. Pass `target_partitions=None` to skip this and leave whatever
config value was already in place untouched.
"""

from typing import List, Optional, Tuple

from . import _sizing

# (name, kind, path, attr, type) — the tuple shape parse_partition_arrow expects.
ColumnSpec = Tuple[str, str, List[str], str, str]

_SPARK_TYPE = {
    "utf8": "string",
    "int64": "long",
    "float64": "double",
    "bool": "boolean",
    "list_utf8": "array<string>",
}

# Default guard: binaryFile loads each whole file into memory as one column
# value, with no byte-range splitting. Fine for small files; a large file
# routed here loads whole into a single task instead of being split across
# executors by SuperXmlSource's normal path — a real regression, not a
# style choice. So by default we refuse files above this size and point the
# caller at the byte-range-splitting reader instead.
DEFAULT_MAX_FILE_BYTES = 256 * 1024 * 1024


def _output_schema_ddl(columns: List[ColumnSpec]) -> str:
    return ", ".join(f"{name} {_SPARK_TYPE[ty]}" for name, _, _, _, ty in columns)


def read_many_small_files(
    spark,
    path: str,
    row_tag: str,
    columns: List[ColumnSpec],
    max_file_bytes: Optional[int] = DEFAULT_MAX_FILE_BYTES,
    target_partitions: Optional[int] = 200,
    skip_size_stats: bool = False,
):
    """Read many small XML files under `path` into a DataFrame.

    `columns`: list of (name, kind, child_path, attr_name, type) tuples —
    kind is "text" or "attr", type is one of utf8/int64/float64/bool/list_utf8.
    Same shape `SuperXmlSource`'s `columns` JSON option produces after
    parsing, so callers can share a column-spec builder between the two.

    Raises `ValueError` (before any parsing happens — this is a metadata-only
    check) if any file exceeds `max_file_bytes`, since binaryFile cannot
    split a large file the way `format("superxml")` does. Pass `None` to
    skip this check entirely.

    `target_partitions` (default 200): drives the same input-based auto-sizing
    formula as `SuperXmlSource`'s `maxPartitionBytes="auto"`, applied here
    via Spark's own `spark.sql.files.maxPartitionBytes`/`openCostInBytes`
    configs (see this module's docstring for why that's a session-level side
    effect, not a scoped setting). Pass `None` to leave Spark's file-source
    config untouched.

    `skip_size_stats` (default False): opt out of the one-time length-stats
    aggregation (`.agg(...).collect()`) entirely. That collect is a real,
    non-cached Spark action; it's cheap next to the parse, but in a tight
    benchmark loop that calls this function once per timed iteration it adds
    up. This is the ONLY way to skip it, and it is deliberately explicit:
    the OOM guard (`max_file_bytes`) fundamentally needs `max_len`, which
    only the collect can supply, so skipping the collect necessarily disables
    the guard. Requiring a dedicated flag (rather than inferring "skip" from
    `max_file_bytes=None` plus `target_partitions=None`) keeps the caller from
    silently losing large-file protection as a side effect of unrelated
    tuning. When set, `max_file_bytes` and `target_partitions` are ignored.
    """
    from pyspark.sql import functions as F

    raw = spark.read.format("binaryFile").load(path).select("path", "length", "content")

    need_stats = not skip_size_stats and (
        max_file_bytes is not None or target_partitions is not None
    )
    if need_stats:
        stats = raw.agg(
            F.max("length").alias("max_len"),
            F.sum("length").alias("total_len"),
            F.count("length").alias("n"),
        ).collect()[0]
        max_len, total_len, num_files = stats["max_len"], stats["total_len"], stats["n"]

        if max_file_bytes is not None and max_len is not None and max_len > max_file_bytes:
            raise ValueError(
                f"read_many_small_files: found a file of {max_len} bytes under "
                f"{path!r}, exceeding max_file_bytes={max_file_bytes}. This reader "
                f"loads each file whole (no byte-range splitting) — for large "
                f"files use spark.read.format('superxml') instead, which "
                f"splits them across executors. Raise max_file_bytes only if you "
                f"are certain a whole-file-per-task load fits comfortably in one "
                f"executor's memory."
            )
    else:
        total_len, num_files = 0, 0

    if target_partitions is not None and num_files:
        auto_target = _sizing.compute_auto_target(total_len or 0, num_files, target_partitions)
        # spark.sql.files.openCostInBytes is on Databricks Serverless's
        # (Spark Connect) config disallow-list -- setting it raises
        # CONFIG_NOT_AVAILABLE, found via a real serverless run, not assumed.
        # No loss: Spark's own default (4 MB) already equals
        # _sizing.OPEN_COST_BYTES, so there's nothing to change there anyway.
        # maxPartitionBytes is the one config that actually needs to move;
        # still wrapped defensively in case a future/different serverless
        # environment also disallows it -- this is a best-effort throughput
        # optimization, not a correctness requirement, so a blocked config
        # should degrade to "read still works, just without the tuning"
        # rather than crash the whole call.
        try:
            spark.conf.set("spark.sql.files.maxPartitionBytes", str(auto_target))
        except Exception:
            pass

    out_schema = _output_schema_ddl(columns)

    def process_batch(iterator):
        # Import inside the function: this runs in the executor's Python
        # worker, not the driver — matches SuperXmlSource's own convention.
        from ._native import parse_arrow_binary_column
        import pyarrow as pa

        def empty_batch():
            fields = [
                (name, {"utf8": pa.string(), "int64": pa.int64(), "float64": pa.float64(),
                         "bool": pa.bool_(), "list_utf8": pa.list_(pa.string())}[ty])
                for name, _, _, _, ty in columns
            ]
            return pa.RecordBatch.from_pylist([], schema=pa.schema(fields))

        # ZERO-COPY input path: hand the whole Arrow batch's `content` column
        # (a Binary/LargeBinary array) straight to Rust via the Arrow C Data
        # Interface. No `.as_py()` per file, no `b"".join`, no `Vec<u8>`
        # marshaling — Rust reads each document's bytes as a &[u8] slice
        # directly out of Spark's own Arrow buffer.
        #
        # This is why no size-grouping is needed anymore: the input bytes
        # already live in Spark's batch (shared, not copied), and Spark sizes
        # those batches. Per-document memory is one succinct DOM at a time.
        # The large-file guard still lives above (`max_file_bytes` check).
        any_row = False
        for batch in iterator:
            content = batch.column("content")
            if len(content) == 0:
                continue
            any_row = True
            yield parse_arrow_binary_column(content, row_tag, columns)
        if not any_row:
            yield empty_batch()

    return raw.select("content").mapInArrow(process_batch, out_schema)
