"""Many-small-files reader: `binaryFile` + `mapInArrow`.

This is a *separate entry point* from `XmlSuccinctSource`
(`spark.read.format("xmlsuccinct")`), not a mode of it — and that separation
is deliberate, not a shortcut. `DataSourceReader.read(partition)` runs inside
an executor task with no `SparkSession` available, so it cannot itself call
`spark.read.format("binaryFile")`; that call has to happen at the driver
while composing the DataFrame. Keeping this as its own function means:

  - `format("xmlsuccinct")` reads (single files, byte-range-split large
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
"""

from typing import List, Tuple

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
# executors by XmlSuccinctSource's normal path — a real regression, not a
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
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
):
    """Read many small XML files under `path` into a DataFrame.

    `columns`: list of (name, kind, child_path, attr_name, type) tuples —
    kind is "text" or "attr", type is one of utf8/int64/float64/bool/list_utf8.
    Same shape `XmlSuccinctSource`'s `columns` JSON option produces after
    parsing, so callers can share a column-spec builder between the two.

    Raises `ValueError` (before any parsing happens — this is a metadata-only
    check) if any file exceeds `max_file_bytes`, since binaryFile cannot
    split a large file the way `format("xmlsuccinct")` does.
    """
    raw = spark.read.format("binaryFile").load(path).select("path", "length", "content")

    max_len = raw.agg({"length": "max"}).collect()[0][0]
    if max_len is not None and max_len > max_file_bytes:
        raise ValueError(
            f"read_many_small_files: found a file of {max_len} bytes under "
            f"{path!r}, exceeding max_file_bytes={max_file_bytes}. This reader "
            f"loads each file whole (no byte-range splitting) — for large "
            f"files use spark.read.format('xmlsuccinct') instead, which "
            f"splits them across executors. Raise max_file_bytes only if you "
            f"are certain a whole-file-per-task load fits comfortably in one "
            f"executor's memory."
        )

    out_schema = _output_schema_ddl(columns)

    def process_batch(iterator):
        # Import inside the function: this runs in the executor's Python
        # worker, not the driver — matches XmlSuccinctSource's own convention.
        from ._native import parse_partition_arrow

        for batch in iterator:
            contents = batch.column("content")
            any_row = False
            for i in range(len(contents)):
                data = contents[i].as_py()
                if not data:
                    continue
                any_row = True
                yield parse_partition_arrow(data, row_tag, 0, len(data), columns)
            if not any_row:
                import pyarrow as pa

                fields = [
                    (name, {"utf8": pa.string(), "int64": pa.int64(), "float64": pa.float64(),
                             "bool": pa.bool_(), "list_utf8": pa.list_(pa.string())}[ty])
                    for name, _, _, _, ty in columns
                ]
                yield pa.RecordBatch.from_pylist([], schema=pa.schema(fields))

    return raw.select("content").mapInArrow(process_batch, out_schema)
