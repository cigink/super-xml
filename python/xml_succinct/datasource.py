"""PySpark custom DataSource for splittable XML record parsing.

Distribution model (see the repo's execution plan):

- `partitions()` runs on the driver: enumerate files, and — per the size-aware
  routing — emit one InputPartition per small/medium file (bin-packed),
  byte-range partitions for splittable huge files, and a single whole-file
  partition for unsplittable ones. Content-blind arithmetic only; no parsing.

- `read(partition)` runs on executors: read the bytes, call the Rust native
  core (`parse_partition_arrow`, GIL released), yield a pyarrow.RecordBatch of
  the projected columns. Arrow output crosses the Python→JVM boundary
  columnar, not row-by-row.

Columns are declared via the `columns` option (JSON):

    [{"name": "title", "kind": "text",  "path": ["title"], "type": "utf8"},
     {"name": "year",  "kind": "text",  "path": ["year"],  "type": "int64"},
     {"name": "auth",  "kind": "text",  "path": ["author"],"type": "list_utf8"},
     {"name": "key",   "kind": "attr",  "path": [], "attr": "key", "type": "utf8"}]

Requires Databricks Runtime 15.4+ / serverless environment version 2 (Python
DataSource API with Arrow batch support), or Apache Spark 4.0+.
"""

import json
from dataclasses import dataclass
from typing import Iterator, List, Sequence

from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

_DEFAULT_TARGET_BYTES = 128 * 1024 * 1024
_SPLIT_FACTOR = 1.5
_NONSEEKABLE_SUFFIXES = (".gz", ".bz2", ".zip")

# xml-succinct column type -> Spark DDL type
_SPARK_TYPE = {
    "utf8": "string",
    "int64": "bigint",
    "float64": "double",
    "bool": "boolean",
    "list_utf8": "array<string>",
}


@dataclass
class WholeFilePartition(InputPartition):
    paths: List[str]


@dataclass
class RangePartition(InputPartition):
    path: str
    start: int
    length: int


def _lower(options: dict) -> dict:
    # Spark stores DataSource options in a case-insensitive map and hands them
    # to Python lower-cased. Normalize so callers can use natural camelCase
    # option names (rowTag, maxPartitionBytes, ...).
    return {k.lower(): v for k, v in options.items()}


def _parse_columns(options: dict) -> list:
    cols = json.loads(options["columns"])
    # normalize to the (name, kind, path, attr, type) tuple the native fn wants
    return [
        (c["name"], c["kind"], list(c.get("path", [])), c.get("attr", ""), c["type"])
        for c in cols
    ]


def _is_splittable(path: str, has_row_tag: bool) -> bool:
    if not has_row_tag:
        return False
    return not path.lower().endswith(_NONSEEKABLE_SUFFIXES)


class XmlSuccinctSource(DataSource):
    @classmethod
    def name(cls) -> str:
        return "xmlsuccinct"

    def schema(self):
        cols = json.loads(_lower(self.options)["columns"])
        return ", ".join(f"{c['name']} {_SPARK_TYPE[c['type']]}" for c in cols)

    def reader(self, schema) -> "DataSourceReader":
        return _XmlSuccinctReader(_lower(self.options))


class _XmlSuccinctReader(DataSourceReader):
    def __init__(self, options: dict):
        self.options = options  # already lower-cased by reader()
        self.row_tag = options["rowtag"]
        self.target = int(options.get("maxpartitionbytes", _DEFAULT_TARGET_BYTES))
        self.mem_budget = int(options.get("pertaskmemorybytes", 4 * 1024**3))
        # Optional cap on how many files to read (deterministic: first N by
        # sorted path). Handy for sampling and scaling experiments.
        mf = options.get("maxfiles")
        self.max_files = int(mf) if mf is not None else None
        self.schema_tuples = _parse_columns(options)

    # --- driver-side planning: the size-aware router --------------------
    def partitions(self) -> Sequence[InputPartition]:
        from .fs import list_files_with_sizes

        files = list_files_with_sizes(self.options["path"])
        if self.max_files is not None:
            files = files[: self.max_files]
        has_tag = bool(self.row_tag)
        split_threshold = int(self.target * _SPLIT_FACTOR)

        parts: List[InputPartition] = []
        bin_paths: List[str] = []
        bin_bytes = 0

        def flush_bin():
            nonlocal bin_paths, bin_bytes
            if bin_paths:
                parts.append(WholeFilePartition(bin_paths))
                bin_paths, bin_bytes = [], 0

        for path, size in files:
            if not _is_splittable(path, has_tag):
                if size > self.mem_budget:
                    raise ValueError(
                        f"{path} is {size} bytes and unsplittable (no rowTag or "
                        f"non-seekable), exceeding per-task memory budget "
                        f"{self.mem_budget}. Provide a rowTag, decompress, or "
                        f"raise perTaskMemoryBytes."
                    )
                flush_bin()
                parts.append(WholeFilePartition([path]))
            elif size > split_threshold:
                flush_bin()
                n = -(-size // self.target)  # ceil
                chunk = -(-size // n)
                off = 0
                while off < size:
                    parts.append(RangePartition(path, off, min(chunk, size - off)))
                    off += chunk
            elif bin_bytes + size > self.target:
                flush_bin()
                bin_paths, bin_bytes = [path], size
            else:
                bin_paths.append(path)
                bin_bytes += size
        flush_bin()
        return parts

    # --- executor-side read: native parse -> Arrow batch ----------------
    def read(self, partition: InputPartition) -> Iterator["object"]:
        from ._native import parse_partition_arrow
        from .fs import read_bytes, read_range

        tag = self.row_tag
        schema = self.schema_tuples

        if isinstance(partition, WholeFilePartition):
            for path in partition.paths:
                data = read_bytes(path)
                yield parse_partition_arrow(data, tag, 0, len(data), schema)
        elif isinstance(partition, RangePartition):
            data, base = read_range(partition.path, partition.start, partition.length, tag)
            lo = partition.start - base
            hi = lo + partition.length
            yield parse_partition_arrow(data, tag, lo, hi, schema)
