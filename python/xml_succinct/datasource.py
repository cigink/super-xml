"""PySpark custom DataSource for splittable XML record parsing.

Distribution model (see the repo's execution plan):

- `partitions()` runs on the driver: enumerate files, and — per the size-aware
  routing — emit one InputPartition per small/medium file (bin-packed),
  byte-range partitions for splittable huge files, and a single whole-file
  partition for unsplittable ones. Content-blind arithmetic only; no parsing.

- `read(partition)` runs on executors: read the bytes, call the Rust native
  core (which realigns byte ranges to record boundaries and parses), yield
  results. The heavy work is native with the GIL released.

Requires Databricks Runtime 15.4+ / serverless environment version 2 (Python
DataSource API), or Apache Spark 4.0+.
"""

from dataclasses import dataclass
from typing import Iterator, List, Sequence

from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

# Default target partition size — mirrors Spark's own maxPartitionBytes.
_DEFAULT_TARGET_BYTES = 128 * 1024 * 1024
# Only byte-range-split a file when it exceeds the target by this factor,
# so a file just over target becomes one partition instead of target + runt.
_SPLIT_FACTOR = 1.5
# Compressed formats that cannot be seeked/split — must go to one partition.
_NONSEEKABLE_SUFFIXES = (".gz", ".bz2", ".zip", ".xml.gz")


@dataclass
class WholeFilePartition(InputPartition):
    """One or more complete files parsed by a single task (small-file bin, or
    an unsplittable file)."""

    paths: List[str]


@dataclass
class RangePartition(InputPartition):
    """A byte range of one large, splittable file. `read()` realigns to record
    boundaries via the native core, so approximate ranges are fine here."""

    path: str
    start: int
    length: int


def _is_splittable(path: str, has_row_tag: bool) -> bool:
    if not has_row_tag:
        return False  # nothing to seek record boundaries on
    return not path.lower().endswith(_NONSEEKABLE_SUFFIXES)


class XmlSuccinctSource(DataSource):
    @classmethod
    def name(cls) -> str:
        return "xmlsuccinct"

    def schema(self):
        # v1: the user declares the row shape. (Signature-string placeholder
        # until Arrow column extraction lands; real schema is user-supplied.)
        return self.options.get("schema", "record string")

    def reader(self, schema) -> "DataSourceReader":
        return _XmlSuccinctReader(dict(self.options))


class _XmlSuccinctReader(DataSourceReader):
    def __init__(self, options: dict):
        self.options = options
        self.row_tag = options["rowTag"]
        self.target = int(options.get("maxPartitionBytes", _DEFAULT_TARGET_BYTES))
        self.mem_budget = int(options.get("perTaskMemoryBytes", 4 * 1024**3))

    # --- driver-side planning: the size-aware router ---------------------
    def partitions(self) -> Sequence[InputPartition]:
        # Import kept inside the method (executor-safe rule; also avoids driver
        # requiring these at module import).
        from .fs import list_files_with_sizes  # thin fsspec/dbutils wrapper

        files = list_files_with_sizes(self.options["path"])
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
                # unsplittable: one whole-file task; fail fast if it can't fit
                if size > self.mem_budget:
                    raise ValueError(
                        f"{path} is {size} bytes and unsplittable "
                        f"(no rowTag or non-seekable), exceeding the per-task "
                        f"memory budget {self.mem_budget}. Provide a rowTag, "
                        f"decompress, or raise perTaskMemoryBytes."
                    )
                flush_bin()
                parts.append(WholeFilePartition([path]))
            elif size > split_threshold:
                # huge + splittable: even byte-range chunks (no runt tail)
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

    # --- executor-side read: native parse -------------------------------
    def read(self, partition: InputPartition) -> Iterator[tuple]:
        # Import the native extension on the executor, not at module load.
        from ._native import parse_partition_records
        from .fs import read_bytes, read_range

        if isinstance(partition, WholeFilePartition):
            for path in partition.paths:
                data = read_bytes(path)
                for rec in parse_partition_records(data, self.row_tag, 0, len(data)):
                    yield (rec,)
        elif isinstance(partition, RangePartition):
            # Read the range plus a tail overlap so a record straddling the
            # upper edge is complete; the native core trims to exact boundaries.
            data, base = read_range(
                partition.path, partition.start, partition.length, tail_overlap=self.target
            )
            lo = partition.start - base
            hi = lo + partition.length
            for rec in parse_partition_records(data, self.row_tag, lo, hi):
                yield (rec,)
