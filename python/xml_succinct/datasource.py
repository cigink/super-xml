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
        # "auto" (default) computes the target from the input itself once
        # files are listed (see _resolve_target); an explicit byte count
        # keeps the old fixed behavior. A number can't be resolved yet here
        # because it may depend on total input size, which isn't known until
        # partitions() lists the files.
        self.target_option = str(options.get("maxpartitionbytes", "auto"))
        self.target_partitions = int(options.get("targetpartitions", 200))
        self.mem_budget = int(options.get("pertaskmemorybytes", 4 * 1024**3))
        # Optional cap on how many files to read (deterministic: first N by
        # sorted path). Handy for sampling and scaling experiments.
        mf = options.get("maxfiles")
        self.max_files = int(mf) if mf is not None else None
        # Concurrency for reading bin-packed small files within one task.
        # Per-file opens are latency-bound (network round-trips to object
        # storage), not CPU-bound, and both the read and the Rust parse
        # release the GIL — so threads keep many opens in flight and give a
        # large speedup on many-small-files. 1 = sequential (old behavior).
        self.read_concurrency = int(options.get("readconcurrency", 32))
        # A precomputed file index, so we skip the (slow) directory listing +
        # per-file stat at read time. Two forms, auto-detected:
        #   - contains "/"  -> a single parquet index file (columns path,size),
        #                      read via pyarrow (no Spark, no listing)
        #   - otherwise     -> a Unity Catalog table name, read via the active
        #                      SparkSession
        # Both must expose columns `path` (a readable /Volumes/... path) and
        # `size` (bytes). Build one once, reuse across runs.
        self.manifest = options.get("manifest")
        self.schema_tuples = _parse_columns(options)

    # Mirrors spark.sql.files.openCostInBytes: a fixed per-file cost, applied
    # as phantom bytes both when sizing the target (_resolve_target) AND when
    # bin-packing files into a partition (partitions()). Applying it in only
    # one of the two places is a real bug, not a style choice: the target
    # scalar alone doesn't shrink partitions for many-tiny-files unless the
    # packer that fills partitions also "counts" each file as costing more
    # than its real bytes — otherwise thousands of 1 KB files just keep
    # accumulating toward a target sized in tens/hundreds of MB, landing
    # nearly all of them in one partition regardless of what the target says.
    _OPEN_COST_BYTES = 4 * 1024 * 1024

    def _resolve_target(self, files: List[tuple]) -> int:
        """Compute the partition-size target, either from the fixed option or,
        by default, from the input itself (`maxPartitionBytes="auto"`).

        Mirrors the heuristic Spark's own built-in file sources use
        internally (FileSourceScanExec's split-size calculation via
        `spark.sql.files.maxPartitionBytes` / `openCostInBytes`): total bytes
        are padded by `_OPEN_COST_BYTES` per file, then divided by a target
        partition count. This scalar is a *reference size*; the actual
        per-file open-cost padding that shrinks small-file partition sizes
        happens in the bin-packing loop below, using the same constant.

        Deliberately does NOT try to detect executor/core count: Databricks
        Serverless has no `sparkContext` to query (`spark.sparkContext`
        raises `JVM_ATTRIBUTE_NOT_SUPPORTED` there), and Spark's own
        scheduler already handles "more partitions than executors" cleanly
        (proven by this project's own scaling-curve test: 14 tasks ran fine
        over ~7.5 concurrent slots). `targetPartitions` (default 200, matching
        `spark.sql.shuffle.partitions`'s own default) is a size-planning
        input, not a promise about actual parallelism.
        """
        if self.target_option.lower() != "auto":
            return int(self.target_option)

        total_bytes = sum(size for _, size in files)
        padded_total = total_bytes + len(files) * self._OPEN_COST_BYTES
        computed = padded_total // max(self.target_partitions, 1)
        # Clamp to sane bounds: never below open_cost-scale (pointless churn)
        # or above 512 MB (a single task shouldn't own more than that).
        return int(min(max(computed, 16 * 1024 * 1024), 512 * 1024 * 1024))

    def _load_manifest(self):
        m = self.manifest
        if "/" in m:
            import pyarrow.parquet as pq

            t = pq.read_table(m, columns=["path", "size"])
            return list(zip(t.column("path").to_pylist(), t.column("size").to_pylist()))
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        rows = spark.read.table(m).select("path", "size").collect()
        return [(r["path"], int(r["size"])) for r in rows]

    # --- driver-side planning: the size-aware router --------------------
    def partitions(self) -> Sequence[InputPartition]:
        from .fs import list_files_with_sizes

        # A manifest skips directory listing entirely: read the precomputed
        # (path, size) index instead of stat-ing every file. This is the fix
        # for the small-files listing bottleneck.
        if self.manifest:
            files = self._load_manifest()
            if self.max_files is not None:
                files = files[: self.max_files]
        else:
            files = list_files_with_sizes(self.options["path"], limit=self.max_files)
        self.target = self._resolve_target(files)
        return self._route_files(files)

    def _route_files(self, files: List[tuple]) -> List[InputPartition]:
        """The size-aware router: given (path, size) pairs and `self.target`
        already resolved, decide unsplittable-whole-file / byte-range-split /
        bin-packed-small-file for each. Extracted from partitions() so the
        routing logic itself (not just _resolve_target's scalar) is directly
        testable -- this is the loop the auto-sizing open-cost padding
        actually has to affect, per _OPEN_COST_BYTES's docstring.
        """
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
            else:
                # Bin-pack using open-cost-padded size, not raw bytes: this
                # is what makes many small files actually get spread across
                # more partitions instead of all piling into one bin sized
                # by real bytes alone (see _OPEN_COST_BYTES's docstring).
                effective_size = size + self._OPEN_COST_BYTES
                if bin_bytes + effective_size > self.target:
                    flush_bin()
                    bin_paths, bin_bytes = [path], effective_size
                else:
                    bin_paths.append(path)
                    bin_bytes += effective_size
        flush_bin()
        return parts

    # --- executor-side read: native parse -> Arrow batch ----------------
    def read(self, partition: InputPartition) -> Iterator["object"]:
        from ._native import parse_partition_arrow
        from .fs import read_bytes, read_range

        tag = self.row_tag
        schema = self.schema_tuples

        if isinstance(partition, WholeFilePartition):
            paths = partition.paths
            if self.read_concurrency <= 1 or len(paths) <= 1:
                for path in paths:
                    data = read_bytes(path)
                    yield parse_partition_arrow(data, tag, 0, len(data), schema)
            else:
                # Read + parse files concurrently: opens are network-latency
                # bound, and both read_bytes and parse_partition_arrow release
                # the GIL, so this keeps many round-trips in flight at once.
                from concurrent.futures import ThreadPoolExecutor

                def work(path):
                    data = read_bytes(path)
                    return parse_partition_arrow(data, tag, 0, len(data), schema)

                with ThreadPoolExecutor(max_workers=self.read_concurrency) as ex:
                    for batch in ex.map(work, paths):
                        yield batch
        elif isinstance(partition, RangePartition):
            data, base = read_range(partition.path, partition.start, partition.length, tag)
            lo = partition.start - base
            hi = lo + partition.length
            yield parse_partition_arrow(data, tag, lo, hi, schema)
