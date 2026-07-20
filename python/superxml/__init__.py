"""super-xml: distributed, splittable XML record parsing on the succinct DOM.

Start here:

- `read(spark, path, row_tag, columns, *, many_small_files=False)` — the one
  entry point most callers want. Default reads splittable large files via the
  `format("superxml")` DataSource; flip `many_small_files=True` for a directory
  of many small files. One signature over both underlying paths below.

Underlying pieces (used by `read`, or directly if you prefer):

- `parse_partition_records(doc: bytes, row_tag, start, end)` — the low-level
  native call (implemented in Rust via PyO3): parse the records a byte range
  owns. Splittable and lossless (see the Rust crate's parity tests).

- `SuperXmlSource` — a PySpark custom DataSource wrapping the above, so
  `spark.read.format("superxml")` distributes parsing across executors,
  splitting large files by byte range. Pure Python + a CPython native
  extension — no JVM native code, so it runs on Databricks Serverless
  (unlike a JNI/JAR DataSource).

- `read_many_small_files(spark, path, row_tag, columns)` — a separate
  function (not a mode of SuperXmlSource; see binary_reader.py for why)
  for directories of many small files: routes listing+reads through Spark's
  JVM-side `binaryFile` source instead of Python-side per-file opens.
  Measured ~3.2x faster than SuperXmlSource on 65k small files, but
  refuses (via a size guard) to run on large files, which it cannot split.

`superxml.benchmarking` (import directly: `from superxml.benchmarking
import ...`) is the shared harness for comparing this reader against other
Spark XML implementations -- N-run median/spread reporting, interleaved A/B
execution, and a hard correctness gate (content checksum, not just row
count) that disqualifies fast-but-wrong results rather than footnoting them.
"""

from ._native import parse_partition_arrow, parse_partition_records

__all__ = [
    "parse_partition_arrow",
    "parse_partition_records",
    "SuperXmlSource",
    "read",
    "read_many_small_files",
]


def __getattr__(name):
    # Lazy import so `import superxml` doesn't require pyspark to be
    # present (the native core is useful on its own), and so a normal
    # `format("superxml")` read never even imports binary_reader.py.
    if name == "SuperXmlSource":
        from .datasource import SuperXmlSource

        return SuperXmlSource
    if name == "read":
        from .reader import read

        return read
    if name == "read_many_small_files":
        from .binary_reader import read_many_small_files

        return read_many_small_files
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
