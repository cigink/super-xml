"""xml-succinct: distributed, splittable XML record parsing on the succinct DOM.

Three entry points:

- `parse_partition_records(doc: bytes, row_tag, start, end)` — the low-level
  native call (implemented in Rust via PyO3): parse the records a byte range
  owns. Splittable and lossless (see the Rust crate's parity tests).

- `XmlSuccinctSource` — a PySpark custom DataSource wrapping the above, so
  `spark.read.format("xmlsuccinct")` distributes parsing across executors,
  splitting large files by byte range. Pure Python + a CPython native
  extension — no JVM native code, so it runs on Databricks Serverless
  (unlike a JNI/JAR DataSource).

- `read_many_small_files(spark, path, row_tag, columns)` — a separate
  function (not a mode of XmlSuccinctSource; see binary_reader.py for why)
  for directories of many small files: routes listing+reads through Spark's
  JVM-side `binaryFile` source instead of Python-side per-file opens.
  Measured ~3.2x faster than XmlSuccinctSource on 65k small files, but
  refuses (via a size guard) to run on large files, which it cannot split.

`xml_succinct.benchmarking` (import directly: `from xml_succinct.benchmarking
import ...`) is the shared harness for comparing this reader against other
Spark XML implementations -- N-run median/spread reporting, interleaved A/B
execution, and a hard correctness gate (content checksum, not just row
count) that disqualifies fast-but-wrong results rather than footnoting them.
"""

from ._native import parse_partition_arrow, parse_partition_records

__all__ = [
    "parse_partition_arrow",
    "parse_partition_records",
    "XmlSuccinctSource",
    "read_many_small_files",
]


def __getattr__(name):
    # Lazy import so `import xml_succinct` doesn't require pyspark to be
    # present (the native core is useful on its own), and so a normal
    # `format("xmlsuccinct")` read never even imports binary_reader.py.
    if name == "XmlSuccinctSource":
        from .datasource import XmlSuccinctSource

        return XmlSuccinctSource
    if name == "read_many_small_files":
        from .binary_reader import read_many_small_files

        return read_many_small_files
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
