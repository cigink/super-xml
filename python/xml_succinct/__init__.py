"""xml-succinct: distributed, splittable XML record parsing on the succinct DOM.

Two entry points:

- `parse_partition_records(doc: bytes, row_tag, start, end)` — the low-level
  native call (implemented in Rust via PyO3): parse the records a byte range
  owns. Splittable and lossless (see the Rust crate's parity tests).

- `XmlSuccinctSource` — a PySpark custom DataSource wrapping the above, so
  `spark.read.format("xmlsuccinct")` distributes parsing across executors.
  Pure Python + a CPython native extension — no JVM native code, so it runs
  on Databricks Serverless (unlike a JNI/JAR DataSource).
"""

from ._native import parse_partition_arrow, parse_partition_records

__all__ = ["parse_partition_arrow", "parse_partition_records", "XmlSuccinctSource"]


def __getattr__(name):
    # Lazy import so `import xml_succinct` doesn't require pyspark to be present
    # (the native core is useful on its own).
    if name == "XmlSuccinctSource":
        from .datasource import XmlSuccinctSource

        return XmlSuccinctSource
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
