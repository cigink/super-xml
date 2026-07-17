"""Databricks Serverless job entry point: read large XML with xml-succinct.

Runs as a Python-script job task on serverless compute (environment version 2
/ DBR 15.4+). The `xml-succinct` wheel must be attached as a dependency (see
databricks/README.md). No JVM native code is involved, so serverless permits
it — the parsing runs in the executor Python workers via the CPython
extension, and only columnar Arrow batches cross into the JVM.

Parameters via job parameters / widgets (with sensible defaults for the
Wikipedia dump shape):
  input_path : path/glob to the XML file(s), e.g. /Volumes/main/default/xml/wiki.xml
  row_tag    : the repeating record element, e.g. "page"
"""

import json
import sys

from pyspark.sql import SparkSession

from xml_succinct import XmlSuccinctSource


def main(input_path: str, row_tag: str) -> None:
    spark = SparkSession.builder.getOrCreate()
    spark.dataSource.register(XmlSuccinctSource)

    # Column projection — adjust to the document. This example targets the
    # MediaWiki <page> shape: title (text), id (text->int), and the revision's
    # nested timestamp.
    columns = json.dumps(
        [
            {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
            {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
            {"name": "revision_ts", "kind": "text", "path": ["revision", "timestamp"], "type": "utf8"},
        ]
    )

    df = (
        spark.read.format("xmlsuccinct")
        .option("rowTag", row_tag)
        .option("columns", columns)
        # 128 MB byte-range splits for large single files; tune per cluster.
        .option("maxPartitionBytes", str(128 * 1024 * 1024))
        .load(input_path)
    )

    df.printSchema()
    n = df.count()
    print(f"parsed {n} <{row_tag}> records from {input_path}")
    df.show(10, truncate=False)

    # Example aggregate to prove distributed execution end to end.
    df.createOrReplaceTempView("records")
    spark.sql(
        "SELECT year(to_timestamp(revision_ts)) AS yr, count(*) AS n "
        "FROM records WHERE revision_ts IS NOT NULL GROUP BY yr ORDER BY yr"
    ).show(50)


if __name__ == "__main__":
    input_path = sys.argv[1] if len(sys.argv) > 1 else "/Volumes/main/default/xml/wiki.xml"
    row_tag = sys.argv[2] if len(sys.argv) > 2 else "page"
    main(input_path, row_tag)
