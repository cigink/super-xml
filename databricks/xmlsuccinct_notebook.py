# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
import json
import time

from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)

INPUT = "/Volumes/workspace/default/polars_xml_data/wiki_139972.xml"
ROW_TAG = "page"
# 128 MB byte-range splits -> ~14 partitions for the 1.8 GB file, distributed
# across serverless executors.
MAX_PART_BYTES = 128 * 1024 * 1024

columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
    {"name": "revision_ts", "kind": "text", "path": ["revision", "timestamp"], "type": "utf8"},
])

df = (spark.read.format("xmlsuccinct")
      .option("rowTag", ROW_TAG)
      .option("columns", columns)
      .option("maxPartitionBytes", str(MAX_PART_BYTES))
      .load(INPUT))

df.printSchema()

# COMMAND ----------
import subprocess
# file size for throughput
size_bytes = int(subprocess.check_output(["stat", "-c", "%s", INPUT]).split()[0])

t0 = time.time()
count = df.count()          # forces full distributed parse+extract of every partition
elapsed = time.time() - t0

mb = size_bytes / (1024 * 1024)
print(f"parsed {count} <{ROW_TAG}> records from {mb:.0f} MB in {elapsed:.1f}s "
      f"= {mb/elapsed:.0f} MB/s, {count/elapsed:,.0f} records/s")

# COMMAND ----------
df.show(10, truncate=False)

# COMMAND ----------
# Distributed aggregation over the parsed 1.8 GB, and a captured summary.
df.createOrReplaceTempView("records")
hist = spark.sql(
    "SELECT year(to_timestamp(revision_ts)) AS yr, count(*) AS n "
    "FROM records WHERE revision_ts IS NOT NULL GROUP BY yr ORDER BY yr DESC LIMIT 10"
).collect()

summary = {
    "input_mb": round(mb),
    "record_count": count,
    "parse_seconds": round(elapsed, 1),
    "throughput_mb_s": round(mb / elapsed),
    "records_per_s": round(count / elapsed),
    "schema": df.schema.simpleString(),
    "top_years": [{"yr": r["yr"], "n": r["n"]} for r in hist],
}
dbutils.notebook.exit(json.dumps(summary, default=str))
