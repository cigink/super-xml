# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
import json
from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)

INPUT = "/Volumes/workspace/default/polars_xml_data/wiki_sample.xml"
ROW_TAG = "page"

columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
    {"name": "revision_ts", "kind": "text", "path": ["revision", "timestamp"], "type": "utf8"},
])

df = (spark.read.format("xmlsuccinct")
      .option("rowTag", ROW_TAG)
      .option("columns", columns)
      .load(INPUT))

df.printSchema()

# COMMAND ----------
count = df.count()
print(f"parsed {count} <{ROW_TAG}> records")
df.show(10, truncate=False)

# COMMAND ----------
# Prove distributed aggregation end to end, and return a captured summary.
df.createOrReplaceTempView("records")
hist = spark.sql(
    "SELECT year(to_timestamp(revision_ts)) AS yr, count(*) AS n "
    "FROM records WHERE revision_ts IS NOT NULL GROUP BY yr ORDER BY yr"
).collect()

sample = [
    {"title": r["title"], "id": r["id"], "revision_ts": r["revision_ts"]}
    for r in df.limit(5).collect()
]

summary = {
    "record_count": count,
    "schema": df.schema.simpleString(),
    "sample_rows": sample,
    "year_histogram": [{"yr": r["yr"], "n": r["n"]} for r in hist],
}
dbutils.notebook.exit(json.dumps(summary, default=str))
