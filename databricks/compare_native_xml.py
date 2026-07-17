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
MAX_PART_BYTES = 128 * 1024 * 1024


def timed(fn):
    t0 = time.time()
    val = fn()
    return val, round(time.time() - t0, 1)


# COMMAND ----------
# --- Native Spark built-in XML data source ---
# Explicit schema (no inference pass) so this measures parse speed, matching
# what xml-succinct does (it also takes explicit columns). title + id are
# unambiguous scalars -> clean apples-to-apples.
native_err = None
native_count = native_secs = None
try:
    native_df = (spark.read.format("xml")
                 .option("rowTag", ROW_TAG)
                 .schema("title string, id bigint")
                 .load(INPUT))
    native_count, native_secs = timed(native_df.count)
except Exception as e:
    native_err = f"{type(e).__name__}: {e}"[:400]

# COMMAND ----------
# --- xml-succinct DataSource ---
columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])
succ_df = (spark.read.format("xmlsuccinct")
           .option("rowTag", ROW_TAG)
           .option("columns", columns)
           .option("maxPartitionBytes", str(MAX_PART_BYTES))
           .load(INPUT))
succ_count, succ_secs = timed(succ_df.count)

# COMMAND ----------
import subprocess
mb = int(subprocess.check_output(["stat", "-c", "%s", INPUT]).split()[0]) / (1024 * 1024)

summary = {
    "input_mb": round(mb),
    "native_xml": (
        {"error": native_err} if native_err else
        {"count": native_count, "seconds": native_secs, "mb_s": round(mb / native_secs)}
    ),
    "xml_succinct": {"count": succ_count, "seconds": succ_secs, "mb_s": round(mb / succ_secs)},
    "counts_match": (native_count == succ_count) if native_count is not None else None,
}
if native_secs and succ_secs:
    summary["succinct_vs_native_speed"] = round(native_secs / succ_secs, 2)
dbutils.notebook.exit(json.dumps(summary, default=str))
