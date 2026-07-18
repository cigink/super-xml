# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# Real A/B on the DEFAULT reader (format("xmlsuccinct"), not the special
# binaryFile hybrid) against the existing 65,536-small-file dataset:
#   old fixed 128 MB target (~80 partitions, real-bytes-only bin-packing)
#   vs. new auto default (~533 partitions expected, open-cost-padded)
# Same manifest (skips listing) both times, so this isolates the effect of
# partition count/sizing alone, not listing cost.
import json
import time

from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)

MANIFEST = "/Volumes/workspace/default/polars_xml_data/xml_index_parquet"
SMALL_DIR = "/Volumes/workspace/default/polars_xml_data/smallfiles"
columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])


def run(max_partition_bytes):
    opts = (spark.read.format("xmlsuccinct")
            .option("rowTag", "page")
            .option("columns", columns)
            .option("manifest", MANIFEST))
    if max_partition_bytes is not None:
        opts = opts.option("maxPartitionBytes", str(max_partition_bytes))
    df = opts.load(SMALL_DIR)
    t0 = time.time()
    cnt = df.count()
    secs = round(time.time() - t0, 1)
    return cnt, secs


# COMMAND ----------
count_fixed, secs_fixed = run(128 * 1024 * 1024)  # old default, explicit

# COMMAND ----------
count_auto, secs_auto = run(None)  # new default: "auto"

# COMMAND ----------
summary = {
    "fixed_128mb": {"records": count_fixed, "seconds": secs_fixed,
                     "files_per_s": round(65536 / secs_fixed)},
    "auto": {"records": count_auto, "seconds": secs_auto,
             "files_per_s": round(65536 / secs_auto)},
    "counts_match": count_fixed == count_auto,
    "speedup": round(secs_fixed / secs_auto, 2) if secs_auto else None,
}
dbutils.notebook.exit(json.dumps(summary, default=str))
