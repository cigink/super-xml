# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# Real A/B: read_many_small_files (binaryFile + mapInArrow hybrid) with the
# new auto-sizing (target_partitions=200, sets binaryFile's own Spark
# spark.sql.files.maxPartitionBytes/openCostInBytes configs) vs. the old
# behavior (target_partitions=None -> Spark's static 128 MB default, config
# untouched). Same 65,536-file dataset used throughout this session.
import json
import time

from xml_succinct import read_many_small_files

SMALL_DIR = "/Volumes/workspace/default/polars_xml_data/smallfiles"
COLUMNS = [
    ("title", "text", ["title"], "", "utf8"),
    ("id", "text", ["id"], "", "int64"),
]


def run(target_partitions):
    df = read_many_small_files(spark, SMALL_DIR, "page", COLUMNS, target_partitions=target_partitions)
    t0 = time.time()
    cnt = df.count()
    secs = round(time.time() - t0, 1)
    return cnt, secs


# COMMAND ----------
count_static, secs_static = run(None)  # old: Spark's static 128 MB, config untouched

# COMMAND ----------
count_auto, secs_auto = run(200)  # new: our auto-sizing applied to binaryFile's own config

# COMMAND ----------
summary = {
    "binaryfile_static_128mb": {"records": count_static, "seconds": secs_static,
                                  "files_per_s": round(65536 / secs_static)},
    "binaryfile_auto_sizing": {"records": count_auto, "seconds": secs_auto,
                                 "files_per_s": round(65536 / secs_auto)},
    "counts_match": count_static == count_auto,
    "speedup": round(secs_static / secs_auto, 2) if secs_auto else None,
}
dbutils.notebook.exit(json.dumps(summary, default=str))
