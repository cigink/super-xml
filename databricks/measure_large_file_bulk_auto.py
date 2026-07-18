# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# Auto-sizing was only measured on the SMALL-files case so far. This tests
# the opposite extreme: many LARGE files (100 x 1.8 GB = ~171 GB, the same
# manyfiles/ dir from the earlier scaling-curve test, reused -- no new data).
#
# Only running the NEW auto-sizing config here; the OLD fixed-128MB baseline
# for this exact 100-file dataset is already recorded from the original
# scaling-curve run (215.5s, 813 MB/s aggregate) -- re-running it would
# just re-pay for a number we already have.
#
# Expected direction: for 100 x 1.8GB files, auto-sizing computes a target
# that clamps to the 512 MB ceiling (vs. the old fixed 128 MB) -- ~4x fewer,
# larger partitions per file (~4 vs ~14 range-chunks per file). The original
# scaling curve showed diminishing returns past 50 files, implying the
# cluster was core-limited, not partition-count-limited -- so fewer/larger
# partitions should be neutral-to-positive (less per-task overhead, still
# far more partitions than cores), not a regression. Testing that directly.
import json
import time

from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)

DIR = "/Volumes/workspace/default/polars_xml_data/manyfiles"
columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])

# COMMAND ----------
df = (spark.read.format("xmlsuccinct")
      .option("rowTag", "page")
      .option("columns", columns)
      .load(DIR))  # no maxPartitionBytes -> "auto" default

t0 = time.time()
count = df.count()
secs = round(time.time() - t0, 1)

# COMMAND ----------
FILE_MB = 1753  # from the original 1.8 GB wiki_139972.xml scale test
N_FILES = 100
total_gb = round(N_FILES * FILE_MB / 1024, 1)

summary = {
    "num_files": N_FILES,
    "total_gb": total_gb,
    "record_count": count,
    "expected_record_count": N_FILES * 139972,
    "counts_match": count == N_FILES * 139972,
    "seconds": secs,
    "aggregate_throughput_mb_s": round(N_FILES * FILE_MB / secs),
    # already-recorded baseline for this exact dataset, old fixed 128MB
    "old_fixed_128mb_baseline": {"seconds": 215.5, "aggregate_throughput_mb_s": 813},
}
if secs:
    summary["speedup_vs_old_fixed"] = round(215.5 / secs, 2)
dbutils.notebook.exit(json.dumps(summary, default=str))
