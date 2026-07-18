# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# Candidate 1 of 2 (separate notebook, separate job submission -- run
# independently of the lxml candidate, so there is no possibility of the
# session-level spark.conf side effect (see read_many_small_files's
# docstring) leaking between candidates; each job gets its own fresh
# Spark Connect session/compute allocation).
#
# This calls the REAL, shipped xml_succinct.read_many_small_files with
# defaults -- exactly as a user would call it. This IS "my optimized
# setup," not a hand-rolled stand-in for it.
import json

from xml_succinct import read_many_small_files
from xml_succinct.benchmarking import run_n_times

SMALL_DIR = "/Volumes/workspace/default/polars_xml_data/smallfiles"
ROW_TAG = "page"
COLUMNS = [
    ("title", "text", ["title"], "", "utf8"),
    ("id", "text", ["id"], "", "int64"),
]


def fn():
    return read_many_small_files(spark, SMALL_DIR, ROW_TAG, COLUMNS)


# COMMAND ----------
results = run_n_times(fn, n=6, discard_first=True)

# COMMAND ----------
secs = [r.seconds for r in results]
counts = {r.record_count for r in results}
checksums = {r.checksum for r in results}

summary = {
    "label": "rust_optimized",
    "n_runs": len(results),
    "all_seconds": [round(s, 1) for s in secs],
    "median_seconds": round(sorted(secs)[len(secs) // 2], 1),
    "record_count": counts.pop() if len(counts) == 1 else f"INCONSISTENT: {counts}",
    "checksum": checksums.pop() if len(checksums) == 1 else f"INCONSISTENT: {checksums}",
}
dbutils.notebook.exit(json.dumps(summary, default=str))
