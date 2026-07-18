# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# Warm-up, with retry: force the Spark Connect session to finish (re)attaching
# before we use it for real work. A job-submitted (non-interactive) notebook
# can reach the next cell before the post-restart session handshake
# completes, which otherwise surfaces as "spark should be initialized with
# the first notebook command" on the first real spark.* call. Retrying with a
# short backoff covers this being a one-shot race rather than a hard failure.
import time as _time

for _attempt in range(5):
    try:
        spark.range(1).count()
        break
    except Exception as _e:
        if _attempt == 4:
            raise
        print(f"warm-up attempt {_attempt} failed: {_e}; retrying...")
        _time.sleep(10)

# COMMAND ----------
# Verifies the PACKAGED read_many_small_files (now part of the wheel, not a
# one-off notebook) against the real serverless environment:
#   1. correctness + performance on the existing 65,536-file directory
#   2. the large-file guard actually refuses a big file instead of silently
#      mis-splitting it
import json
import time

from xml_succinct import read_many_small_files

SMALL_DIR = "/Volumes/workspace/default/polars_xml_data/smallfiles"
BIG_FILE = "/Volumes/workspace/default/polars_xml_data/wiki_139972.xml"

columns = [
    ("title", "text", ["title"], "", "utf8"),
    ("id", "text", ["id"], "", "int64"),
]

# COMMAND ----------
# 1. Packaged function on the 65k small files — should match the earlier
#    237.2s notebook-code result now that it's shipped in the wheel.
df = read_many_small_files(spark, SMALL_DIR, "page", columns)
t0 = time.time()
count = df.count()
secs = round(time.time() - t0, 1)
small_result = {"num_records": count, "seconds": secs, "records_per_s": round(count / secs)}

# COMMAND ----------
# 2. Guard check: pointing this reader at a large (1.8 GB) file must raise,
#    not silently load it whole into one task.
guard_fired = False
guard_message = None
try:
    read_many_small_files(spark, BIG_FILE, "page", columns, max_file_bytes=256 * 1024 * 1024)
except ValueError as e:
    guard_fired = True
    guard_message = str(e)[:200]

# COMMAND ----------
summary = {
    "small_files_result": small_result,
    "guard_fired_on_large_file": guard_fired,
    "guard_message": guard_message,
}
dbutils.notebook.exit(json.dumps(summary, default=str))
