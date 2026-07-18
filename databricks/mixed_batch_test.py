# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# Warm-up (see verify_binary_reader.py for why this matters on job-submitted
# serverless notebooks).
spark.range(1).count()

# COMMAND ----------
# Build a MIXED batch cheaply: a sample of small files (not all 65k -- no
# need to re-pay that cost to prove the router logic) + the one big file,
# in the SAME directory. This tests partitions()'s size-aware routing doing
# both bin-packing (small files) and byte-range splitting (the big file) in
# one read() call.
import os

SMALL_SRC = "/Volumes/workspace/default/polars_xml_data/smallfiles"
BIG_SRC_DBFS = "dbfs:/Volumes/workspace/default/polars_xml_data/wiki_139972.xml"
MIXED_DIR_FUSE = "/Volumes/workspace/default/polars_xml_data/mixedbatch"
MIXED_DIR_DBFS = "dbfs:/Volumes/workspace/default/polars_xml_data/mixedbatch"
N_SMALL_SAMPLE = 1000

dbutils.fs.mkdirs(MIXED_DIR_DBFS)

existing = set(os.listdir(MIXED_DIR_FUSE))
small_names = sorted(os.listdir(SMALL_SRC))[:N_SMALL_SAMPLE]

def copy_small(name):
    if name not in existing:
        dbutils.fs.cp(f"dbfs:/Volumes/workspace/default/polars_xml_data/smallfiles/{name}",
                       f"{MIXED_DIR_DBFS}/{name}")

if len(existing) < N_SMALL_SAMPLE:
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=16) as ex:
        list(ex.map(copy_small, small_names))

if "wiki_139972.xml" not in existing:
    dbutils.fs.cp(BIG_SRC_DBFS, f"{MIXED_DIR_DBFS}/wiki_139972.xml")

files = os.listdir(MIXED_DIR_FUSE)
sizes = [(f, os.path.getsize(os.path.join(MIXED_DIR_FUSE, f))) for f in files]
big_files = [f for f, s in sizes if s > 200 * 1024 * 1024]
small_files_n = len(sizes) - len(big_files)
print(f"mixed dir: {len(sizes)} files total, {small_files_n} small, {len(big_files)} big ({big_files})")

# COMMAND ----------
import json
import time

from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)

# Same rowTag/columns work for both -- wiki_139972.xml and the small files
# (derived from wiki_sample.xml) share the same <page> schema.
columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])

df = (spark.read.format("xmlsuccinct")
      .option("rowTag", "page")
      .option("columns", columns)
      .option("maxPartitionBytes", str(128 * 1024 * 1024))
      .load(MIXED_DIR_FUSE))

t0 = time.time()
count = df.count()
secs = round(time.time() - t0, 1)

expected_small_records = small_files_n * 5      # wiki_sample.xml has 5 <page>
expected_big_records = 139972 if big_files else 0

summary = {
    "num_small_files": small_files_n,
    "num_big_files": len(big_files),
    "record_count": count,
    "expected_record_count": expected_small_records + expected_big_records,
    "counts_match": count == (expected_small_records + expected_big_records),
    "seconds": secs,
}
dbutils.notebook.exit(json.dumps(summary, default=str))
