# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# Create 100 server-side copies of the 1.8 GB file (idempotent + parallel).
import os
from concurrent.futures import ThreadPoolExecutor

SRC_FUSE = "/Volumes/workspace/default/polars_xml_data/wiki_139972.xml"
SRC_DBFS = "dbfs:/Volumes/workspace/default/polars_xml_data/wiki_139972.xml"
DIR_FUSE = "/Volumes/workspace/default/polars_xml_data/manyfiles"
DIR_DBFS = "dbfs:/Volumes/workspace/default/polars_xml_data/manyfiles"
N_COPIES = 100

dbutils.fs.mkdirs(DIR_DBFS)
src_size = os.path.getsize(SRC_FUSE)

def make_copy(i):
    dst_fuse = f"{DIR_FUSE}/copy_{i:03d}.xml"
    if os.path.exists(dst_fuse) and os.path.getsize(dst_fuse) == src_size:
        return "skip"
    dbutils.fs.cp(SRC_DBFS, f"{DIR_DBFS}/copy_{i:03d}.xml")  # cloud-side copy
    return "copied"

with ThreadPoolExecutor(max_workers=16) as ex:
    res = list(ex.map(make_copy, range(N_COPIES)))
print("copied:", res.count("copied"), "skipped:", res.count("skip"),
      "files now:", len(os.listdir(DIR_FUSE)))

# COMMAND ----------
import json
import time

from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)

columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])
file_mb = src_size / (1024 * 1024)

curve = []
for N in [10, 25, 50, 100]:
    df = (spark.read.format("xmlsuccinct")
          .option("rowTag", "page")
          .option("columns", columns)
          .option("maxFiles", str(N))
          .option("maxPartitionBytes", str(128 * 1024 * 1024))
          .load(DIR_FUSE))
    t0 = time.time()
    cnt = df.count()
    secs = round(time.time() - t0, 1)
    point = {
        "files": N,
        "gb": round(N * file_mb / 1024, 1),
        "records": cnt,
        "seconds": secs,
        "agg_mb_s": round(N * file_mb / secs),
    }
    curve.append(point)
    print(point)

dbutils.notebook.exit(json.dumps({"per_file_records": 139972, "curve": curve}))
