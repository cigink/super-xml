# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# Generate ~10 GB as many small XML files (156 KB each) using the cluster in
# parallel. Idempotent: skips if already present.
import os

SRC_FUSE = "/Volumes/workspace/default/polars_xml_data/wiki_sample.xml"
DIR_FUSE = "/Volumes/workspace/default/polars_xml_data/smallfiles"
DIR_DBFS = "dbfs:/Volumes/workspace/default/polars_xml_data/smallfiles"
N_FILES = 65536  # x 156 KB ~= 10 GB

dbutils.fs.mkdirs(DIR_DBFS)
file_bytes = os.path.getsize(SRC_FUSE)

existing = len(os.listdir(DIR_FUSE))
if existing < N_FILES:
    # Serverless forbids spark.sparkContext/RDD; use mapInPandas (DataFrame,
    # Arrow-based) to fan file creation across executors. Each task reads the
    # 156 KB source once from the Volume and writes its slice of copies.
    src = SRC_FUSE
    d = DIR_FUSE

    def write_batch(iterator):
        import pandas as pd

        payload = open(src, "rb").read()
        written = 0
        for pdf in iterator:
            for i in pdf["id"]:
                p = f"{d}/small_{int(i):06d}.xml"
                if not os.path.exists(p):
                    with open(p, "wb") as fh:
                        fh.write(payload)
                    written += 1
            yield pd.DataFrame({"written": [written]})

    total = (spark.range(N_FILES).repartition(256)
             .mapInPandas(write_batch, "written long")
             .agg({"written": "sum"}).collect()[0][0])
    print("wrote", total, "files")

n_now = len(os.listdir(DIR_FUSE))
print(f"{n_now} files, {file_bytes} bytes each, ~{n_now*file_bytes/1024**3:.1f} GB")

# COMMAND ----------
import json
import time

from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)

columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])

# 128 MB target -> ~800 small files bin-packed per partition (the small-files
# coalescing path, not byte-range splitting).
df = (spark.read.format("xmlsuccinct")
      .option("rowTag", "page")
      .option("columns", columns)
      .option("maxPartitionBytes", str(128 * 1024 * 1024))
      .load(DIR_FUSE))

t0 = time.time()
count = df.count()
secs = round(time.time() - t0, 1)

total_gb = n_now * file_bytes / 1024**3
summary = {
    "num_files": n_now,
    "file_kb": round(file_bytes / 1024),
    "total_gb": round(total_gb, 1),
    "record_count": count,
    "records_per_file": round(count / n_now, 1),
    "seconds": secs,
    "throughput_mb_s": round(total_gb * 1024 / secs),
    "files_per_s": round(n_now / secs),
}
dbutils.notebook.exit(json.dumps(summary, default=str))
