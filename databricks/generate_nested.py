# Databricks notebook source
# Generate ~100,000 small NESTED, structural (low-text) XML files (~6.3 KB
# each, ~630 MB total) by fanning copies of the seed across executors via
# mapInPandas (serverless forbids sparkContext/RDD). The opposite shape from
# the wiki dataset: deep element nesting, short field values, no text blobs.

# COMMAND ----------
import os

SRC_FUSE = "/Volumes/workspace/default/polars_xml_data/nested_sample.xml"
DIR_FUSE = "/Volumes/workspace/default/polars_xml_data/nestedfiles"
DIR_DBFS = "dbfs:/Volumes/workspace/default/polars_xml_data/nestedfiles"
N_FILES = 100_000

dbutils.fs.mkdirs(DIR_DBFS)
file_bytes = os.path.getsize(SRC_FUSE)

existing = len(os.listdir(DIR_FUSE))
if existing < N_FILES:
    src = SRC_FUSE
    d = DIR_FUSE

    def write_batch(iterator):
        import pandas as pd

        payload = open(src, "rb").read()
        written = 0
        for pdf in iterator:
            for i in pdf["id"]:
                p = f"{d}/order_{int(i):06d}.xml"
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
print(f"{n_now} files, {file_bytes} bytes each, ~{n_now*file_bytes/1024**3:.2f} GB total")
dbutils.notebook.exit(str(n_now))
