# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# Build the file index ONCE, cheaply: dbutils.fs.ls is a bulk cloud LIST that
# returns sizes inline (~65 paginated calls for 65k files), versus the reader's
# default os.listdir + per-file getsize (~130k serial stat calls). Materialize
# both a UC managed table (governed, queryable) and a single parquet index the
# reader consumes with no Spark round-trip.
import time

DIR_DBFS = "dbfs:/Volumes/workspace/default/polars_xml_data/smallfiles"
DIR_FUSE = "/Volumes/workspace/default/polars_xml_data/smallfiles"
INDEX_TABLE = "workspace.default.xml_file_index"
INDEX_PARQUET_DIR = "/Volumes/workspace/default/polars_xml_data/xml_index_parquet"

t0 = time.time()
infos = dbutils.fs.ls(DIR_DBFS)
bulk_list_secs = round(time.time() - t0, 1)
rows = [(fi.name, fi.path.replace("dbfs:", ""), int(fi.size)) for fi in infos]
print(f"bulk-listed {len(rows)} files in {bulk_list_secs}s")

idf = spark.createDataFrame(rows, "name string, path string, size long")
idf.write.mode("overwrite").saveAsTable(INDEX_TABLE)                 # governed UC table
idf.coalesce(1).write.mode("overwrite").parquet(INDEX_PARQUET_DIR)   # reader index
print("wrote UC table", INDEX_TABLE, "and parquet index")

# COMMAND ----------
import json

from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)
columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])

# Parse ALL 65k files, reading the manifest (no directory listing).
df = (spark.read.format("xmlsuccinct")
      .option("rowTag", "page")
      .option("columns", columns)
      .option("manifest", INDEX_PARQUET_DIR)   # reader reads the parquet index
      .option("maxPartitionBytes", str(128 * 1024 * 1024))
      .load(DIR_FUSE))  # path ignored when manifest set

t0 = time.time()
cnt = df.count()
parse_secs = round(time.time() - t0, 1)

summary = {
    "num_files": len(rows),
    "bulk_list_seconds": bulk_list_secs,
    "record_count": cnt,
    "records_per_file": round(cnt / len(rows), 1),
    "parse_seconds_via_manifest": parse_secs,
    "files_per_s": round(len(rows) / parse_secs),
    "uc_index_table": INDEX_TABLE,
}
dbutils.notebook.exit(json.dumps(summary, default=str))
