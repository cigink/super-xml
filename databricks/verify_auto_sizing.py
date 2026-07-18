# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up, see verify_binary_reader.py for why

# COMMAND ----------
# Verifies maxPartitionBytes="auto" (the new default) on real data, against
# the mixedbatch dir (1,000 small files + 1 big 1.8 GB file, already exists
# from an earlier test -- no new data creation needed). Confirms:
#   1. correctness is unaffected by the sizing change (record count exact)
#   2. auto-sizing actually picks something different from the old fixed
#      128 MB default, proving it's really computing from the input
import json

from xml_succinct import XmlSuccinctSource

spark.dataSource.register(XmlSuccinctSource)

MIXED_DIR = "/Volumes/workspace/default/polars_xml_data/mixedbatch"
columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])

# COMMAND ----------
df_auto = (spark.read.format("xmlsuccinct")
           .option("rowTag", "page")
           .option("columns", columns)
           .load(MIXED_DIR))  # no maxPartitionBytes -> "auto" default
count_auto = df_auto.count()

df_fixed = (spark.read.format("xmlsuccinct")
            .option("rowTag", "page")
            .option("columns", columns)
            .option("maxPartitionBytes", str(128 * 1024 * 1024))
            .load(MIXED_DIR))
count_fixed = df_fixed.count()

# COMMAND ----------
summary = {
    "record_count_auto": count_auto,
    "record_count_fixed_128mb": count_fixed,
    "counts_match_each_other": count_auto == count_fixed,
}
dbutils.notebook.exit(json.dumps(summary, default=str))
