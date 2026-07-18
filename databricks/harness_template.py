# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# STANDARDIZED BENCHMARK RUNNER TEMPLATE (Phase 0 of the "fastest Spark XML
# implementation" campaign). Every subsequent comparison (lxml-swap, spark-xml,
# the full workload matrix) should follow this shape: define candidates as
# zero-arg functions returning a DataFrame, hand them to interleaved_ab, gate
# on correctness, report speedups. No bespoke timing code per experiment.
#
# THIS RUN is a Phase 0 VALIDATION, not a Phase 1 result: it compares
# XmlSuccinctSource against itself (two configs of the same reader) purely to
# prove the harness plumbing -- interleaving, median/spread, the correctness
# gate -- works correctly on real infrastructure before spending real cluster
# time on actual competitor comparisons.
import json

from xml_succinct import XmlSuccinctSource
from xml_succinct.benchmarking import interleaved_ab, summarize_comparison

spark.dataSource.register(XmlSuccinctSource)

DIR = "/Volumes/workspace/default/polars_xml_data/mixedbatch"  # existing data, no new copies
columns = json.dumps([
    {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
    {"name": "id", "kind": "text", "path": ["id"], "type": "int64"},
])


def reader(max_partition_bytes=None):
    def fn():
        r = spark.read.format("xmlsuccinct").option("rowTag", "page").option("columns", columns)
        if max_partition_bytes is not None:
            r = r.option("maxPartitionBytes", str(max_partition_bytes))
        return r.load(DIR)
    return fn


candidates = {
    "auto_sizing": reader(),                       # default: maxPartitionBytes="auto"
    "fixed_64mb": reader(64 * 1024 * 1024),         # a different, but still-correct, config
}

# COMMAND ----------
summaries = interleaved_ab(candidates, rounds=4, discard_first_round=True)
report = summarize_comparison(summaries, baseline="fixed_64mb")

# COMMAND ----------
dbutils.notebook.exit(json.dumps(report, default=str))
