# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl lxml

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# lxml equivalent for the NESTED workload -- same binaryFile + mapInArrow
# scaffold, same nested extraction semantics (ElementPath a/b/c matches our
# child-path descent, verified locally to produce identical output).
import json

import pyarrow as pa

from xml_succinct.benchmarking import run_n_times  # harness only, not the reader

NESTED_DIR = "/Volumes/workspace/default/polars_xml_data/nestedfiles"
ROW_TAG = "order"
OUT_SCHEMA = "id string, total string, city string, method string"
ARROW_SCHEMA = pa.schema([
    ("id", pa.string()), ("total", pa.string()),
    ("city", pa.string()), ("method", pa.string()),
])


def process_batch_lxml(iterator):
    from lxml import etree

    def extract_one(data: bytes) -> pa.RecordBatch:
        root = etree.fromstring(data)
        recs = root.findall(f".//{ROW_TAG}")
        ids, totals, cities, methods = [], [], [], []
        for r in recs:
            ids.append(r.get("id"))
            totals.append(r.findtext("total"))
            cities.append(r.findtext("customer/address/city"))
            methods.append(r.findtext("payment/method"))
        return pa.RecordBatch.from_pydict(
            {"id": ids, "total": totals, "city": cities, "method": methods},
            schema=ARROW_SCHEMA,
        )

    for batch in iterator:
        contents = batch.column("content")
        any_row = False
        for i in range(len(contents)):
            data = contents[i].as_py()
            if not data:
                continue
            any_row = True
            yield extract_one(data)
        if not any_row:
            yield pa.RecordBatch.from_pylist([], schema=ARROW_SCHEMA)


def fn():
    raw = spark.read.format("binaryFile").load(NESTED_DIR).select("content")
    return raw.mapInArrow(process_batch_lxml, OUT_SCHEMA)


# COMMAND ----------
results = run_n_times(fn, n=6, discard_first=True)  # 5 kept: fast first look

# COMMAND ----------
secs = [r.seconds for r in results]
counts = {r.record_count for r in results}
checksums = {r.checksum for r in results}

def med(xs):
    xs = sorted(xs)
    return round(xs[len(xs) // 2], 1)

summary = {
    "label": "nested_lxml",
    "n_runs": len(results),
    "all_seconds": [round(s, 1) for s in secs],
    "median_seconds": med(secs),
    "plateau_median_last5": med(secs[-5:]),
    "min_seconds": round(min(secs), 1),
    "record_count": counts.pop() if len(counts) == 1 else f"INCONSISTENT: {counts}",
    "checksum": checksums.pop() if len(checksums) == 1 else f"INCONSISTENT: {checksums}",
}
dbutils.notebook.exit(json.dumps(summary, default=str))
