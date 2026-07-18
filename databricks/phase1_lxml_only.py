# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl lxml

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# Candidate 2 of 2 (separate notebook, separate job submission -- see
# phase1_rust_optimized_only.py for why: independent runs avoid any
# possibility of session-level config leakage between candidates).
#
# The lxml equivalent: same binaryFile + mapInArrow scaffold, same columns,
# same dataset, but no xml_succinct at all -- a plain, typical lxml-based
# pipeline, exactly as someone would write it without our optimizations.
import json

import pyarrow as pa

from xml_succinct.benchmarking import run_n_times  # only the harness, not the reader

SMALL_DIR = "/Volumes/workspace/default/polars_xml_data/smallfiles"
ROW_TAG = "page"
OUT_SCHEMA = "title string, id long"
ARROW_SCHEMA = pa.schema([("title", pa.string()), ("id", pa.int64())])


def process_batch_lxml(iterator):
    from lxml import etree

    def extract_one(data: bytes) -> pa.RecordBatch:
        root = etree.fromstring(data)
        records = root.findall(f".//{ROW_TAG}")
        titles, ids = [], []
        for rec in records:
            title_el = rec.find("title")
            id_el = rec.find("id")
            titles.append(title_el.text if title_el is not None else None)
            id_text = id_el.text if id_el is not None else None
            ids.append(int(id_text) if id_text is not None else None)
        return pa.RecordBatch.from_pydict({"title": titles, "id": ids}, schema=ARROW_SCHEMA)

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
    raw = spark.read.format("binaryFile").load(SMALL_DIR).select("content")
    return raw.mapInArrow(process_batch_lxml, OUT_SCHEMA)


# COMMAND ----------
# 15 rounds to match the rust run, for a true plateau-to-plateau
# comparison (rust has a longer warm-up ramp; a 5-round median penalized
# it for warm-up rounds -- see phase1_rust_optimized_only.py).
results = run_n_times(fn, n=15, discard_first=True)

# COMMAND ----------
secs = [r.seconds for r in results]
counts = {r.record_count for r in results}
checksums = {r.checksum for r in results}

summary = {
    "label": "lxml_plain",
    "n_runs": len(results),
    "all_seconds": [round(s, 1) for s in secs],
    "median_seconds": round(sorted(secs)[len(secs) // 2], 1),
    "plateau_median_last5": round(sorted(secs[-5:])[len(secs[-5:]) // 2], 1),
    "min_seconds": round(min(secs), 1),
    "record_count": counts.pop() if len(counts) == 1 else f"INCONSISTENT: {counts}",
    "checksum": checksums.pop() if len(checksums) == 1 else f"INCONSISTENT: {checksums}",
}
dbutils.notebook.exit(json.dumps(summary, default=str))
