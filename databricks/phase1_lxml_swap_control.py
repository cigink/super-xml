# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl lxml

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# PHASE 1a: the lxml-swap attribution control.
#
# Both candidates use the IDENTICAL binaryFile + mapInArrow scaffold (same
# file listing, same I/O path, same Arrow boundary) -- the ONLY difference is
# which library parses each file's bytes into rows: our Rust succinct parser,
# or lxml.etree (a mature, widely-used, genuinely fast C-backed XML library).
# This isolates whether any speed advantage comes from THE PARSER, not from
# pipeline/architecture choices -- the question a skeptic asks first.
import json

import pyarrow as pa

from xml_succinct.benchmarking import interleaved_ab, summarize_comparison

SMALL_DIR = "/Volumes/workspace/default/polars_xml_data/smallfiles"
ROW_TAG = "page"
COLUMNS = [
    ("title", "text", ["title"], "", "utf8"),
    ("id", "text", ["id"], "", "int64"),
]
OUT_SCHEMA = "title string, id long"
ARROW_SCHEMA = pa.schema([("title", pa.string()), ("id", pa.int64())])


def process_batch_rust(iterator):
    from xml_succinct._native import parse_partition_arrow

    for batch in iterator:
        contents = batch.column("content")
        any_row = False
        for i in range(len(contents)):
            data = contents[i].as_py()
            if not data:
                continue
            any_row = True
            yield parse_partition_arrow(data, ROW_TAG, 0, len(data), COLUMNS)
        if not any_row:
            yield pa.RecordBatch.from_pylist([], schema=ARROW_SCHEMA)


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


def candidate(process_fn):
    def fn():
        raw = (spark.read.format("binaryFile")
               .load(SMALL_DIR)
               .select("content"))
        return raw.mapInArrow(process_fn, OUT_SCHEMA)
    return fn


candidates = {
    "rust_succinct": candidate(process_batch_rust),
    "lxml": candidate(process_batch_lxml),
}

# COMMAND ----------
summaries = interleaved_ab(candidates, rounds=6, discard_first_round=True)
report = summarize_comparison(summaries, baseline="lxml")

# COMMAND ----------
dbutils.notebook.exit(json.dumps(report, default=str))
