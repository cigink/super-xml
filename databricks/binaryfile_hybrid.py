# Databricks notebook source
# MAGIC %pip install /Volumes/workspace/default/polars_xml_data/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# Hybrid approach: let Spark's own JVM-side `binaryFile` source do the file
# LISTING and OPENING/reading (its I/O path bypasses our Python-side
# open()-per-file entirely), producing a DataFrame of (path, content bytes).
# Then hand each row's raw bytes to our Rust parser via mapInArrow (Arrow
# batches in/out, GIL released during the native parse) -- no per-file
# open() in Python at all.
import json
import time

import pyarrow as pa

DIR_FUSE = "/Volumes/workspace/default/polars_xml_data/smallfiles"
ROW_TAG = "page"
COLUMNS = [
    ("title", "text", ["title"], "", "utf8"),
    ("id", "text", ["id"], "", "int64"),
]
OUT_SCHEMA = "title string, id long"


def process_batch(iterator):
    from xml_succinct import parse_partition_arrow

    for batch in iterator:
        contents = batch.column("content")
        out_batches = []
        for i in range(len(contents)):
            data = contents[i].as_py()
            if not data:
                continue
            rb = parse_partition_arrow(data, ROW_TAG, 0, len(data), COLUMNS)
            out_batches.append(rb)
        if out_batches:
            for rb in out_batches:
                yield rb
        else:
            yield pa.RecordBatch.from_pylist([], schema=pa.schema(
                [("title", pa.string()), ("id", pa.int64())]))


raw = (spark.read.format("binaryFile").load(DIR_FUSE)
       .select("path", "content"))

t0 = time.time()
parsed = raw.mapInArrow(process_batch, OUT_SCHEMA)
count = parsed.count()
secs = round(time.time() - t0, 1)

n_files = raw.count()  # re-derive; binaryFile listing is already fast/cached
summary = {
    "num_files": n_files,
    "record_count": count,
    "seconds": secs,
    "files_per_s": round(n_files / secs, 1),
}
dbutils.notebook.exit(json.dumps(summary, default=str))
