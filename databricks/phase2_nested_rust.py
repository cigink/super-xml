# Databricks notebook source
# MAGIC %pip install --force-reinstall --no-deps /Volumes/workspace/default/polars_xml_data/wheels/super_xml-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
spark.range(1).count()  # warm-up

# COMMAND ----------
# NESTED, structural (low-text) workload: ~100,000 x 6.3 KB files, deep
# element nesting, short fields. This probes whether lxml's win on the
# text-heavy wiki set was shape-specific -- on structural XML with no big
# text blobs, our 3x-faster parser has a chance to surface. Extraction
# touches deep paths (customer/address/city, payment/method), exercising
# real nested navigation, not just top-level fields.
import json

from superxml import read_many_small_files
from superxml.benchmarking import run_n_times

NESTED_DIR = "/Volumes/workspace/default/polars_xml_data/nestedfiles"
ROW_TAG = "order"
COLUMNS = [
    ("id", "attr", [], "id", "utf8"),
    ("total", "text", ["total"], "", "utf8"),
    ("city", "text", ["customer", "address", "city"], "", "utf8"),   # 3 levels deep
    ("method", "text", ["payment", "method"], "", "utf8"),           # 2 levels deep
]


def fn():
    # skip_size_stats=True: skip the length-stats collect (guard + auto-sizing)
    # entirely for this benchmark run -- lxml's fn() has no equivalent pass, so
    # leaving it in was extra Spark-action cost paid only on the rust side,
    # every timed iteration. Explicit flag, not max_file_bytes=None, so the
    # opt-out (and its loss of the large-file guard) is deliberate.
    return read_many_small_files(
        spark, NESTED_DIR, ROW_TAG, COLUMNS,
        skip_size_stats=True,
    )


# COMMAND ----------
results = run_n_times(fn, n=6, discard_first=True)  # 5 kept

# COMMAND ----------
secs = [r.seconds for r in results]
counts = {r.record_count for r in results}
checksums = {r.checksum for r in results}

def med(xs):
    xs = sorted(xs)
    return round(xs[len(xs) // 2], 1)

summary = {
    "label": "nested_rust",
    "n_runs": len(results),
    "all_seconds": [round(s, 1) for s in secs],
    "median_seconds": med(secs),
    "plateau_median_last5": med(secs[-5:]),
    "min_seconds": round(min(secs), 1),
    "record_count": counts.pop() if len(counts) == 1 else f"INCONSISTENT: {counts}",
    "checksum": checksums.pop() if len(checksums) == 1 else f"INCONSISTENT: {checksums}",
}
dbutils.notebook.exit(json.dumps(summary, default=str))
