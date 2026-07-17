"""End-to-end test of the XmlSuccinctSource in a real (local) Spark session.

Exercises the full path a Databricks serverless job would: register the Python
DataSource, plan partitions (driver), read+parse+extract to Arrow (executors),
assemble a DataFrame. Also splits one file into multiple byte-range partitions
and checks the DataFrame is identical — the distributed split-invariance
guarantee, now at the Spark level.
"""

import json
import os

import pytest

pyspark = pytest.importorskip("pyspark")
pytest.importorskip("xml_succinct")

from pyspark.sql import SparkSession  # noqa: E402
from xml_succinct import XmlSuccinctSource  # noqa: E402

DOC = (
    b"<dblp>\n"
    b'<article key="a1"><author>Alice</author><author>Bob</author>'
    b"<title>Alpha</title><year>2001</year></article>\n"
    b'<article key="a2"><author>Carol</author><title>Beta</title><year>2002</year></article>\n'
    b'<inproceedings key="p1"><title>Decoy</title></inproceedings>\n'
    b'<article key="a3"><title>Gamma</title></article>\n'
    b"</dblp>"
)

COLUMNS = json.dumps(
    [
        {"name": "key", "kind": "attr", "path": [], "attr": "key", "type": "utf8"},
        {"name": "title", "kind": "text", "path": ["title"], "type": "utf8"},
        {"name": "year", "kind": "text", "path": ["year"], "type": "int64"},
        {"name": "authors", "kind": "text", "path": ["author"], "type": "list_utf8"},
    ]
)


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("xmlsuccinct-test")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    s.dataSource.register(XmlSuccinctSource)
    yield s
    s.stop()


def _write(tmp_path, name, data):
    p = os.path.join(str(tmp_path), name)
    with open(p, "wb") as f:
        f.write(data)
    return p


def test_reads_xml_as_dataframe(spark, tmp_path):
    path = _write(tmp_path, "one.xml", DOC)
    df = (
        spark.read.format("xmlsuccinct")
        .option("rowTag", "article")
        .option("columns", COLUMNS)
        .load(path)
    )
    rows = {r["key"]: r for r in df.collect()}
    assert set(rows) == {"a1", "a2", "a3"}
    assert rows["a1"]["title"] == "Alpha"
    assert rows["a1"]["year"] == 2001
    assert rows["a1"]["authors"] == ["Alice", "Bob"]
    assert rows["a3"]["year"] is None
    assert rows["a3"]["authors"] == []


def test_multiple_files_union(spark, tmp_path):
    _write(tmp_path, "a.xml", DOC)
    _write(tmp_path, "b.xml", DOC)
    df = (
        spark.read.format("xmlsuccinct")
        .option("rowTag", "article")
        .option("columns", COLUMNS)
        .load(str(tmp_path))
    )
    # two files x 3 records each
    assert df.count() == 6


def test_manifest_parquet_skips_listing(spark, tmp_path):
    # Two files + a parquet index pointing at them; reading via the manifest
    # must produce the same DataFrame as directory listing would.
    import pyarrow as pa
    import pyarrow.parquet as pq

    p1 = _write(tmp_path, "a.xml", DOC)
    p2 = _write(tmp_path, "b.xml", DOC)
    idx = os.path.join(str(tmp_path), "index.parquet")
    pq.write_table(
        pa.table({"path": [p1, p2], "size": [len(DOC), len(DOC)]}), idx
    )
    df = (
        spark.read.format("xmlsuccinct")
        .option("rowTag", "article")
        .option("columns", COLUMNS)
        .option("manifest", idx)
        .load(str(tmp_path))  # path is ignored when manifest is set
    )
    assert df.count() == 6  # 2 files x 3 records


def test_byte_range_split_matches_single_partition(spark, tmp_path):
    # Force many small partitions by setting a tiny target size, so one file is
    # split into byte ranges — the DataFrame must still match the whole parse.
    path = _write(tmp_path, "big.xml", DOC)
    whole = (
        spark.read.format("xmlsuccinct")
        .option("rowTag", "article")
        .option("columns", COLUMNS)
        .load(path)
    )
    split = (
        spark.read.format("xmlsuccinct")
        .option("rowTag", "article")
        .option("columns", COLUMNS)
        .option("maxPartitionBytes", "64")  # << record size -> multiple ranges
        .load(path)
    )
    a = sorted((r["key"], r["title"], r["year"], tuple(r["authors"])) for r in whole.collect())
    b = sorted((r["key"], r["title"], r["year"], tuple(r["authors"])) for r in split.collect())
    assert a == b
    assert len(b) == 3
