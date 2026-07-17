"""Tests for read_many_small_files (the binaryFile + mapInArrow reader).

Separate from test_spark_datasource.py deliberately: this exercises a
different code path from XmlSuccinctSource (see binary_reader.py's module
docstring for why it must be), and these tests confirm that difference is
safe — correctness matches the normal reader, and the large-file guard
actually stops a misrouted large file rather than silently mis-splitting it.
"""

import os

import pytest

pyspark = pytest.importorskip("pyspark")
pytest.importorskip("xml_succinct")

from pyspark.sql import SparkSession  # noqa: E402
from xml_succinct import read_many_small_files  # noqa: E402

DOC = (
    b"<dblp>\n"
    b'<article key="a1"><author>Alice</author><title>Alpha</title><year>2001</year></article>\n'
    b'<article key="a2"><title>Beta</title><year>2002</year></article>\n'
    b'<inproceedings key="p1"><title>Decoy</title></inproceedings>\n'
    b'<article key="a3"><title>Gamma</title></article>\n'
    b"</dblp>"
)

COLUMNS = [
    ("title", "text", ["title"], "", "utf8"),
    ("year", "text", ["year"], "", "int64"),
]


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("xmlsuccinct-binary-reader-test")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


def _write(tmp_path, name, data):
    p = os.path.join(str(tmp_path), name)
    with open(p, "wb") as f:
        f.write(data)
    return p


def test_reads_many_small_files_correctly(spark, tmp_path):
    for i in range(5):
        _write(tmp_path, f"f{i}.xml", DOC)
    df = read_many_small_files(spark, str(tmp_path), "article", COLUMNS)
    rows = df.collect()
    # 5 files x 3 <article> records (the <inproceedings> decoy excluded)
    assert len(rows) == 15
    titles = sorted(r["title"] for r in rows)
    assert titles == sorted(["Alpha", "Beta", "Gamma"] * 5)
    # a2/a3 have no year in one case -> nulls handled like the normal reader
    years = [r["year"] for r in rows if r["title"] == "Beta"]
    assert years == [2002] * 5


def test_matches_normal_datasource_reader(spark, tmp_path):
    import json

    from xml_succinct import XmlSuccinctSource

    spark.dataSource.register(XmlSuccinctSource)
    for i in range(3):
        _write(tmp_path, f"g{i}.xml", DOC)

    columns_json = json.dumps(
        [{"name": n, "kind": k, "path": p, "attr": a, "type": t} for n, k, p, a, t in COLUMNS]
    )
    normal = (
        spark.read.format("xmlsuccinct")
        .option("rowTag", "article")
        .option("columns", columns_json)
        .load(str(tmp_path))
    )
    hybrid = read_many_small_files(spark, str(tmp_path), "article", COLUMNS)

    a = sorted((r["title"], r["year"]) for r in normal.collect())
    b = sorted((r["title"], r["year"]) for r in hybrid.collect())
    assert a == b


def test_refuses_large_file_instead_of_mis_splitting(spark, tmp_path):
    big = _write(tmp_path, "big.xml", DOC * 1000)  # still tiny in absolute bytes
    with pytest.raises(ValueError, match="max_file_bytes"):
        read_many_small_files(spark, str(tmp_path), "article", COLUMNS, max_file_bytes=100)
