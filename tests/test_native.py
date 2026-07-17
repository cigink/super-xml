"""Python-side tests for the native Arrow path. Run after `maturin develop`.

These exercise `parse_partition_arrow` end-to-end (bytes -> pyarrow.RecordBatch)
and re-assert the split-invariance property at the Python/Arrow boundary, so
the guarantee proven in Rust (`cargo test`) is confirmed to survive the FFI +
Arrow conversion, not just the pure-Rust extraction.
"""

import pyarrow as pa
import pytest

xml_succinct = pytest.importorskip("xml_succinct")  # skip until the wheel is built

DOC = (
    b"<dblp>\n"
    b'<article key="a1"><author>Alice</author><author>Bob</author>'
    b"<title>Alpha</title><year>2001</year></article>\n"
    b'<article key="a2"><author>Carol</author><title>Beta</title><year>2002</year></article>\n'
    b'<inproceedings key="p1"><title>Decoy</title></inproceedings>\n'
    b'<article key="a3"><title>Gamma</title></article>\n'
    b"</dblp>"
)

SCHEMA = [
    ("key", "attr", [], "key", "utf8"),
    ("title", "text", ["title"], "", "utf8"),
    ("year", "text", ["year"], "", "int64"),
    ("authors", "text", ["author"], "", "list_utf8"),
]


def _batch(start, end):
    from xml_succinct import parse_partition_arrow

    return parse_partition_arrow(DOC, "article", start, end, SCHEMA)


def test_whole_document_columns():
    rb = _batch(0, len(DOC))
    assert rb.num_rows == 3
    d = rb.to_pydict()
    assert d["key"] == ["a1", "a2", "a3"]
    assert d["title"] == ["Alpha", "Beta", "Gamma"]
    assert d["year"] == [2001, 2002, None]
    assert d["authors"] == [["Alice", "Bob"], ["Carol"], []]


@pytest.mark.parametrize("n", [1, 2, 3, 5, 8])
def test_split_invariance_across_the_ffi_and_arrow_boundary(n):
    whole = _batch(0, len(DOC)).to_pydict()
    merged = {k: [] for k in whole}
    length = len(DOC)
    for i in range(n):
        start = i * length // n
        end = length if i == n - 1 else (i + 1) * length // n
        for k, col in _batch(start, end).to_pydict().items():
            merged[k].extend(col)
    assert merged == whole
