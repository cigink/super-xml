"""One entry point for both readers, chosen by a flag.

super-xml has two underlying read paths that *cannot* be merged into a single
`spark.read.format("superxml")` call — the split path realigns byte ranges
inside an executor's `DataSourceReader.read()`, which has no `SparkSession`, so
it cannot itself invoke `binaryFile` the way the many-small-files path needs to
(that call has to happen on the driver; see binary_reader.py's module
docstring). What we *can* do is hide that split behind one function and let a
flag pick the path, so callers learn a single signature:

    import superxml

    COLUMNS = [
        ("title", "text", ["title"], "", "utf8"),
        ("key",   "attr", [],        "id", "utf8"),
    ]

    # Default: the splittable DataSource — for files big enough to split.
    df = superxml.read(spark, "/vol/big.xml", "page", COLUMNS)

    # Flip one flag for a directory of many small files.
    df = superxml.read(spark, "/vol/manyfiles/", "order", COLUMNS,
                       many_small_files=True)

`columns` is the shared `(name, kind, path, attr, type)` tuple list both paths
already accept — no need to hand-write the JSON `columns` option.
"""

import json
from typing import List, Optional

from .binary_reader import ColumnSpec, read_many_small_files


def _columns_to_json(columns: List[ColumnSpec]) -> str:
    """Serialize the shared column-spec tuples into the JSON `columns` option
    the `format("superxml")` DataSource reads."""
    return json.dumps(
        [
            {"name": name, "kind": kind, "path": list(path), "attr": attr, "type": ty}
            for name, kind, path, attr, ty in columns
        ]
    )


def read(
    spark,
    path: str,
    row_tag: str,
    columns: List[ColumnSpec],
    *,
    many_small_files: bool = False,
    **kwargs,
):
    """Read XML records under `path` into a DataFrame, choosing the reader by
    flag.

    `columns`: list of `(name, kind, path, attr, type)` tuples — `kind` is
    "text" or "attr", `type` one of utf8/int64/float64/bool/list_utf8.

    `many_small_files` (default False):
      - **False** — the splittable `format("superxml")` DataSource. Use for
        files big enough to split by byte range across executors. Extra
        `**kwargs` are passed through as DataSource `.option(key, value)` pairs
        (e.g. `maxPartitionBytes="auto"`, `readConcurrency=32`).
      - **True** — `read_many_small_files`, for a directory of many small
        files (routes listing/reads through Spark's `binaryFile`). Extra
        `**kwargs` are forwarded to that function (e.g. `skip_size_stats=True`,
        `max_file_bytes=None`).

    The two paths take different tuning knobs, so `**kwargs` are interpreted in
    the context of the chosen reader.
    """
    if many_small_files:
        return read_many_small_files(spark, path, row_tag, columns, **kwargs)

    reader = (
        spark.read.format("superxml")
        .option("rowTag", row_tag)
        .option("columns", _columns_to_json(columns))
    )
    for key, value in kwargs.items():
        reader = reader.option(key, str(value))
    return reader.load(path)
