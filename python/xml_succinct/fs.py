"""Filesystem helpers — thin, swappable wrappers so the DataSource logic stays
storage-agnostic (local, S3, DBFS, ...). Real deployments back these with
fsspec or dbutils; the signatures are what `datasource.py` depends on.
"""

import glob
import os
from typing import List, Tuple


def list_files_with_sizes(path: str) -> List[Tuple[str, int]]:
    """(path, size_bytes) for every file matching `path` (a file, dir, or glob).
    Driver-side; metadata only, never reads contents."""
    if os.path.isdir(path):
        candidates = [os.path.join(path, f) for f in os.listdir(path)]
    else:
        candidates = glob.glob(path)
    return [(p, os.path.getsize(p)) for p in sorted(candidates) if os.path.isfile(p)]


def read_bytes(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def read_range(path: str, start: int, length: int, tail_overlap: int) -> Tuple[bytes, int]:
    """Read `[start, start+length+tail_overlap)`, returning (data, base_offset).

    The tail overlap lets a record straddling the upper edge be completed; the
    native core trims to exact record boundaries, so reading extra is safe. The
    returned `base_offset` (== start) lets the caller translate absolute offsets
    into indices within `data`.
    """
    with open(path, "rb") as f:
        f.seek(start)
        data = f.read(length + tail_overlap)
    return data, start
