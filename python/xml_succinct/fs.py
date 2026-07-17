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


def read_range(path: str, start: int, length: int, row_tag: str) -> Tuple[bytes, int]:
    """Read `[start, start+length)` plus exactly enough tail to complete the
    record straddling the upper edge, returning (data, base_offset == start).

    A record can be arbitrarily larger than `length`, so a *fixed* overlap can
    truncate it (and silently drop it). Instead we read forward until the first
    `</row_tag>` at or after offset `length` — the closing tag of the record
    that straddles the boundary — and stop there. This is correct regardless of
    record size and reads no more than one record past the boundary (the
    standard Hadoop `XmlInputFormat` finish rule). The native core owns records
    whose *open* is in `[0, length)`, so this guarantees each such record's
    bytes are fully present.
    """
    close = f"</{row_tag}>".encode()
    _CHUNK = 1 << 16
    with open(path, "rb") as f:
        f.seek(start)
        data = bytearray(f.read(length))
        while True:
            chunk = f.read(_CHUNK)
            if not chunk:
                break  # EOF: this is the final range, take everything read
            data += chunk
            idx = data.find(close, length)
            if idx != -1:
                del data[idx + len(close):]  # trim to just past the straddling close
                break
    return bytes(data), start
