# Changelog

## 0.1.1

### Added

- `superxml.read(spark, path, row_tag, columns, *, many_small_files=False)` —
  a single entry point over both readers. Default splits large files via the
  `format("superxml")` DataSource; `many_small_files=True` dispatches to
  `read_many_small_files` for a directory of small files. `columns` is the same
  `(name, kind, path, attr, type)` tuple list both paths accept, so callers no
  longer hand-write the JSON `columns` option or learn two call shapes. Extra
  `**kwargs` forward to whichever reader the flag selects.

## 0.1.0

First public release.

### Features

- **Splittable, distributed XML parsing.** `spark.read.format("superxml")`
  plans byte ranges on the driver and parses them on executors via a Rust core
  (PyO3, GIL released). Ranges are realigned to whole-record boundaries and fed
  to the unmodified succinct-DOM parser, so distributed splitting is provably
  lossless — validated by an exhaustive "cut at every byte offset" parity test.
- **No JVM native code.** Pure Python DataSource plus a CPython `abi3`
  extension, so it runs on Databricks Serverless where JNI/JAR-native data
  sources are blocked.
- **Many-small-files fast path.** `read_many_small_files(...)` routes directory
  listing and reads through Spark's JVM-side `binaryFile` source and hands each
  document's bytes to Rust zero-copy over the Arrow C Data Interface (~3.2×
  faster than the DataSource on 65k small files). A size guard refuses files it
  cannot split; opt out with `skip_size_stats=True`.

### Measured (Databricks Serverless, 1.8 GB wiki dump)

- 139,972 / 139,972 records parsed, zero loss across distributed byte-range
  partitions.
- 1.72× faster than native Spark built-in XML on the same full-parse `count()`
  (46.0 s vs 79.1 s), with exactly matching record counts.

### Correctness / performance hardening in this release

- Record-boundary scans are truncation-safe: an executor reading a file that
  shrank since planning no longer panics on an out-of-range byte offset; the
  scan returns "no record here" instead.
- The record-boundary needle and its SIMD `Finder` are built once per batch and
  shared across every document, instead of rebuilt per document.
- The many-small-files size/OOM guard is decoupled from its performance
  bookkeeping: skipping the one-time length-stats pass is now an explicit
  `skip_size_stats=True` choice, so a caller cannot silently lose large-file
  protection as a side effect of unrelated tuning.

### Known limitations

- Single `rowTag` per read (multi-tag planned).
- UTF-8 input only; other encodings must be transcoded first.
