# xml-succinct

Distributed, **splittable** XML record parsing built on the succinct DOM
([`xml-dom-compress`](../xml-dom-compress)) — packaged as a **PySpark custom
DataSource with no JVM native code**, so it runs on Databricks Serverless
where JNI/JAR-native data sources are blocked.

## Why this exists

The succinct DOM parses a real 5.24 GB XML file (DBLP) in ~45 s at 0.75× the
file size in memory — beating lxml, roxmltree, and ElementTree on both memory
and speed, and the only one of them that parsed that file at all (see
`../xml-dom-compress/BENCHMARKS.md`). This repo makes that engine **usable from
Spark** for files too big for one machine.

## The design in one paragraph

Spark hands each task a *byte range* of a huge file. `parse_partition`
realigns the range to whole-record boundaries (standard Hadoop
`XmlInputFormat` ownership: a partition owns records whose opening tag begins
in its range), wraps the owned records in a synthetic root, and feeds that to
the **unmodified** hardened core parser. So every bit of the core's
correctness work (namespaces, entities, UTF-8 validation, fuzzing) carries
over, and splitting is provably lossless — see the exhaustive
"cut at every byte offset" parity test in `src/lib.rs`.

Distribution rides on Spark's **Python DataSource API** (Spark 4.0+ / DBR
15.4+ / serverless env v2): `partitions()` plans byte ranges on the driver,
`read()` calls the Rust core (via PyO3, GIL released) on executors. Pure
Python + a CPython native extension — no JVM `.so`, so serverless allows it.

## Status

| layer | state |
|---|---|
| Rust core `parse_partition` + split-merge parity tests | ✅ done, passing (`cargo test`) |
| PyO3 binding (`_native`) | scaffolded (feature `python`); needs `maturin` build to verify |
| Arrow-batch column extraction | ⏳ next (currently returns record signature strings) |
| `partitions()` size-aware router (small/medium/huge/unsplittable) | ✅ implemented (`datasource.py`) |
| Serverless end-to-end validation | ⏳ pending real cluster |

## Build & test

```bash
cargo test                        # pure-Rust core + parity suite, no Python needed
maturin develop --features python # build the wheel into the current venv (needs maturin)
```

## Known v1 limitations

- **Single `rowTag`.** Heterogeneous record types (DBLP's
  `article`/`inproceedings`/…) need a set of tags; v1 supports one (perfect for
  wiki `<page>`). Multi-tag is a planned extension.
- **UTF-8 input.** ISO-8859-1 documents (like raw DBLP) need transcoding to
  UTF-8 first; the core rejects non-UTF-8 by policy.
- **Extraction returns signature strings**, not yet projected Arrow columns —
  the next build step.
