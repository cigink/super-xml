# Databricks Serverless results

All runs on the same Databricks Serverless cluster (environment version 2,
Spark 3.5 / DBR 15.4), reading from a Unity Catalog Volume, wheel installed via
`%pip`. Input: `wiki_139972.xml` (1,753 MB MediaWiki dump, 139,972 `<page>`
records).

## Scale + correctness (xml-succinct alone)

Parsed **139,972 / 139,972** records — every page, zero loss or duplication
across ~14 distributed 128 MB byte-range partitions. Correct typed schema
(`title:string, id:bigint`), nested `revision/timestamp` path resolved,
distributed SQL aggregation on top. This validates lossless distributed
byte-range splitting at 1.8 GB on real serverless.

## Head-to-head vs. native Spark XML

Same file, same cluster, same explicit schema (`title string, id bigint`),
same `count()` (forces full parse + extract):

| reader | records | time | throughput |
|---|---|---|---|
| native Spark built-in `xml` | 139,972 | 79.1 s | 22 MB/s |
| **xml-succinct** | **139,972** | **46.0 s** | **38 MB/s** |

- **counts match exactly** — a fair speed comparison, not accuracy-for-speed.
- **xml-succinct is 1.72x faster.**

### Why the margin is notable

The shared-environment overhead (FUSE Volume I/O, limited serverless cores)
hits both readers equally, so it cancels and the ratio reflects parser +
datasource efficiency. And native Spark XML has a structural *advantage* here:

- native XML runs entirely in the JVM — no Python-worker hop, no Arrow
  boundary, no FFI copies;
- xml-succinct pays all of that (Python worker, ~57 MB Arrow output crossing
  to the JVM, and a double 128 MB-per-task buffer copy at the PyO3 boundary,
  seen in the query profile: MapStage peak ~1.97 GB).

It wins 1.72x *despite* carrying that overhead — i.e. the succinct parser is
fast enough to overcome the entire Python-worker penalty and still beat a
mature JVM-native reader.

## Known bottleneck (not the parser) and headroom

From the `count()` query profile: ~7.5x effective parallelism (serverless core
cap, not code) and ~6.5 MB/s per task vs the parser's ~116 MB/s native
single-thread. The gap is the Python-worker data path, dominated by:

1. redundant full-buffer copies at the FFI boundary (Python `bytes` → Rust
   `Vec`, then slice → synthetic-root-wrapped `Vec`);
2. FUSE Volume I/O vs local disk;
3. no count/column pushdown in the Python DataSource API (full extract +
   Arrow-serialize even for `count()`).

Fix #1 is pure code (zero-copy buffer + `Read::chain` synthetic root) and would
widen the lead over native XML, which has no equivalent tax to remove.
