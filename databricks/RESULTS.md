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

## Scaling curve: many large files (the distributed win)

100 server-side copies of the 1.8 GB file, read at increasing counts on one
warm serverless cluster (`maxFiles` option), `count()` each:

| files | data | records | time | aggregate throughput |
|---|---|---|---|---|
| 10 | 17.1 GB | 1,399,720 | 124.1 s | 141 MB/s |
| 25 | 42.8 GB | 3,499,300 | 117.9 s | 372 MB/s |
| 50 | 85.6 GB | 6,998,600 | 131.2 s | 668 MB/s |
| 100 | 171.1 GB | 13,997,200 | 215.5 s | **813 MB/s** |

- **Correctness holds exactly at scale**: 100 × 139,972 = 13,997,200 records,
  zero loss across 171 GB / ~1,400 byte-range partitions.
- **Throughput scales ~21x** vs the single-file run (38 → 813 MB/s). The single
  1.8 GB file gave only ~7.5x concurrency (core-starved); many files provide
  abundant parallelism and serverless autoscales into it. (10 files took
  *longer* than 25 — at 10 files the cluster was underutilized.)
- **Diminishing returns past 50 files** (668 → 813 MB/s for 2x the data) show
  the run approaching the cluster's autoscale/core ceiling; a bigger cluster
  would push it further. This is a linear-scaling design hitting a fixed
  resource cap, not an algorithmic limit.
- At 813 MB/s the distributed run is ~7x the single-node native parser
  (~116 MB/s) — the distributed advantage you cannot get on one machine.

## Auto-sizing regression found and fixed: large-file OOM

Testing auto-sizing against the OPPOSITE extreme from small files — many
LARGE files (same 100 x 1.8 GB / 171 GB dataset as the scaling curve above)
— surfaced a real crash: the auto-sizing bin-packing target (clamps to a
512 MB ceiling for this dataset) was being used directly as the byte-range
CHUNK SIZE for splitting large files. That's unsafe: unlike bin-packing
(compared against open-cost-*padded* effective size, so real bytes per task
stay tiny even at a 512 MB target), a byte-range chunk size maps 1:1 to real
bytes a task must buffer + build a succinct DOM over + serialize — a 512 MB
chunk **OOM-crashed a Databricks Serverless Python worker**
(`UDF_PYSPARK_ERROR.OOM`), on a dataset the OLD fixed-128MB default had
processed cleanly (see the scaling curve above).

**Fix**: a separate, empirically-validated ceiling for byte-range chunk
sizing (`_SPLIT_CHUNK_CEILING_BYTES = 128 MB`, matching the value every
large-file test in this project had already proven safe), decoupled from
the bin-packing target. `compute_split_chunk_target(bin_pack_target) =
min(bin_pack_target, 128 MB)`. A regression test (100 x 1.8 GB, same shape
as the crash) now asserts chunk sizes never exceed the safe ceiling.

**Verified fixed, twice**: both post-fix runs completed with **exact**
correctness (13,997,200 records, zero loss) — no crash, 2/2:

| run | seconds | throughput |
|---|---|---|
| fix verification #1 | 287.7 s | 609 MB/s |
| fix verification #2 (repeat) | 293.0 s | 598 MB/s |

Both landed consistently ~25% below the recorded 813 MB/s scaling-curve
baseline — but the two runs agreeing within ~2% of each other rules out
random noise as the explanation. The likely cause, not independently
confirmed: the original 813 MB/s baseline was measured as the *last step*
of an ascending 10→25→50→100-file sequence on an already-autoscaled, warm
cluster, while these are cold-start job submissions with no warm-up runs —
a different, uncontrolled variable from the code change itself. This is
plausible (the byte-range chunking math is identical to the old default
after the fix — same 128 MB chunk size either way) but **not verified** by
running the old config fresh/cold for a true apples-to-apples comparison;
that would cost a fourth 171 GB run and was deliberately not spent.
**Bottom line: the crash is fixed and confirmed (highest-priority outcome);
the exact throughput-vs-baseline comparison is inconclusive, most likely
explained by cluster warm-up state rather than the sizing change itself.**

## Combining binaryFile hybrid + auto-sizing: the levers stack (best result)

`read_many_small_files` now also applies the auto-sizing formula to
`binaryFile`'s own Spark file-source config
(`spark.sql.files.maxPartitionBytes`), so its native partitioning benefits
from the same input-based sizing as `XmlSuccinctSource`. One real platform
constraint found along the way: `spark.sql.files.openCostInBytes` is on
Databricks Serverless's (Spark Connect) config disallow-list — setting it
raises `CONFIG_NOT_AVAILABLE` — so only `maxPartitionBytes` is set, wrapped
defensively (best-effort optimization, not a correctness requirement). No
loss: Spark's own default `openCostInBytes` (4 MB) already equals this
project's own constant.

Measured on the same 65,536-file dataset, `target_partitions=200` (default)
vs. `target_partitions=None` (old behavior, Spark's static 128 MB untouched):

| config | seconds | files/s |
|---|---|---|
| binaryFile hybrid, static 128 MB | 155.8 | 421 |
| **binaryFile hybrid + auto-sizing** | **96.1** | **682** |

`counts_match: true` — **1.62x**, stacked on top of the binaryFile hybrid's
own already-large improvement. The two levers solve genuinely different
parts of the bottleneck (I/O path vs. partition granularity), so they
compound rather than overlap. Full progression across every approach tried
this session, same dataset:

| approach | seconds | files/s |
|---|---|---|
| no manifest | didn't finish (>34 min) | — |
| manifest, fixed sizing | 758.9 | 86 |
| manifest + 32-way concurrency | 545.2 | 120 |
| manifest + auto-sizing (default reader) | 248.9 | 263 |
| binaryFile hybrid (static sizing) | 155.8-208.8 | 313-421 |
| **binaryFile hybrid + auto-sizing** | **96.1** | **682** |

~7.9x faster than the first working approach, entirely from combining two
independent, individually-measured, individually-justified optimizations.

## Auto partition sizing: a 2x default-behavior improvement, no code change needed

`maxPartitionBytes="auto"` (now the default) computes partition size from the
input itself instead of a fixed 128 MB, mirroring Spark's own
`openCostInBytes` heuristic — see the datasource.py module docs for why this
doesn't try to detect cluster size (Databricks Serverless has no
`sparkContext` to query). Measured on the same 65,536-small-file dataset,
same manifest (isolates the sizing effect from listing cost), on the
**default reader** (`format("xmlsuccinct")`, not the special `binaryFile`
hybrid):

| config | seconds | files/s |
|---|---|---|
| old fixed 128 MB (real-bytes-only bin-packing, ~80 partitions) | 499.7 | 131 |
| **new auto default** (open-cost-padded, ~533 partitions) | **248.9** | **263** |

`counts_match: true` (327,680 records both ways) — **2.01x faster, purely
from the new default, no manifest tuning or special reader needed.** In
context with every other small-files lever measured this session:

| approach | seconds | vs. old-fixed-sizing baseline |
|---|---|---|
| manifest, old fixed sizing | 758.9 | 1.0x |
| manifest + 32-way concurrency | 545.2 | 1.4x |
| manifest + **auto-sizing** | 248.9 | 3.0x |
| `read_many_small_files` (binaryFile hybrid) | 208.8 (best) | 3.6x |

Auto-sizing alone — a behavior change, not a new API to call — captures most
of the specialized hybrid reader's benefit on the ordinary code path.

## Small files: manifest index vs. the listing wall

65,536 small XML files (156 KB each, ~10 GB total), `count()` all records.

- **Without a manifest**: cancelled at ~34 min without completing. The reader's
  default listing does `os.listdir` + a per-file `getsize`/`isfile`
  (~130k serial cloud stat calls) before parsing starts.
- **With a manifest** (`manifest` option → a UC managed table / parquet index
  built once via bulk `dbutils.fs.ls`): **completed in ~13 min**, all 327,680
  records (65,536 × 5) parsed.

| phase | time |
|---|---|
| build index (bulk LIST, ~65 calls) | 29.8 s |
| parse all 65k files via manifest | 758.9 s (~12.6 min) |

**The manifest removed the listing bottleneck** (index build is 30 s, not
minutes) and made the job *complete* instead of timing out. But the split is
the real lesson: parsing still took 12.6 min = **13.5 MB/s**, versus 813 MB/s
for large files — a ~60x penalty that is entirely the cost of **opening 65,536
individual files** on cloud storage. A manifest fixes *listing*; it cannot fix
*reads*. The only thing that removes the per-file-open cost is fewer, larger
files: compact the small files (or parse once into a Delta table), which
returns you to the large-file throughput regime.

### Concurrent per-task reads: real but modest (a FUSE ceiling)

Re-ran the same 65k-file manifest job with 32-way concurrent reads per task
(`readConcurrency`, both file read and Rust parse release the GIL):

| variant | parse time | files/s |
|---|---|---|
| manifest, sequential reads | 758.9 s | 86 |
| manifest + 32-way concurrent reads | **545.2 s** | **120** |

1.4x — real, but far below what 32-way concurrency should give if opens were
independently parallelizable. The shortfall indicates the FUSE Volume mount
serializes much of the per-open path beneath client threads. Conclusion:
client-side concurrency through FUSE has a low ceiling; bigger wins require
either bypassing the Python-side opens (Spark's JVM `binaryFile` source +
mapInArrow into the Rust parser) or eliminating the small files (packing:
tar archive / files-as-rows Delta landing table / Auto Loader at ingest).
For scale: the same 10 GB as large files parses in ~13 s (813 MB/s) — the
remaining ~9 min is nearly pure per-file overhead.

### binaryFile + mapInArrow hybrid: the winning drop-in fix

Same 65,536 small files, no manifest, no packing — let Spark's JVM-side
`binaryFile` source do the listing + file reads (its own natively-parallel
I/O path, bypassing our Python-side `open()` entirely), then stream each
file's raw bytes through the Rust parser via `mapInArrow` (Arrow batches,
GIL released during the native parse):

| variant | parse time | files/s | vs. sequential |
|---|---|---|---|
| manifest, sequential reads | 758.9 s | 86 | 1.0x |
| manifest + 32-way concurrent reads | 545.2 s | 120 | 1.4x |
| **binaryFile + mapInArrow hybrid** | **237.2 s** | **276.3** | **3.2x** |

`record_count: 327,680` — exactly 65,536 x 5, correctness unaffected.

This confirms the earlier diagnosis: the FUSE Volume mount was serializing
per-open work *beneath* our Python threads, capping client-side concurrency
at ~1.4x regardless of thread count. Routing reads through the JVM's own I/O
path removes that ceiling. Net improvement start-to-finish on this workload:
"doesn't complete in 34 min" (no manifest) -> 758.9s -> 545.2s -> **237.2s**,
roughly 9x, with no manifest table, packing, or upstream changes required —
the best drop-in fix for small files found so far.

## vs. plain lxml on many-tiny-files (the honest, unflattering workload)

The hardest workload for us: 65,536 x 156 KB text-heavy files (`<page>`s that
are mostly huge `<text>` wiki-markup blobs), extracting only 2 small fields
(`title`, `id`) -- low selectivity, worst case for a full-fidelity parser.
Both pipelines use the identical `binaryFile` + `mapInArrow` scaffold; only
the parser differs. Correctness gated (identical checksum every run).

**Methodology mattered enormously here.** A 5-round median showed us losing
1.23x. But our parser has a much longer warm-up ramp than lxml (lxml
stabilizes by round 3-4; ours takes ~6-7), so a short-round median penalized
us for warm-up rounds. Running 15 rounds (14 kept) and comparing true
steady state, same cluster:

| metric | rust (zero-copy input) | lxml | gap |
|---|---|---|---|
| plateau (last-5 median) | 81.6s | **75.6s** | 1.08x |
| min (best round) | 77.6s | **74.0s** | 1.05x |
| overall median (14 rounds) | 86.2s | 76.6s | 1.13x |

**lxml wins this workload, but only ~5-8% at steady state -- not the 1.3x it
first appeared.** lxml is also tighter (74.0-77.5 band vs our 77.6-86.2).

**Both fixable causes are ELIMINATED -- the ~5-8% residual has no identified
fixable cause.** Two hypotheses were pursued to ground:

1. *Parsing?* No. Local pure-Rust profiling: our succinct parser ~179 us/doc
   vs lxml ~550 us/doc -- we are **3x faster at pure CPU parsing, including
   all text copying**. So parsing is ~12s of the ~80s wall time; the majority
   is I/O + Arrow + orchestration, roughly equal for both. (This is also why
   *selective text extraction would not help* -- we already win parsing 3x;
   it isn't the bottleneck.)
2. *Python-side copies?* Also no -- and this is a correction to an earlier
   draft of this section. The benchmarked `read_many_small_files` already
   uses `parse_arrow_binary_column`: it hands Spark's Arrow `content` column
   straight to Rust via the C Data Interface, and Rust reads each document as
   a `&[u8]` slice directly out of the shared Arrow buffer. **There is no
   `.as_py()`, no `b"".join`, no `Vec<u8>` marshaling in the path that
   produced the 81.6s plateau.** The zero-copy input fix is deployed and IS
   in that number. It measured ~4x faster than the naive per-file path
   locally, but did not close the cluster gap.

So the honest conclusion: with parsing 3x faster AND zero Python-side copies,
lxml is *still* ~5-8% ahead at steady state on this workload, with no single
remaining fixable mechanism identified. The most likely explanation is simply
that libxml2 is a 20-year-hardened C parser that is excellent on exactly this
shape (many tiny, text-heavy, low-selectivity docs), and a ~5-8% edge there
is residual, not a bug we can engineer away. We win clearly on every other
shape (large-file, mixed, 1.72x vs the Databricks built-in reader).

## Nested/structural workload: the gap is NOT shape-specific (hypothesis disproven)

To test whether lxml's ~5-8% many-small-files edge was specific to the
text-heavy wiki shape, built the opposite: **100,000 nested, structural,
low-text files** (~6.3 KB each, 630 MB total) -- deep element nesting
(order -> customer -> address -> city), all short field values, zero text
blobs. Extraction touches deep paths (`customer/address/city` 3 levels,
`payment/method` 2 levels). Hypothesis: with no big `<text>` blobs and our
3x pure-parse advantage, our parser should win this shape. Same cluster,
correctness-gated (identical checksum), rust 15-round plateau vs lxml
(stabilizes by round 2, so its 5-round median ~= plateau):

| workload | rust plateau | lxml | gap |
|---|---|---|---|
| nested/structural | 95.7s (min 94.0) | 88.6s (min 88.0) | 1.08x |
| text-heavy wiki | 81.6s (min 77.6) | 75.6s (min 74.0) | 1.08x |

**Hypothesis disproven: lxml wins the nested workload by the SAME ~8%.** The
gap is not shape-specific -- it's a general property of the many-small-files
regime, holding across both text-heavy and purely structural shapes. This
confirms the reanalysis: the 3x pure-parse advantage doesn't translate
because parsing is a minority of wall time here; per-file I/O + mapInArrow
orchestration + Arrow serialization dominate, and our per-file/per-record
overhead is slightly higher than lxml's.

**Bonus finding -- our cost is driven by file/record COUNT, not bytes:** the
nested set is ~16x LESS data than wiki (630 MB vs 10 GB) but runs SLOWER
(95.7s vs 81.6s), because it has more files (100k vs 65k) and more records
(500k vs 328k). For this pipeline, file count and record count matter more
than total data volume.

Net, general characterization (not workload-cherry-picked):
- **many small files, any shape**: lxml ~5-8% faster, consistent/reproducible
- **large files / mixed**: we win clearly (813 MB/s, 1.72x vs Databricks built-in)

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
