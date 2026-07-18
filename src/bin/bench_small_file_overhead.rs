//! Local diagnostic for the Phase 1a finding: on Databricks Serverless, lxml
//! beat our Rust succinct parser by ~18% on a 65,536-small-file workload
//! (median 77.1s vs 91.1s, correctness-gated, 5 kept runs each, tight
//! spread). This isolates PURE parse+extract CPU time on one real small
//! file, repeated many times, with no cluster I/O / Python-worker / Arrow-
//! FFI overhead in the loop -- to find out whether the gap is in the
//! succinct DOM construction itself (fixed per-document setup cost not
//! amortized on tiny files) or somewhere else in the pipeline.

use std::time::Instant;

use pyspark_succinct::{extract, Batch, ColumnSpec, ColumnType, Selector};
use xml_dom_compress::succinct;

fn main() {
    let path = std::env::args().nth(1).expect("usage: bench_small_file_overhead <file.xml>");
    let data = std::fs::read(&path).expect("read failed");
    let n: usize = std::env::args().nth(2).and_then(|s| s.parse().ok()).unwrap_or(2000);

    let specs = vec![
        ColumnSpec { name: "title".into(), selector: Selector::Text(vec!["title".into()]), ty: ColumnType::Utf8 },
        ColumnSpec { name: "id".into(), selector: Selector::Text(vec!["id".into()]), ty: ColumnType::Int64 },
    ];

    // Warm up (page cache, allocator, branch predictor) before timing.
    for _ in 0..50 {
        let dom = succinct::parse(&data[..]).unwrap();
        std::hint::black_box(extract(&dom, "page", &specs));
    }

    // 1. Pure parse: build the succinct DOM only, nothing else.
    let t0 = Instant::now();
    for _ in 0..n {
        let dom = succinct::parse(&data[..]).unwrap();
        std::hint::black_box(&dom);
    }
    let parse_only = t0.elapsed();

    // 2. Parse + extract: the full CPU-bound pipeline (excludes Arrow/PyO3/
    //    network -- isolates exactly the two Rust-side phases).
    let t0 = Instant::now();
    let mut last_rows = 0;
    for _ in 0..n {
        let dom = succinct::parse(&data[..]).unwrap();
        let batch = extract(&dom, "page", &specs);
        last_rows = batch.num_rows;
        std::hint::black_box(&batch);
    }
    let parse_and_extract = t0.elapsed();

    let file_size = data.len();
    println!("file: {path} ({file_size} bytes), {n} iterations, {last_rows} records/doc");
    println!(
        "parse only:        {:>8.1} us/doc  ({:.1} MB/s)",
        parse_only.as_micros() as f64 / n as f64,
        (file_size * n) as f64 / parse_only.as_secs_f64() / 1e6
    );
    println!(
        "parse + extract:   {:>8.1} us/doc  ({:.1} MB/s)",
        parse_and_extract.as_micros() as f64 / n as f64,
        (file_size * n) as f64 / parse_and_extract.as_secs_f64() / 1e6
    );
    println!(
        "extract-only cost: {:>8.1} us/doc  ({:.1}% of parse+extract)",
        (parse_and_extract.as_micros() as f64 - parse_only.as_micros() as f64) / n as f64,
        100.0 * (parse_and_extract.as_secs_f64() - parse_only.as_secs_f64()) / parse_and_extract.as_secs_f64()
    );

    // 3. Isolate Batch::concat's cost -- the ONE Rust-side thing that
    // differs between the old per-file path (838 separate parse_partition_arrow
    // calls, no concat) and the new batched path (parse_files_batch_arrow:
    // 838 parse+extract calls into a Vec<Batch>, then ONE concat). group_size
    // = 838 matches the real measured group size from the actual 65,536-file
    // dataset (128 MB / ~156 KB average file size, see the manifest-based
    // diagnostic in the repo's chat history / RESULTS.md).
    let group_size: usize = std::env::args().nth(3).and_then(|s| s.parse().ok()).unwrap_or(838);
    let names = vec!["title".to_string(), "id".to_string()];
    let types = vec![ColumnType::Utf8, ColumnType::Int64];

    // 3a. group_size individual parse+extract calls, batches discarded
    // immediately (no concat) -- what 838 SEPARATE native calls each cost,
    // summed. This is the "old" per-file path's total Rust-side work.
    let t0 = Instant::now();
    for _ in 0..group_size {
        let dom = succinct::parse(&data[..]).unwrap();
        let batch = extract(&dom, "page", &specs);
        std::hint::black_box(&batch);
    }
    let no_concat = t0.elapsed();

    // 3b. Same group_size parse+extract calls, but collected into a
    // Vec<Batch> and concatenated ONCE at the end -- exactly what
    // parse_files_batch_arrow does for one group.
    let t0 = Instant::now();
    let mut batches = Vec::with_capacity(group_size);
    for _ in 0..group_size {
        let dom = succinct::parse(&data[..]).unwrap();
        batches.push(extract(&dom, "page", &specs));
    }
    let combined = Batch::concat(&batches, &names, &types);
    std::hint::black_box(&combined);
    let with_concat = t0.elapsed();

    println!();
    println!("--- batching cost isolation (group_size={group_size}) ---");
    println!(
        "sum of {group_size} separate parse+extract:  {:>8.1} ms  ({:.2} ms/doc)",
        no_concat.as_secs_f64() * 1000.0,
        no_concat.as_secs_f64() * 1000.0 / group_size as f64
    );
    println!(
        "same, + ONE Batch::concat at the end:  {:>8.1} ms  ({:.2} ms/doc)",
        with_concat.as_secs_f64() * 1000.0,
        with_concat.as_secs_f64() * 1000.0 / group_size as f64
    );
    let concat_cost_ms = with_concat.as_secs_f64() * 1000.0 - no_concat.as_secs_f64() * 1000.0;
    println!(
        "concat's isolated cost:                {:>8.1} ms  ({:.1}% of the batched group's time)",
        concat_cost_ms,
        100.0 * concat_cost_ms / (with_concat.as_secs_f64() * 1000.0)
    );
    println!("combined.num_rows = {} (sanity check: should be {} x records/doc)", combined.num_rows, group_size);

    // 4. Same as 3b, but on group_size GENUINELY SEPARATE heap allocations
    // (each its own Vec<u8> clone of `data`), not one borrowed slice reused
    // group_size times. This tests whether the earlier "no_concat"/
    // "with_concat" numbers understated the real cost by keeping one 156 KB
    // buffer hot in cache across all iterations -- unlike the real PyO3
    // path, which genuinely marshals group_size SEPARATE buffers (~130 MB
    // total for 838 x 156 KB) from Python, and has to parse across that
    // much freshly-allocated, cold memory.
    let owned_docs: Vec<Vec<u8>> = (0..group_size).map(|_| data.clone()).collect();
    let t0 = Instant::now();
    let mut batches2 = Vec::with_capacity(group_size);
    for doc in &owned_docs {
        let dom = succinct::parse(&doc[..]).unwrap();
        batches2.push(extract(&dom, "page", &specs));
    }
    let combined2 = Batch::concat(&batches2, &names, &types);
    std::hint::black_box(&combined2);
    let distinct_buffers = t0.elapsed();

    println!();
    println!("--- same, but {group_size} GENUINELY SEPARATE allocations (not one reused buffer) ---");
    println!(
        "parse+extract+concat over distinct buffers: {:>8.1} ms  ({:.2} ms/doc)",
        distinct_buffers.as_secs_f64() * 1000.0,
        distinct_buffers.as_secs_f64() * 1000.0 / group_size as f64
    );
    println!(
        "vs. same-buffer-reused version: {:.1} ms -- {:.1}x {}",
        with_concat.as_secs_f64() * 1000.0,
        distinct_buffers.as_secs_f64() / with_concat.as_secs_f64(),
        if distinct_buffers > with_concat { "SLOWER (cold-memory cost confirmed)" } else { "not slower" }
    );
}
