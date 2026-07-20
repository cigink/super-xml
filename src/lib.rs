//! Byte-range splittable XML record parsing for distributed engines.
//!
//! The distributed story (Spark's `partitions()` + `read()`) hands each task
//! a *byte range* of a large XML file, not a whole document. This crate turns
//! such a range into a set of parsed records, reusing `xml_dom_compress`'s
//! hardened succinct parser verbatim — no fork of the parser, no second
//! codebase to keep correct.
//!
//! The trick that makes that possible: a byte range starts and ends
//! mid-document (no single root, truncated head/tail). Rather than teach the
//! core parser to tolerate fragments, we **realign the range to whole record
//! boundaries and wrap the result in a synthetic root**, producing a
//! well-formed document the existing `succinct::parse` accepts as-is. All of
//! Phase 1-4's work (namespaces, entities incl. the Latin-1 table, UTF-8
//! validation, error offsets, fuzzing) carries over for free.
//!
//! Record ownership across partitions follows the standard Hadoop
//! `XmlInputFormat` contract: a partition `[start, end)` owns exactly the
//! records whose **opening tag begins** within `[start, end)`. It reads from
//! the first record-open at/after `start`, and — for a record straddling the
//! upper edge — past `end` until that record's owner (the next partition)
//! would begin. This guarantees every record is parsed by exactly one
//! partition: no loss, no duplication. The split-merge parity test at the
//! bottom is the proof.

use xml_dom_compress::succinct::{self, ParseError, SuccinctDom};

pub mod extract;
pub use extract::{extract, Batch, ColumnData, ColumnSpec, ColumnType, Selector};

const SYNTH_OPEN: &[u8] = b"<__succinct_partition_root__>";
const SYNTH_CLOSE: &[u8] = b"</__succinct_partition_root__>";

/// Precomputed record-boundary matchers for one fixed `row_tag`.
///
/// The needle bytes (`<tag` / `</tag>`) and `memchr`'s SIMD Finder
/// preprocessing are built ONCE here and reused for every scan. This matters
/// because `parse_binary_values` calls `parse_partition` once per document in
/// a batch, all with the same tag — rebuilding the needle `Vec` and the
/// Finder on every call (as the free-function version did) is thousands of
/// redundant allocations and preprocessing passes per batch. The Finders are
/// `into_owned()` so the scanner owns its needle copies (no borrow tie).
struct RecordScanner {
    open: memchr::memmem::Finder<'static>, // matches "<tag"
    open_len: usize,
    close: memchr::memmem::FinderRev<'static>, // matches "</tag>"
    close_len: usize,
}

impl RecordScanner {
    fn new(row_tag: &str) -> Self {
        let mut open = Vec::with_capacity(row_tag.len() + 1);
        open.push(b'<');
        open.extend_from_slice(row_tag.as_bytes());
        let mut close = Vec::with_capacity(row_tag.len() + 3);
        close.extend_from_slice(b"</");
        close.extend_from_slice(row_tag.as_bytes());
        close.push(b'>');
        RecordScanner {
            open_len: open.len(),
            close_len: close.len(),
            open: memchr::memmem::Finder::new(&open).into_owned(),
            close: memchr::memmem::FinderRev::new(&close).into_owned(),
        }
    }

    /// Position of the first record-opening tag (`<rowTag` followed by
    /// whitespace, `>`, or `/`) at or after `from`. The trailing-char check
    /// prevents `rowTag="rec"` from matching `<record>`.
    ///
    /// `from` can legitimately land past the end of `doc`: a partition's
    /// planned byte range is computed from the file's size at plan time, but
    /// the executor may read a file that has since shrunk/truncated, leaving
    /// `end` (and thus a caller's `from`) beyond the bytes actually read.
    /// Slicing `&doc[from..]` would panic; there is simply no record here.
    fn find_record_start(&self, doc: &[u8], from: usize) -> Option<usize> {
        if from >= doc.len() {
            return None;
        }
        let hay = &doc[from..];
        let mut pos = 0;
        while let Some(i) = self.open.find(&hay[pos..]) {
            let idx = pos + i;
            let after = idx + self.open_len;
            if after < hay.len() {
                let ch = hay[after];
                if ch == b'>' || ch == b'/' || ch.is_ascii_whitespace() {
                    return Some(from + idx);
                }
            }
            pos = idx + 1;
        }
        None
    }

    /// Byte offset just past the last record-closing tag (`</rowTag>`) at or
    /// after `from` — used only for the final partition, which has no
    /// following record-open to bound against. A single SIMD reverse search
    /// finds the rightmost match directly. Same truncation guard as
    /// `find_record_start`.
    fn find_last_record_close_end(&self, doc: &[u8], from: usize) -> Option<usize> {
        if from >= doc.len() {
            return None;
        }
        let hay = &doc[from..];
        self.close.rfind(hay).map(|i| from + i + self.close_len)
    }

    /// The `[start_byte, end_byte)` slice of `doc` containing exactly the
    /// whole records this partition owns, or `None` if it owns no complete
    /// record.
    fn owned_slice(&self, doc: &[u8], start: usize, end: usize) -> Option<(usize, usize)> {
        let rs0 = self.find_record_start(doc, start)?;
        // Upper bound: the first record-open at/after `end` is the first
        // record this partition does NOT own — slice up to (not including)
        // it. If there is none, this is the final partition: slice to the
        // last record-close.
        let slice_end = match self.find_record_start(doc, end) {
            Some(next_owner) => next_owner,
            None => self.find_last_record_close_end(doc, rs0)?,
        };
        (slice_end > rs0).then_some((rs0, slice_end))
    }
}

/// Parse the records this partition owns out of the byte range `[start, end)`
/// of `doc`, returning them as children of a synthetic root node (id 0).
///
/// Convenience wrapper that builds a fresh `RecordScanner` per call — right
/// for one-shot callers (a single byte-range partition). The per-document
/// batch loop uses `parse_partition_with` instead, sharing one scanner across
/// every document so the needle/Finder is built once, not per call.
///
/// A partition owning no complete record yields an empty document (root with
/// no children) rather than an error — the common, expected case for a range
/// that falls entirely inside one giant record, or in inter-record padding.
pub fn parse_partition(
    doc: &[u8],
    row_tag: &str,
    start: usize,
    end: usize,
) -> Result<SuccinctDom, ParseError> {
    parse_partition_with(&RecordScanner::new(row_tag), doc, start, end)
}

/// Like `parse_partition`, but with a caller-provided `RecordScanner` — hoist
/// the scanner out of a per-document loop to avoid rebuilding the needle and
/// SIMD Finder for every document sharing the same `row_tag`.
fn parse_partition_with(
    scanner: &RecordScanner,
    doc: &[u8],
    start: usize,
    end: usize,
) -> Result<SuccinctDom, ParseError> {
    use std::io::{Cursor, Read};
    let slice = scanner.owned_slice(doc, start, end);
    let body: &[u8] = match slice {
        Some((s, e)) => &doc[s..e],
        None => &[],
    };
    // Stitch the synthetic root around `body` via chained readers rather than
    // memcpy-ing all three parts into one fresh `Vec`. This is NOT end-to-end
    // zero-copy: `succinct::parse` drives quick-xml's `read_event_into`, which
    // copies each event into its own buffer no matter the reader's shape. The
    // one concrete saving here is the upfront wrapper allocation+copy of
    // `body` (borrowed straight from the caller's Arrow buffer on the
    // many-small-files path) — the chain reads those bytes in place instead.
    let reader = Cursor::new(SYNTH_OPEN)
        .chain(Cursor::new(body))
        .chain(Cursor::new(SYNTH_CLOSE));
    succinct::parse(reader)
}

/// Canonical structural signature of a subtree — tag, sorted attributes,
/// own text, and recursively its children. Used by the parity test (and a
/// stand-in for real column extraction) to compare records for equality
/// independent of how the document was split.
pub fn subtree_signature(dom: &SuccinctDom, node: u32) -> String {
    let mut out = String::new();
    write_signature(dom, node, &mut out);
    out
}

fn write_signature(dom: &SuccinctDom, node: u32, out: &mut String) {
    out.push('<');
    out.push_str(dom.tag_name(node));
    let mut attrs: Vec<String> = dom.attrs(node).map(|(k, v)| format!("{k}={v}")).collect();
    attrs.sort();
    for a in &attrs {
        out.push(' ');
        out.push_str(a);
    }
    out.push('>');
    out.push_str(dom.text(node));
    let mut child = dom.first_child(node);
    while let Some(c) = child {
        write_signature(dom, c, out);
        child = dom.next_sibling(c);
    }
    out.push_str("</");
    out.push_str(dom.tag_name(node));
    out.push('>');
}

/// Signatures of the top-level records — the children of the root whose tag
/// is `row_tag`, in document order.
///
/// Filtering by tag matters: a partition's byte slice can contain top-level
/// siblings that are *not* records (a `<record>` next to `<rec>`, or in a
/// real feed, stray elements between records). Boundary *detection* already
/// ignores non-`row_tag` elements, so each such stray is attributed to
/// exactly one partition's slice and never duplicated — but extraction must
/// still select only the actual records, exactly as a whole-document reader
/// filtering its root's children by tag would.
pub fn records_of(dom: &SuccinctDom, row_tag: &str) -> Vec<String> {
    let mut recs = Vec::new();
    let mut child = dom.first_child(0);
    while let Some(c) = child {
        if dom.tag_name(c) == row_tag {
            recs.push(subtree_signature(dom, c));
        }
        child = dom.next_sibling(c);
    }
    recs
}

// NOTE: this module is only compiled for the `python` feature (the maturin
// wheel build) — `cargo test` never touches it, so the arrow/pyo3 code here
// is not verified by the local Rust test suite. It's exercised by the
// Python-side tests once `maturin develop` has built the extension.
#[cfg(feature = "python")]
mod python {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayData, ArrayRef, BinaryArray, BooleanBuilder, Float64Builder, GenericBinaryArray,
        Int64Builder, LargeBinaryArray, ListBuilder, OffsetSizeTrait, StringBuilder, make_array,
    };
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::pyarrow::{FromPyArrow, ToPyArrow};
    use arrow::record_batch::RecordBatch;
    use pyo3::prelude::*;
    use xml_dom_compress::succinct::SuccinctDom;

    use crate::extract::{
        attr_str, descend_multi, descend_single, parse_bool, parse_f64, parse_i64, ColumnSpec,
        ColumnType, Selector,
    };

    /// One Arrow builder per projected column. Records are appended straight
    /// from the DOM arena (`dom.text(n)` / `attr_str` return `&str` borrowed
    /// from the arena) into the builder, with NO intermediate `String`, no
    /// per-doc `ColumnData` vectors, and no `Batch::concat` between docs --
    /// the builders are shared across every doc in the Arrow batch and grow
    /// in place. This is the output-side mirror of the zero-copy input work:
    /// it removes the ~3 copies per value the old `extract -> Batch -> concat
    /// -> column_to_array` path made (measured motivation: RESULTS.md).
    enum ColBuilder {
        Utf8(StringBuilder),
        Int64(Int64Builder),
        Float64(Float64Builder),
        Bool(BooleanBuilder),
        ListUtf8(ListBuilder<StringBuilder>),
    }

    impl ColBuilder {
        fn new(ty: ColumnType) -> Self {
            match ty {
                ColumnType::Utf8 => ColBuilder::Utf8(StringBuilder::new()),
                ColumnType::Int64 => ColBuilder::Int64(Int64Builder::new()),
                ColumnType::Float64 => ColBuilder::Float64(Float64Builder::new()),
                ColumnType::Bool => ColBuilder::Bool(BooleanBuilder::new()),
                ColumnType::ListUtf8 => ColBuilder::ListUtf8(ListBuilder::new(StringBuilder::new())),
            }
        }

        /// The single-value `&str` this record yields for `spec` (text of the
        /// navigated element, or an attribute value) -- borrowed from the
        /// arena, no allocation. `None` = missing element/attribute.
        fn scalar<'a>(dom: &'a SuccinctDom, record: u32, spec: &ColumnSpec) -> Option<&'a str> {
            match &spec.selector {
                Selector::Text(path) => descend_single(dom, record, path).map(|n| dom.text(n)),
                Selector::Attr(path, name) => {
                    descend_single(dom, record, path).and_then(|n| attr_str(dom, n, name))
                }
            }
        }

        fn append(&mut self, dom: &SuccinctDom, record: u32, spec: &ColumnSpec) {
            match self {
                ColBuilder::Utf8(b) => match Self::scalar(dom, record, spec) {
                    Some(s) => b.append_value(s),
                    None => b.append_null(),
                },
                ColBuilder::Int64(b) => b.append_option(Self::scalar(dom, record, spec).and_then(parse_i64)),
                ColBuilder::Float64(b) => b.append_option(Self::scalar(dom, record, spec).and_then(parse_f64)),
                ColBuilder::Bool(b) => b.append_option(Self::scalar(dom, record, spec).and_then(parse_bool)),
                ColBuilder::ListUtf8(b) => {
                    if let Selector::Text(path) = &spec.selector {
                        for n in descend_multi(dom, record, path) {
                            b.values().append_value(dom.text(n));
                        }
                    }
                    b.append(true); // one (valid, possibly empty) list per record
                }
            }
        }

        fn finish(self) -> ArrayRef {
            match self {
                ColBuilder::Utf8(mut b) => Arc::new(b.finish()),
                ColBuilder::Int64(mut b) => Arc::new(b.finish()),
                ColBuilder::Float64(mut b) => Arc::new(b.finish()),
                ColBuilder::Bool(mut b) => Arc::new(b.finish()),
                ColBuilder::ListUtf8(mut b) => Arc::new(b.finish()),
            }
        }
    }

    /// Append every `row_tag` record in `dom` (children of the synthetic root)
    /// into the shared column builders.
    fn append_dom_records(
        builders: &mut [ColBuilder],
        dom: &SuccinctDom,
        row_tag: &str,
        specs: &[ColumnSpec],
    ) {
        let mut child = dom.first_child(0);
        while let Some(c) = child {
            if dom.tag_name(c) == row_tag {
                for (b, spec) in builders.iter_mut().zip(specs) {
                    b.append(dom, c, spec);
                }
            }
            child = dom.next_sibling(c);
        }
    }

    /// A column spec as passed from Python: (name, kind, path, attr, ty) where
    /// kind ∈ {"text","attr"}, ty ∈ {"utf8","int64","float64","bool","list_utf8"}.
    type PyColumn = (String, String, Vec<String>, String, String);

    fn to_spec((name, kind, path, attr, ty): PyColumn) -> PyResult<ColumnSpec> {
        let selector = match kind.as_str() {
            "text" => Selector::Text(path),
            "attr" => Selector::Attr(path, attr),
            other => return Err(pyo3::exceptions::PyValueError::new_err(format!("bad selector kind: {other}"))),
        };
        let ty = match ty.as_str() {
            "utf8" => ColumnType::Utf8,
            "int64" => ColumnType::Int64,
            "float64" => ColumnType::Float64,
            "bool" => ColumnType::Bool,
            "list_utf8" => ColumnType::ListUtf8,
            other => return Err(pyo3::exceptions::PyValueError::new_err(format!("bad column type: {other}"))),
        };
        Ok(ColumnSpec { name, selector, ty })
    }

    fn field_of(name: &str, ty: ColumnType) -> Field {
        let dt = match ty {
            ColumnType::Utf8 => DataType::Utf8,
            ColumnType::Int64 => DataType::Int64,
            ColumnType::Float64 => DataType::Float64,
            ColumnType::Bool => DataType::Boolean,
            ColumnType::ListUtf8 => DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        };
        Field::new(name, dt, true)
    }

    /// Parse one partition's byte range and return an Arrow `RecordBatch` of
    /// the projected columns — the hot path Spark's Python DataSource yields.
    #[pyfunction]
    fn parse_partition_arrow(
        py: Python<'_>,
        doc: Vec<u8>,
        row_tag: String,
        start: usize,
        end: usize,
        schema: Vec<PyColumn>,
    ) -> PyResult<PyObject> {
        let specs: Vec<ColumnSpec> = schema.into_iter().map(to_spec).collect::<PyResult<_>>()?;

        // Heavy native work with the GIL released (doc is owned, no py borrow).
        // Extract straight into Arrow builders -- no intermediate Batch.
        let arrays = py.allow_threads(|| -> Result<Vec<ArrayRef>, String> {
            let dom = crate::parse_partition(&doc, &row_tag, start, end).map_err(|e| e.to_string())?;
            let mut builders: Vec<ColBuilder> = specs.iter().map(|s| ColBuilder::new(s.ty)).collect();
            append_dom_records(&mut builders, &dom, &row_tag, &specs);
            Ok(builders.into_iter().map(ColBuilder::finish).collect())
        }).map_err(pyo3::exceptions::PyValueError::new_err)?;

        let fields: Vec<Field> = specs.iter().map(|s| field_of(&s.name, s.ty)).collect();
        let rb = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        rb.to_pyarrow(py)
    }

    /// Zero-copy version of the many-files native call. Takes the pyarrow
    /// `content` column (a Binary/LargeBinary array) DIRECTLY via the Arrow
    /// C Data Interface -- no `.as_py()` per file, no `b"".join`, no
    /// `Vec<u8>`/`Vec<Vec<u8>>` marshaling. Each document's bytes are read
    /// straight from the shared Arrow buffer as a `&[u8]` slice.
    ///
    /// This is the fix that finally targets the ONE thing that differed
    /// between this pipeline and the lxml comparison: our path did MORE
    /// full-buffer copies than lxml (as_py per file, then join, then a Rust
    /// extraction), while the parser itself is ~3x faster than lxml per doc.
    /// Reading input zero-copy makes our path do strictly FEWER copies than
    /// lxml's, not more.
    ///
    /// No caller-side size grouping is needed here (unlike the removed
    /// `Vec<Vec<u8>>` version): the input bytes already live in Spark's
    /// Arrow batch buffer, shared not copied, so passing the whole batch's
    /// column adds no input-copy memory. Per-document memory is one succinct
    /// DOM at a time (dropped in the loop); the large-file guard still lives
    /// in the Python caller (`max_file_bytes`).
    fn parse_binary_values<O: OffsetSizeTrait>(
        array: &GenericBinaryArray<O>,
        row_tag: &str,
        specs: &[ColumnSpec],
    ) -> Result<Vec<ArrayRef>, String> {
        // One set of builders for the whole Arrow batch; each doc's records
        // append straight in (no per-doc Batch, no concat).
        let mut builders: Vec<ColBuilder> = specs.iter().map(|s| ColBuilder::new(s.ty)).collect();
        // Build the record-boundary matchers once for the whole batch --
        // row_tag is invariant across every document here, so the needle and
        // SIMD Finder are shared, not rebuilt per document.
        let scanner = crate::RecordScanner::new(row_tag);
        for i in 0..array.len() {
            if array.is_null(i) {
                continue;
            }
            let doc = array.value(i); // &[u8], zero-copy into the Arrow buffer
            if doc.is_empty() {
                continue;
            }
            let dom = crate::parse_partition_with(&scanner, doc, 0, doc.len()).map_err(|e| e.to_string())?;
            append_dom_records(&mut builders, &dom, row_tag, specs);
        }
        Ok(builders.into_iter().map(ColBuilder::finish).collect())
    }

    #[pyfunction]
    fn parse_arrow_binary_column(
        py: Python<'_>,
        content: &Bound<'_, PyAny>,
        row_tag: String,
        schema: Vec<PyColumn>,
    ) -> PyResult<PyObject> {
        let specs: Vec<ColumnSpec> = schema.into_iter().map(to_spec).collect::<PyResult<_>>()?;

        // Import the pyarrow array via the C Data Interface. The resulting
        // ArrayData owns its buffers (self-contained after import), so the
        // parse loop below can run with the GIL released. `array` must be
        // dropped with the GIL held (its release callback re-enters Python),
        // which happens at function end, after allow_threads returns.
        let data = ArrayData::from_pyarrow_bound(content)?;
        let array = make_array(data);

        // Spark's BinaryType maps to Arrow Binary (i32 offsets) or
        // LargeBinary (i64) depending on size/config -- handle both.
        let arrays = if let Some(a) = array.as_any().downcast_ref::<BinaryArray>() {
            py.allow_threads(|| parse_binary_values(a, &row_tag, &specs))
        } else if let Some(a) = array.as_any().downcast_ref::<LargeBinaryArray>() {
            py.allow_threads(|| parse_binary_values(a, &row_tag, &specs))
        } else {
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
                "content column must be Binary/LargeBinary, got {:?}",
                array.data_type()
            )));
        }
        .map_err(pyo3::exceptions::PyValueError::new_err)?;

        let fields: Vec<Field> = specs.iter().map(|s| field_of(&s.name, s.ty)).collect();
        let rb = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        rb.to_pyarrow(py)
    }

    /// Debug helper: record signatures (no Arrow), kept for troubleshooting.
    #[pyfunction]
    fn parse_partition_records(
        py: Python<'_>,
        doc: Vec<u8>,
        row_tag: String,
        start: usize,
        end: usize,
    ) -> PyResult<Vec<String>> {
        py.allow_threads(|| {
            let dom = crate::parse_partition(&doc, &row_tag, start, end)
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
            Ok(crate::records_of(&dom, &row_tag))
        })
    }

    #[pymodule]
    fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
        m.add_function(wrap_pyfunction!(parse_partition_arrow, m)?)?;
        m.add_function(wrap_pyfunction!(parse_arrow_binary_column, m)?)?;
        m.add_function(wrap_pyfunction!(parse_partition_records, m)?)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOC: &[u8] = b"<db>\n\
        <rec id=\"1\"><title>Alpha</title><year>2001</year></rec>\n\
        <rec id=\"2\"><title>Beta</title></rec>\n\
        <record id=\"x\"><title>NotARec</title></record>\n\
        <rec id=\"3\"><title>Gamma &amp; Sons</title><year>2003</year></rec>\n\
        </db>";

    /// The `<rec>` records as the whole-document parse sees them — the ground
    /// truth the split parses must reproduce exactly. Filtering by "rec"
    /// excludes the `<record>` decoy, exactly as the split side does.
    fn whole_rec_records() -> Vec<String> {
        let dom = succinct::parse(DOC).unwrap();
        records_of(&dom, "rec")
    }

    /// Parse `DOC` as `n` contiguous, non-overlapping byte-range partitions
    /// tiling `[0, len)`, concatenating each partition's records in order.
    fn split_records(n: usize, row_tag: &str) -> Vec<String> {
        let len = DOC.len();
        let mut all = Vec::new();
        for i in 0..n {
            let start = i * len / n;
            let end = if i == n - 1 { len } else { (i + 1) * len / n };
            let dom = parse_partition(DOC, row_tag, start, end).unwrap();
            all.extend(records_of(&dom, row_tag));
        }
        all
    }

    #[test]
    fn out_of_range_from_returns_none_not_panic() {
        // A truncated read can leave `start`/`end` past the bytes actually
        // present. The scans must return None, not panic on the slice.
        let past = DOC.len() + 100;
        let scanner = RecordScanner::new("rec");
        assert_eq!(scanner.find_record_start(DOC, past), None);
        assert_eq!(scanner.find_record_start(DOC, DOC.len()), None);
        assert_eq!(scanner.find_last_record_close_end(DOC, past), None);
        // And the full partition path stays graceful with an over-range range.
        let dom = parse_partition(DOC, "rec", past, past + 50).unwrap();
        assert_eq!(records_of(&dom, "rec").len(), 0);
    }

    #[test]
    fn whole_parse_sees_the_expected_records() {
        let recs = whole_rec_records();
        // exactly the 3 <rec>; the <record> decoy is excluded by the
        // trailing-char boundary/tag check (proves "rec" != "record").
        assert_eq!(recs.len(), 3);
        assert!(recs[0].contains("Alpha"));
        // "Gamma &amp; Sons" -> "Gamma&Sons": entity decoded, surrounding
        // whitespace trimmed (documented trim_text-adjacent-to-entity behavior).
        assert!(recs[2].contains("Gamma&Sons"));
    }

    #[test]
    fn split_rec_matches_whole_across_partition_counts() {
        let whole = whole_rec_records();
        assert_eq!(whole.len(), 3);
        for n in [1usize, 2, 3, 5, 7, 13, 50, DOC.len()] {
            let split = split_records(n, "rec");
            assert_eq!(
                split, whole,
                "split into {n} partitions did not reproduce the whole-parse records"
            );
        }
    }

    #[test]
    fn boundary_cuts_landing_mid_tag_and_mid_entity_are_lossless() {
        // Exhaustively cut at *every* byte offset as a 2-partition split;
        // every cut point must still reproduce the exact record set — the
        // strongest form of the parity guarantee (mid-tag, mid-attr,
        // mid-entity, mid-text, everywhere).
        let expected = whole_rec_records();
        for cut in 0..=DOC.len() {
            let a = parse_partition(DOC, "rec", 0, cut).unwrap();
            let b = parse_partition(DOC, "rec", cut, DOC.len()).unwrap();
            let mut got = records_of(&a, "rec");
            got.extend(records_of(&b, "rec"));
            assert_eq!(got, expected, "cut at byte {cut} lost or duplicated a record");
        }
    }

    #[test]
    fn partition_owning_no_record_yields_empty() {
        // A range wholly inside the first record's <title> owns no record start.
        let title_pos = DOC.windows(7).position(|w| w == b"<title>").unwrap();
        let dom = parse_partition(DOC, "rec", title_pos, title_pos + 3).unwrap();
        assert!(records_of(&dom, "rec").is_empty());
    }
}
