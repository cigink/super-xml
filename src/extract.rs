//! Column extraction: project a parsed record set into typed columns —
//! the shape Spark's DataFrame wants, and (in the PyO3 layer) the input to
//! an Arrow `RecordBatch`.
//!
//! A `ColumnSpec` names a column, a `Selector` says where in each record to
//! find its value (a child-tag path to an element's text, or an attribute),
//! and a `ColumnType` says how to type it. Extraction walks each record once
//! and appends one value per column.
//!
//! The critical property, tested below: extraction is **split-invariant** —
//! extracting columns from the whole document equals concatenating the
//! columns extracted from each byte-range partition. This lifts the Phase A
//! parse-level parity guarantee up to the actual value-producing path Spark
//! will use.

use xml_dom_compress::succinct::SuccinctDom;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Utf8,
    Int64,
    Float64,
    Bool,
    /// All matching elements at the final path step, as a list of strings —
    /// e.g. every `<author>` in a record.
    ListUtf8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selector {
    /// Text of the element reached by descending these child tags from the
    /// record (empty path = the record element itself). For `ListUtf8`, the
    /// final step collects *all* siblings with that tag.
    Text(Vec<String>),
    /// Attribute `name` of the element reached by descending `path`.
    Attr(Vec<String>, String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSpec {
    pub name: String,
    pub selector: Selector,
    pub ty: ColumnType,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ColumnData {
    Utf8(Vec<Option<String>>),
    Int64(Vec<Option<i64>>),
    Float64(Vec<Option<f64>>),
    Bool(Vec<Option<bool>>),
    /// One (possibly empty) list per record. Non-nullable at the list level;
    /// a record with no matching elements gets an empty list.
    ListUtf8(Vec<Vec<String>>),
}

impl ColumnData {
    fn empty(ty: ColumnType, cap: usize) -> Self {
        match ty {
            ColumnType::Utf8 => ColumnData::Utf8(Vec::with_capacity(cap)),
            ColumnType::Int64 => ColumnData::Int64(Vec::with_capacity(cap)),
            ColumnType::Float64 => ColumnData::Float64(Vec::with_capacity(cap)),
            ColumnType::Bool => ColumnData::Bool(Vec::with_capacity(cap)),
            ColumnType::ListUtf8 => ColumnData::ListUtf8(Vec::with_capacity(cap)),
        }
    }

    /// Append this column's value for one record into the growing vector.
    fn append(&mut self, values: &Values) {
        match self {
            ColumnData::Utf8(v) => v.push(values.scalar.clone()),
            ColumnData::Int64(v) => v.push(values.scalar.as_deref().and_then(parse_i64)),
            ColumnData::Float64(v) => v.push(values.scalar.as_deref().and_then(parse_f64)),
            ColumnData::Bool(v) => v.push(values.scalar.as_deref().and_then(parse_bool)),
            ColumnData::ListUtf8(v) => v.push(values.list.clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
    pub names: Vec<String>,
    pub columns: Vec<ColumnData>,
    pub num_rows: usize,
}

impl Batch {
    /// Concatenate batches with identical schemas (the merge Spark does
    /// implicitly across partitions — here only for the parity test).
    pub fn concat(batches: &[Batch], names: &[String], types: &[ColumnType]) -> Batch {
        let mut out = Batch {
            names: names.to_vec(),
            columns: types.iter().map(|&t| ColumnData::empty(t, 0)).collect(),
            num_rows: 0,
        };
        for b in batches {
            out.num_rows += b.num_rows;
            for (dst, src) in out.columns.iter_mut().zip(&b.columns) {
                match (dst, src) {
                    (ColumnData::Utf8(d), ColumnData::Utf8(s)) => d.extend(s.iter().cloned()),
                    (ColumnData::Int64(d), ColumnData::Int64(s)) => d.extend(s.iter().copied()),
                    (ColumnData::Float64(d), ColumnData::Float64(s)) => d.extend(s.iter().copied()),
                    (ColumnData::Bool(d), ColumnData::Bool(s)) => d.extend(s.iter().copied()),
                    (ColumnData::ListUtf8(d), ColumnData::ListUtf8(s)) => d.extend(s.iter().cloned()),
                    _ => panic!("concat schema mismatch"),
                }
            }
        }
        out
    }
}

/// Per-record scratch: the scalar string (for scalar columns) or the list
/// (for `ListUtf8`), computed once per (record, column).
struct Values {
    scalar: Option<String>,
    list: Vec<String>,
}

pub(crate) fn parse_i64(s: &str) -> Option<i64> {
    s.trim().parse().ok()
}

pub(crate) fn parse_f64(s: &str) -> Option<f64> {
    s.trim().parse().ok()
}

pub(crate) fn parse_bool(s: &str) -> Option<bool> {
    match s.trim() {
        "true" | "True" | "1" => Some(true),
        "false" | "False" | "0" => Some(false),
        _ => None,
    }
}

/// Descend `path` (child tags) from `node`, returning the first element
/// reached, or `None` if any step is missing.
pub(crate) fn descend_single(dom: &SuccinctDom, mut node: u32, path: &[String]) -> Option<u32> {
    for step in path {
        node = dom.child_with_tag(node, step)?;
    }
    Some(node)
}

/// Descend all but the last path step singly, then collect *every* child
/// matching the last step (empty path = the record itself).
pub(crate) fn descend_multi(dom: &SuccinctDom, record: u32, path: &[String]) -> Vec<u32> {
    let Some((last, prefix)) = path.split_last() else {
        return vec![record];
    };
    let mut node = record;
    for step in prefix {
        match dom.child_with_tag(node, step) {
            Some(n) => node = n,
            None => return Vec::new(),
        }
    }
    let mut out = Vec::new();
    let mut child = dom.first_child(node);
    while let Some(c) = child {
        if dom.tag_name(c) == last {
            out.push(c);
        }
        child = dom.next_sibling(c);
    }
    out
}

fn attr_of(dom: &SuccinctDom, node: u32, name: &str) -> Option<String> {
    attr_str(dom, node, name).map(|v| v.to_string())
}

/// Borrowing attribute lookup: the value `&str` points into the DOM's arena,
/// so callers appending straight into an Arrow builder avoid the intermediate
/// `String` allocation that `attr_of` makes.
pub(crate) fn attr_str<'a>(dom: &'a SuccinctDom, node: u32, name: &str) -> Option<&'a str> {
    dom.attrs(node).find(|(k, _)| *k == name).map(|(_, v)| v)
}

fn values_for(dom: &SuccinctDom, record: u32, spec: &ColumnSpec) -> Values {
    if spec.ty == ColumnType::ListUtf8 {
        let list = match &spec.selector {
            Selector::Text(path) => descend_multi(dom, record, path)
                .into_iter()
                .map(|n| dom.text(n).to_string())
                .collect(),
            // attribute-lists are not a v1 shape; empty.
            Selector::Attr(_, _) => Vec::new(),
        };
        Values { scalar: None, list }
    } else {
        let scalar = match &spec.selector {
            Selector::Text(path) => descend_single(dom, record, path).map(|n| dom.text(n).to_string()),
            Selector::Attr(path, name) => {
                descend_single(dom, record, path).and_then(|n| attr_of(dom, n, name))
            }
        };
        Values { scalar, list: Vec::new() }
    }
}

/// Project the `row_tag` records of `dom` into typed columns.
pub fn extract(dom: &SuccinctDom, row_tag: &str, specs: &[ColumnSpec]) -> Batch {
    // gather record nodes (children of root with the record tag)
    let mut records = Vec::new();
    let mut child = dom.first_child(0);
    while let Some(c) = child {
        if dom.tag_name(c) == row_tag {
            records.push(c);
        }
        child = dom.next_sibling(c);
    }

    let num_rows = records.len();
    let mut columns: Vec<ColumnData> = specs.iter().map(|s| ColumnData::empty(s.ty, num_rows)).collect();

    for &rec in &records {
        for (col, spec) in columns.iter_mut().zip(specs) {
            let v = values_for(dom, rec, spec);
            col.append(&v);
        }
    }

    Batch {
        names: specs.iter().map(|s| s.name.clone()).collect(),
        columns,
        num_rows,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse_partition;
    use xml_dom_compress::succinct;

    const DOC: &[u8] = b"<dblp>\n\
        <article key=\"a1\"><author>Alice</author><author>Bob</author><title>Alpha</title><year>2001</year></article>\n\
        <article key=\"a2\"><author>Carol</author><title>Beta</title><year>2002</year></article>\n\
        <inproceedings key=\"p1\"><title>Decoy</title></inproceedings>\n\
        <article key=\"a3\"><title>Gamma</title></article>\n\
        </dblp>";

    fn specs() -> Vec<ColumnSpec> {
        vec![
            ColumnSpec { name: "key".into(), selector: Selector::Attr(vec![], "key".into()), ty: ColumnType::Utf8 },
            ColumnSpec { name: "title".into(), selector: Selector::Text(vec!["title".into()]), ty: ColumnType::Utf8 },
            ColumnSpec { name: "year".into(), selector: Selector::Text(vec!["year".into()]), ty: ColumnType::Int64 },
            ColumnSpec { name: "authors".into(), selector: Selector::Text(vec!["author".into()]), ty: ColumnType::ListUtf8 },
        ]
    }

    #[test]
    fn extracts_typed_columns_with_lists_attrs_and_missing_values() {
        let dom = succinct::parse(DOC).unwrap();
        let b = extract(&dom, "article", &specs());
        assert_eq!(b.num_rows, 3); // the <inproceedings> decoy excluded

        assert_eq!(
            b.columns[0],
            ColumnData::Utf8(vec![Some("a1".into()), Some("a2".into()), Some("a3".into())])
        );
        assert_eq!(
            b.columns[1],
            ColumnData::Utf8(vec![Some("Alpha".into()), Some("Beta".into()), Some("Gamma".into())])
        );
        // a3 has no <year> -> null; typed as Int64
        assert_eq!(b.columns[2], ColumnData::Int64(vec![Some(2001), Some(2002), None]));
        // repeated authors -> list; a3 has none -> empty list
        assert_eq!(
            b.columns[3],
            ColumnData::ListUtf8(vec![
                vec!["Alice".into(), "Bob".into()],
                vec!["Carol".into()],
                vec![],
            ])
        );
    }

    #[test]
    fn extraction_is_split_invariant() {
        // whole-document extraction == concatenation of per-partition extraction,
        // for any split. This is the parse-parity guarantee lifted to the
        // actual Arrow-producing path.
        let whole = extract(&succinct::parse(DOC).unwrap(), "article", &specs());
        let names: Vec<String> = specs().iter().map(|s| s.name.clone()).collect();
        let types: Vec<ColumnType> = specs().iter().map(|s| s.ty).collect();

        for n in [1usize, 2, 3, 5, 8, DOC.len()] {
            let len = DOC.len();
            let mut batches = Vec::new();
            for i in 0..n {
                let start = i * len / n;
                let end = if i == n - 1 { len } else { (i + 1) * len / n };
                let dom = parse_partition(DOC, "article", start, end).unwrap();
                batches.push(extract(&dom, "article", &specs()));
            }
            let merged = Batch::concat(&batches, &names, &types);
            assert_eq!(merged, whole, "extraction diverged for a {n}-way split");
        }
    }
}
