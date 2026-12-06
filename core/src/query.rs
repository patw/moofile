/// Lazy query builder and filter evaluation.
///
/// [`Query`] is the main builder — chain `.sort()`, `.skip()`, `.limit()`,
/// then materialise with `.to_list()`, `.first()`, or `.count()`.
///
/// Auto-embedding methods:
/// - `.semantic()` — auto-embeds query text for semantic search
/// - `.hybrid_search()` — now accepts `None` for query_vector to auto-embed

use std::collections::HashSet;
use std::sync::{Arc, RwLock};

use bson::{Bson, Document};

use crate::embed;
use crate::CollectionInner;
use crate::MooFileError;


/// Reconcile the collection's index with the data file before reading.
/// See `Collection::refresh` — another process may have appended.
pub(crate) fn refresh_inner(inner: &Arc<RwLock<CollectionInner>>) -> Result<(), MooFileError> {
    let mut guard = inner.write().expect("lock poisoned");
    guard.require_open()?;
    guard.catch_up()
}

// ---------------------------------------------------------------------------
// Filter evaluation
// ---------------------------------------------------------------------------

/// Return `true` if `doc` satisfies every condition in `filter`.
pub fn matches(doc: &Document, filter: &Document) -> bool {
    for (key, value) in filter.iter() {
        match key.as_str() {
            // A non-document element inside `$and`/`$or` is malformed.  It is
            // treated as non-matching rather than unwrapped — a panic here
            // would poison the collection's RwLock and brick the handle.
            // `validate_filter` rejects such filters at the API boundary so
            // callers get a real error instead of silently empty results.
            "$and" => {
                if let Some(Bson::Array(subs)) = filter.get(key) {
                    if !subs
                        .iter()
                        .all(|sub| sub.as_document().is_some_and(|d| matches(doc, d)))
                    {
                        return false;
                    }
                    continue;
                }
                return false;
            }
            "$or" => {
                if let Some(Bson::Array(subs)) = filter.get(key) {
                    if !subs
                        .iter()
                        .any(|sub| sub.as_document().is_some_and(|d| matches(doc, d)))
                    {
                        return false;
                    }
                    continue;
                }
                return false;
            }
            "$not" => {
                if let Some(sub) = value.as_document() {
                    if matches(doc, sub) {
                        return false;
                    }
                    continue;
                }
                return false;
            }
            _ => {
                let field_val = doc.get(key);
                if !eval_field_condition(field_val, value) {
                    return false;
                }
            }
        }
    }
    true
}

fn eval_field_condition(field_val: Option<&Bson>, condition: &Bson) -> bool {
    // A missing field satisfies no range comparison. Keep this guard here,
    // rather than relying only on cmp_op(), so every caller and every
    // operator combination shares the same invariant.
    if let Bson::Document(ops) = condition {
        if field_val.is_none()
            && ops.keys().any(|op| matches!(op.as_str(), "$gt" | "$gte" | "$lt" | "$lte"))
        {
            return false;
        }
    }
    match condition {
        c if !is_operator_doc(c) => values_equal(field_val, c),
        Bson::Document(ops) => {
            for (op, op_val) in ops {
                match op.as_str() {
                    "$eq" => { if !values_equal(field_val, op_val) { return false; } }
                    "$ne" => { if values_equal(field_val, op_val) { return false; } }
                    "$gt" => { if !cmp_op(field_val, op_val, std::cmp::Ordering::Greater) { return false; } }
                    "$gte" => {
                        if !cmp_op_inclusive(field_val, op_val, std::cmp::Ordering::Greater) { return false; }
                    }
                    "$lt" => { if !cmp_op(field_val, op_val, std::cmp::Ordering::Less) { return false; } }
                    "$lte" => {
                        if !cmp_op_inclusive(field_val, op_val, std::cmp::Ordering::Less) { return false; }
                    }
                    "$in" => match op_val {
                        Bson::Array(arr) => { if !arr.iter().any(|o| values_equal(field_val, o)) { return false; } }
                        _ => return false,
                    },
                    "$nin" => match op_val {
                        Bson::Array(arr) => { if arr.iter().any(|o| values_equal(field_val, o)) { return false; } }
                        _ => return false,
                    },
                    "$exists" => {
                        let should_exist = op_val.as_bool().unwrap_or(false);
                        if should_exist != (field_val.is_some() && field_val != Some(&Bson::Null)) { return false; }
                    }
                    "$elemMatch" => {
                        let sub_filter = match op_val.as_document() {
                            Some(d) => d, None => return false,
                        };
                        let arr = match field_val {
                            Some(Bson::Array(arr)) => arr, _ => return false,
                        };
                        if !arr.iter().any(|elem| elem_matches(elem, sub_filter)) { return false; }
                    }
                    _ => return false,
                }
            }
            true
        }
        _ => false,
    }
}

fn is_operator_doc(val: &Bson) -> bool {
    match val {
        Bson::Document(d) => d.keys().any(|k| k.starts_with('$')),
        _ => false,
    }
}

/// Field-level operators understood by [`eval_field_condition`].
const FIELD_OPERATORS: &[&str] = &[
    "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$exists", "$elemMatch",
];

/// Check a filter for structural errors before it is evaluated.
///
/// `matches()` is total — it never panics and treats anything malformed as
/// non-matching.  That is the right behaviour deep in a scan loop, but it
/// would silently return "no results" for a typo'd query.  Every public
/// entry point that accepts a filter runs this first so the caller gets a
/// [`MooFileError::InvalidFilter`] instead.
pub(crate) fn validate_filter(filter: &Document) -> Result<(), MooFileError> {
    for (key, value) in filter.iter() {
        match key.as_str() {
            "$and" | "$or" => match value {
                Bson::Array(subs) => {
                    for sub in subs {
                        match sub.as_document() {
                            Some(d) => validate_filter(d)?,
                            None => {
                                return Err(MooFileError::InvalidFilter(format!(
                                    "'{key}' elements must be documents, got {sub:?}"
                                )))
                            }
                        }
                    }
                }
                other => {
                    return Err(MooFileError::InvalidFilter(format!(
                        "'{key}' requires an array, got {other:?}"
                    )))
                }
            },
            "$not" => match value.as_document() {
                Some(d) => validate_filter(d)?,
                None => {
                    return Err(MooFileError::InvalidFilter(format!(
                        "'$not' requires a document, got {value:?}"
                    )))
                }
            },
            _ if key.starts_with('$') => {
                return Err(MooFileError::InvalidFilter(format!(
                    "unknown top-level operator '{key}'"
                )))
            }
            _ => {
                if is_operator_doc(value) {
                    // Safe: is_operator_doc only returns true for documents.
                    for op in value.as_document().unwrap().keys() {
                        if !FIELD_OPERATORS.contains(&op.as_str()) {
                            return Err(MooFileError::InvalidFilter(format!(
                                "unknown operator '{op}' on field '{key}'"
                            )));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn elem_matches(elem: &Bson, filter: &Document) -> bool {
    match elem {
        Bson::Document(doc) => matches(doc, filter),
        _ => eval_field_condition(Some(elem), &Bson::Document(filter.clone())),
    }
}

fn cmp_op(a: Option<&Bson>, b: &Bson, target: std::cmp::Ordering) -> bool {
    let a = match a {
        // A missing field is not comparable to anything, so it satisfies no
        // range operator.  Returning `true` here would make `$gt` match every
        // document lacking the field, and would also disagree with the
        // index path (`lookup_range_ids`), which only ever sees documents
        // that actually have the field.
        Some(v) => v,
        None => return false,
    };
    match bson_cmp(a, b) {
        Some(ord) => ord == target,
        None => false,
    }
}

/// `$gte`/`$lte`: the strict comparison **or** equality.
///
/// The equality half has to go through the same value comparison as `$eq`.
/// Comparing structurally is what made `$gte: 1700000000.0` silently drop the
/// one document stored as `Int32(1700000000)` — the boundary of a range query,
/// which is the document a time window is most likely to be about.
fn cmp_op_inclusive(a: Option<&Bson>, b: &Bson, strict: std::cmp::Ordering) -> bool {
    cmp_op(a, b, strict) || values_equal(a, b)
}

fn is_number(v: &Bson) -> bool {
    matches!(v, Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_))
}

/// Exact numeric comparison of two BSON values, or `None` when either is not a
/// number.
///
/// This delegates to [`crate::index::Value`]'s ordering — the same total order
/// the regular indexes are keyed by — so a filter and an index cannot drift
/// apart again. They had: `$gt`/`$lt` went through `bson_cmp` and compared by
/// value, while `$eq`/`$ne`/`$in` compared structurally, so on a field stored
/// as `Int32` the query `{"ts": 1700000000.0}` matched nothing while
/// `{"ts": {"$gt": 1699999999}}` matched every document.
///
/// Exactness matters: comparing an integer to a double by rounding the integer
/// makes the relation non-transitive above 2^53, and the index keys are a
/// `BTreeMap`, which a non-transitive order silently corrupts.
pub(crate) fn numeric_cmp(a: &Bson, b: &Bson) -> Option<std::cmp::Ordering> {
    let (va, vb) = (crate::index::bson_to_value(a)?, crate::index::bson_to_value(b)?);
    if !crate::index::is_numeric_value(&va) || !crate::index::is_numeric_value(&vb) {
        return None;
    }
    Some(va.cmp(&vb))
}

/// Does a filter operand match a stored field value?
///
/// Structural equality first — that is what it has always been, and it is what
/// makes `{"a": null}` match a null field and two equal documents compare
/// equal — then an exact numeric comparison, so a field stored as
/// `Int32(1700000000)` is found by `{"ts": 1700000000.0}`.
///
/// A missing field matches nothing, as it always has: `cmp_op` already refuses
/// every range operator for it, and `$eq` has never matched one.
fn values_equal(field: Option<&Bson>, operand: &Bson) -> bool {
    match field {
        None => false,
        Some(v) => {
            v == operand
                || numeric_cmp(v, operand).is_some_and(|o| o == std::cmp::Ordering::Equal)
        }
    }
}

fn bson_cmp(a: &Bson, b: &Bson) -> Option<std::cmp::Ordering> {
    // Numbers compare by value whatever their width, and exactly. Delegated to
    // `Value`'s ordering rather than handled here: the arms this replaced
    // widened an `Int64` to `f64` before comparing, which is lossy above 2^53.
    if is_number(a) && is_number(b) {
        return numeric_cmp(a, b);
    }
    match (a, b) {
        (Bson::String(a), Bson::String(b)) => Some(a.cmp(b)),
        (Bson::Boolean(a), Bson::Boolean(b)) => Some(a.cmp(b)),
        // Range queries over timestamps are the common case for event logs.
        // Without these, `$lt`/`$gt` on a datetime silently matched nothing
        // here while working in the Python implementation.
        (Bson::DateTime(a), Bson::DateTime(b)) => Some(a.cmp(b)),
        (Bson::Timestamp(a), Bson::Timestamp(b)) => {
            Some((a.time, a.increment).cmp(&(b.time, b.increment)))
        }
        (Bson::ObjectId(a), Bson::ObjectId(b)) => Some(a.cmp(b)),
        (Bson::Binary(a), Bson::Binary(b)) => Some(a.bytes.cmp(&b.bytes)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Query builder
// ---------------------------------------------------------------------------

/// Lazy query chain.
#[derive(Debug, Clone)]
pub struct Query {
    pub(crate) inner: Arc<RwLock<CollectionInner>>,
    pub(crate) filter: Document,
    pub(crate) sort_key: Option<String>,
    pub(crate) sort_desc: bool,
    pub(crate) skip_n: usize,
    pub(crate) limit_n: Option<usize>,
    pub(crate) group_field: Option<String>,
    pub(crate) agg_funcs: Vec<AggFunc>,
}

impl Query {
    pub(crate) fn new(inner: Arc<RwLock<CollectionInner>>, filter: Document) -> Self {
        Self {
            inner,
            filter,
            sort_key: None,
            sort_desc: false,
            skip_n: 0,
            limit_n: None,
            group_field: None,
            agg_funcs: Vec::new(),
        }
    }

    pub fn sort(mut self, field: impl Into<String>, descending: bool) -> Self {
        self.sort_key = Some(field.into());
        self.sort_desc = descending;
        self
    }

    pub fn skip(mut self, n: usize) -> Self {
        self.skip_n = n;
        self
    }

    pub fn limit(mut self, n: usize) -> Self {
        self.limit_n = Some(n);
        self
    }

    pub fn group(mut self, field: impl Into<String>) -> Self {
        self.group_field = Some(field.into());
        self
    }

    pub fn agg(mut self, funcs: Vec<AggFunc>) -> Self {
        self.agg_funcs = funcs;
        self
    }

    /// Switch to vector similarity search with a raw query vector.
    pub fn vector_search(
        self,
        field: impl Into<String>,
        query_vector: Vec<f32>,
        limit: usize,
    ) -> VectorQuery {
        VectorQuery {
            inner: self.inner,
            field: field.into(),
            query_vector: query_vector.into(),
            limit,
            pre_filter: self.filter,
        }
    }

    /// Switch to semantic search — auto-embeds the query text.
    ///
    /// The `source_field` must have been configured with `auto_embed` at
    /// collection open time.  The query text is automatically prefixed
    /// with the configured `query_prefix` and embedded using the model.
    ///
    /// Returns a `VectorQuery` targeting the associated vector field.
    pub fn semantic(
        self,
        source_field: impl Into<String>,
        query_text: impl Into<String>,
        limit: usize,
    ) -> Result<VectorQuery, MooFileError> {
        let source_field = source_field.into();
        let query_text = query_text.into();

        // Read the autoembed config to know which model and field to use.
        // Clone what we need and drop the lock before embedding — holding a
        // read lock across a model forward pass would block writers for the
        // duration.
        let (config, engine) = {
            let inner = self.inner.read().expect("lock poisoned");

            let config = inner.auto_embeds.get(&source_field)
                .ok_or_else(|| MooFileError::NoAutoEmbed(source_field.clone()))?
                .clone();

            let engine = inner.embedding_engines.get(&crate::engine_key(&config.model, config.max_length))
                .ok_or_else(|| MooFileError::NoAutoEmbed(source_field.clone()))?
                .clone();

            (config, engine)
        };

        let (target_field, query_vector) = {
            let config = &config;

            // Prefix and embed
            let prefixed = format!("{}{}", config.query_prefix, query_text);
            let raw_emb = engine.embed(&prefixed)?;

            // Truncate / normalize
            let emb: Vec<f32> = if raw_emb.len() > config.dims {
                raw_emb[..config.dims].to_vec()
            } else {
                raw_emb
            };

            let emb = if config.normalize {
                let norm: f32 = emb.iter().map(|x| x * x).sum::<f32>().sqrt();
                if norm > 0.0 { emb.iter().map(|x| x / norm).collect() } else { emb }
            } else {
                emb
            };

            // Quantize to match the stored format.  Int8 and uint8 queries go
            // out as the stored codes themselves (uint8 re-centred, as
            // `encode_embedding` stores it) rather than dequantized: cosine
            // is scale-free, so the ranking is the same, and an integer query
            // lets an int8 matrix score with an exact integer dot product.
            let quantized = embed::quantize(&emb, config.precision);
            let query = match config.precision {
                embed::EmbeddingPrecision::Int8 => quantized.iter().map(|&b| b as i8 as f32).collect(),
                embed::EmbeddingPrecision::Uint8 => quantized.iter().map(|&b| b as f32 - 128.0).collect(),
                _ => embed::dequantize(&quantized, config.precision, config.dims),
            };

            (config.target_field.clone(), query)
        };

        Ok(VectorQuery {
            inner: self.inner,
            field: target_field,
            query_vector: EmbeddingOrVector::Vector(query_vector),
            limit,
            pre_filter: self.filter,
        })
    }

    /// Switch to BM25 text search.
    pub fn text_search(
        self,
        field: impl Into<String>,
        query: impl Into<String>,
        limit: usize,
    ) -> TextQuery {
        TextQuery {
            inner: self.inner,
            field: field.into(),
            query: query.into(),
            limit,
            pre_filter: self.filter,
        }
    }

    /// Switch to hybrid search (Reciprocal Rank Fusion of BM25 + vector).
    ///
    /// `query_vector` can be `None` to auto-embed from `query_text`.
    /// If `vector_field` matches an autoembed source, it's resolved to
    /// the actual vector field automatically.
    pub fn hybrid_search(
        self,
        text_field: impl Into<String>,
        vector_field: impl Into<String>,
        query_text: impl Into<String>,
        query_vector: Option<Vec<f32>>,
        limit: usize,
    ) -> HybridQuery {
        HybridQuery {
            inner: self.inner,
            text_field: text_field.into(),
            vector_field: vector_field.into(),
            query_text: query_text.into(),
            query_vector,
            limit,
            pre_filter: self.filter,
        }
    }

    // -----------------------------------------------------------
    // Terminal methods
    // -----------------------------------------------------------

    // Fetches matches as `Arc<Document>` — cheap refcount clones from the
    // index, not deep clones — and keeps them that way through group/sort/
    // skip/limit. Only the documents that survive truncation get deep-
    // cloned into owned `Document`s, at the very end. Previously every
    // match was deep-cloned up front, so e.g. `.sort(...).limit(1)` paid to
    // clone the *entire* matching set just to keep one document.
    pub fn to_list(self) -> Result<Vec<Document>, MooFileError> {
        refresh_inner(&self.inner)?;
        let inner = self.inner.read().expect("lock poisoned");
        inner.require_open()?;

        // Unsorted and ungrouped, only the first `skip + limit` matches can
        // survive truncation, so the index needn't produce the rest.
        let wanted = match self.limit_n {
            Some(n) if self.sort_key.is_none() && self.group_field.is_none() => self.skip_n.saturating_add(n),
            _ => usize::MAX,
        };
        let matched: Vec<Arc<bson::raw::RawDocumentBuf>> =
            inner.index_manager.get_matching_first(&self.filter, wanted);

        if let Some(ref field) = self.group_field {
            // Aggregation reads every input regardless of the eventual
            // limit, but only the group field and the aggregated fields of
            // each: decode just those.  Decoding whole documents (and then
            // cloning each into its group) peaked at ~6 GB for a 1M-document
            // group-by over 270-byte documents.
            let mut wanted: Vec<&str> = vec![field.as_str()];
            wanted.extend(self.agg_funcs.iter().filter_map(AggFunc::field));
            let projected: Vec<Document> = matched.iter().map(|raw| project(raw, &wanted)).collect();
            let mut docs = apply_group_agg(projected, field, &self.agg_funcs);
            if let Some(ref key) = self.sort_key {
                docs.sort_by(|a, b| {
                    let va = a.get(key);
                    let vb = b.get(key);
                    let ord = sort_cmp(va.unwrap_or(&Bson::Null), vb.unwrap_or(&Bson::Null));
                    if self.sort_desc { ord.reverse() } else { ord }
                });
            }
            if self.skip_n > 0 {
                docs = docs.into_iter().skip(self.skip_n).collect();
            }
            if let Some(n) = self.limit_n {
                docs.truncate(n);
            }
            return Ok(docs);
        }

        let mut docs = matched;

        if let Some(ref key) = self.sort_key {
            // Decorate-sort-undecorate: extract the sort key once per
            // document (an O(fields-in-doc) raw byte scan + one `Bson::
            // try_from` conversion each — the only real added cost of raw
            // storage here) into a cached side vector, then sort using
            // those cached values. A naive `sort_by` that re-reads `a`/`b`
            // from raw bytes inside the comparator pays that scan on every
            // one of the O(n log n) comparisons instead of once per
            // element — measured 2-5x slower on `last_timestamp`-shaped
            // queries (sort+limit(1) over a large candidate set) before
            // this fix; this restores it to roughly the pre-raw-storage
            // cost (one lookup per element, same as `Document::get()`'s
            // O(1) hash lookup — just a pricier lookup, not a repeated one).
            let mut keyed: Vec<(Option<Bson>, Arc<bson::raw::RawDocumentBuf>)> = docs
                .into_iter()
                .map(|d| {
                    let k = d.get(key).ok().flatten().and_then(|v| Bson::try_from(v).ok());
                    (k, d)
                })
                .collect();
            keyed.sort_by(|(ka, _), (kb, _)| {
                let ord = sort_cmp(ka.as_ref().unwrap_or(&Bson::Null), kb.as_ref().unwrap_or(&Bson::Null));
                if self.sort_desc { ord.reverse() } else { ord }
            });
            docs = keyed.into_iter().map(|(_, d)| d).collect();
        }

        if self.skip_n > 0 {
            docs = docs.into_iter().skip(self.skip_n).collect();
        }

        if let Some(n) = self.limit_n {
            docs.truncate(n);
        }

        Ok(docs.into_iter().filter_map(|d| d.to_document().ok()).collect())
    }

    pub fn first(self) -> Result<Option<Document>, MooFileError> {
        let mut q = self;
        q.limit_n = Some(1);
        Ok(q.to_list()?.into_iter().next())
    }

    pub fn count(self) -> Result<usize, MooFileError> {
        if self.group_field.is_none() && self.sort_key.is_none() && self.skip_n == 0 {
            refresh_inner(&self.inner)?;
            let inner = self.inner.read().expect("lock poisoned");
            return Ok(inner.index_manager.count_matching(&self.filter));
        }
        Ok(self.to_list()?.len())
    }
}

// ---------------------------------------------------------------------------
// EmbeddingOrVector: either a raw vector or an auto-embedded query
// ---------------------------------------------------------------------------

/// A query vector that may be a pre-computed f32 vector or a text to auto-embed.
#[derive(Debug, Clone)]
pub(crate) enum EmbeddingOrVector {
    /// Raw f32 vector — use as-is
    Vector(Vec<f32>),
}

impl From<Vec<f32>> for EmbeddingOrVector {
    fn from(v: Vec<f32>) -> Self {
        EmbeddingOrVector::Vector(v)
    }
}

// ---------------------------------------------------------------------------
// VectorQuery
// ---------------------------------------------------------------------------

/// Results of a vector similarity search.  Returns `(doc, score)` tuples.
#[derive(Debug, Clone)]
pub struct VectorQuery {
    pub(crate) inner: Arc<RwLock<CollectionInner>>,
    pub(crate) field: String,
    pub(crate) query_vector: EmbeddingOrVector,
    pub(crate) limit: usize,
    pub(crate) pre_filter: Document,
}

impl VectorQuery {
    fn resolve_vector(&self) -> Result<Vec<f32>, MooFileError> {
        match &self.query_vector {
            EmbeddingOrVector::Vector(v) => Ok(v.clone()),
        }
    }

    /// Return `(doc, score)` pairs sorted by similarity descending.
    pub fn to_list(self) -> Result<Vec<(Document, f32)>, MooFileError> {
        let query_vector = self.resolve_vector()?;

        {
            let mut inner = self.inner.write().expect("lock poisoned");
            inner.require_open()?;
            inner.catch_up()?;
            inner.require_vector_field_enabled(&self.field)?;
            inner.index_manager.ensure_vectors_fresh();
        }

        let inner = self.inner.read().expect("lock poisoned");
        inner.require_open()?;

        if self.pre_filter.is_empty() {
            Ok(inner.index_manager.vector_search(
                &self.field,
                &query_vector,
                self.limit,
            ))
        } else {
            let allowed: HashSet<crate::index::Row> =
                inner.index_manager.matching_rows(&self.pre_filter).into_iter().collect();

            Ok(inner.index_manager.vector_search_filtered(
                &self.field,
                &query_vector,
                self.limit,
                &allowed,
            ))
        }
    }

    pub fn first(self) -> Result<Option<(Document, f32)>, MooFileError> {
        Ok(self.to_list()?.into_iter().next())
    }
}

// ---------------------------------------------------------------------------
// TextQuery
// ---------------------------------------------------------------------------

/// Results of a BM25 text search.  Returns `(doc, score)` tuples.
#[derive(Debug, Clone)]
pub struct TextQuery {
    inner: Arc<RwLock<CollectionInner>>,
    field: String,
    query: String,
    limit: usize,
    pre_filter: Document,
}

impl TextQuery {
    pub fn to_list(self) -> Result<Vec<(Document, f32)>, MooFileError> {
        refresh_inner(&self.inner)?;
        let inner = self.inner.read().expect("lock poisoned");
        inner.require_open()?;

        if self.pre_filter.is_empty() {
            return Ok(inner.index_manager.text_search(&self.field, &self.query, self.limit));
        }

        // Filter on rows before ranking: this used to rank and decode every
        // text match in the collection, then drop the disallowed ones.
        let allowed: HashSet<crate::index::Row> =
            inner.index_manager.matching_rows(&self.pre_filter).into_iter().collect();
        Ok(inner.index_manager.text_search_filtered(&self.field, &self.query, self.limit, &allowed))
    }

    pub fn first(self) -> Result<Option<(Document, f32)>, MooFileError> {
        Ok(self.to_list()?.into_iter().next())
    }
}

// ---------------------------------------------------------------------------
// HybridQuery (Reciprocal Rank Fusion)
// ---------------------------------------------------------------------------

const RRF_K: f32 = 60.0;

/// Hybrid search results using Reciprocal Rank Fusion (RRF).
#[derive(Debug, Clone)]
pub struct HybridQuery {
    inner: Arc<RwLock<CollectionInner>>,
    text_field: String,
    vector_field: String,
    query_text: String,
    query_vector: Option<Vec<f32>>,
    limit: usize,
    pre_filter: Document,
}

impl HybridQuery {
    /// Resolve the vector field name (handling autoembed source fields)
    /// and produce the query vector (auto-embedding if needed).
    fn resolve(&self) -> Result<(String, Vec<f32>), MooFileError> {
        let inner = self.inner.read().expect("lock poisoned");

        // Step 1: Resolve the vector field name.
        // If `vector_field` is a known autoembed source, use its target.
        let (actual_field, actual_vector) = if let Some(config) = inner.auto_embeds.get(&self.vector_field) {
            // Source field name given (e.g., "content") → resolve to target (e.g., "embedding")
            let target = config.target_field.clone();
            (target, Some(config.clone()))
        } else {
            // Might be a raw vector field name (e.g., "embedding").
            // Check if ANY autoembed source maps to it.
            let config = inner.auto_embeds.values()
                .find(|cfg| cfg.target_field == self.vector_field)
                .cloned();
            (self.vector_field.clone(), config)
        };

        // Step 2: Produce the query vector
        let query_vector = match &self.query_vector {
            Some(v) => v.clone(),
            None => {
                // Auto-embed from query_text
                let config = actual_vector
                    .ok_or_else(|| MooFileError::NoAutoEmbed(
                        format!("no autoembed config for '{}' and no raw vector provided", self.vector_field)
                    ))?;

                // Find the engine
                let engine = inner.embedding_engines.get(&crate::engine_key(&config.model, config.max_length))
                    .ok_or_else(|| MooFileError::EmbeddingError(
                        format!("embedding engine not loaded for model '{}'", config.model)
                    ))?
                    .clone(); // clone the Arc before dropping the lock

                // Drop the lock before embedding (could be slow)
                drop(inner);

                let prefixed = format!("{}{}", config.query_prefix, self.query_text);
                let raw_emb = engine.embed(&prefixed)?;

                // Truncate/normalize
                let emb: Vec<f32> = if raw_emb.len() > config.dims {
                    raw_emb[..config.dims].to_vec()
                } else {
                    raw_emb
                };

                let emb = if config.normalize {
                    let norm: f32 = emb.iter().map(|x| x * x).sum::<f32>().sqrt();
                    if norm > 0.0 { emb.iter().map(|x| x / norm).collect() } else { emb }
                } else {
                    emb
                };

                emb
            }
        };

        Ok((actual_field, query_vector))
    }

    /// Return `(doc, rrf_score)` pairs sorted by fused rank descending.
    pub fn to_list(self) -> Result<Vec<(Document, f32)>, MooFileError> {
        let pool = (self.limit * 5).max(50);

        // Resolve vector field + query vector
        let (vec_field, query_vector) = self.resolve()?;

        // Get text search results
        let text_results = TextQuery {
            inner: Arc::clone(&self.inner),
            field: self.text_field.clone(),
            query: self.query_text.clone(),
            limit: pool,
            pre_filter: self.pre_filter.clone(),
        }.to_list()?;

        // Ensure vector indexes are fresh
        {
            let mut inner = self.inner.write().expect("lock poisoned");
            inner.require_open()?;
            inner.index_manager.ensure_vectors_fresh();
        }

        let vec_results = VectorQuery {
            inner: Arc::clone(&self.inner),
            field: vec_field,
            query_vector: EmbeddingOrVector::Vector(query_vector),
            limit: pool,
            pre_filter: self.pre_filter.clone(),
        }.to_list()?;

        // RRF fusion: score(d) = Σ 1/(k + rank + 1)
        let mut scores: std::collections::HashMap<String, f32> = std::collections::HashMap::new();
        let mut docs: std::collections::HashMap<String, Document> = std::collections::HashMap::new();

        for (rank, (doc, _)) in text_results.iter().enumerate() {
            let id = doc.get_str("_id").unwrap_or("").to_string();
            if id.is_empty() { continue; }
            *scores.entry(id.clone()).or_insert(0.0) += 1.0 / (RRF_K + rank as f32 + 1.0);
            docs.insert(id, doc.clone());
        }

        for (rank, (doc, _)) in vec_results.iter().enumerate() {
            let id = doc.get_str("_id").unwrap_or("").to_string();
            if id.is_empty() { continue; }
            *scores.entry(id.clone()).or_insert(0.0) += 1.0 / (RRF_K + rank as f32 + 1.0);
            docs.entry(id.clone()).or_insert_with(|| doc.clone());
        }

        let mut ranked: Vec<(String, f32)> = scores.into_iter().collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
        ranked.truncate(self.limit);

        Ok(ranked
            .into_iter()
            .filter_map(|(id, score)| docs.get(&id).map(|doc| (doc.clone(), score)))
            .collect())
    }

    pub fn first(self) -> Result<Option<(Document, f32)>, MooFileError> {
        Ok(self.to_list()?.into_iter().next())
    }
}

// ---------------------------------------------------------------------------
// Aggregation functions
// ---------------------------------------------------------------------------

/// Aggregation function descriptor.
#[derive(Debug, Clone)]
pub enum AggFunc {
    Count,
    Sum(String),
    Mean(String),
    Min(String),
    Max(String),
    Collect(String),
    First(String),
    Last(String),
}

impl AggFunc {
    /// The input field this aggregation reads, if any.
    fn field(&self) -> Option<&str> {
        match self {
            AggFunc::Count => None,
            AggFunc::Sum(f) | AggFunc::Mean(f) | AggFunc::Min(f) | AggFunc::Max(f)
            | AggFunc::Collect(f) | AggFunc::First(f) | AggFunc::Last(f) => Some(f),
        }
    }

    pub fn output_name(&self) -> String {
        match self {
            AggFunc::Count => "count".into(),
            AggFunc::Sum(f) => format!("sum_{f}"),
            AggFunc::Mean(f) => format!("mean_{f}"),
            AggFunc::Min(f) => format!("min_{f}"),
            AggFunc::Max(f) => format!("max_{f}"),
            AggFunc::Collect(f) => format!("collect_{f}"),
            AggFunc::First(f) => format!("first_{f}"),
            AggFunc::Last(f) => format!("last_{f}"),
        }
    }

    fn compute(&self, docs: &[Document]) -> Bson {
        match self {
            AggFunc::Count => Bson::Int32(docs.len() as i32),
            AggFunc::Sum(field) => {
                // Integers sum to an integer, as in MongoDB's `$sum` (and as
                // Python's `sum` gave before grouping moved into the core);
                // any double, or overflow, makes the result a double.
                let vals: Vec<&Bson> = docs.iter()
                    .filter_map(|d| d.get(field))
                    .filter(|v| bson_number(v).is_some())
                    .collect();
                let int_sum = vals.iter().try_fold((0i64, true), |(acc, all32), v| match v {
                    Bson::Int32(i) => acc.checked_add(*i as i64).map(|t| (t, all32)),
                    Bson::Int64(i) => acc.checked_add(*i).map(|t| (t, false)),
                    _ => None,
                });
                match int_sum {
                    Some((t, true)) if i32::try_from(t).is_ok() => Bson::Int32(t as i32),
                    Some((t, _)) => Bson::Int64(t),
                    None => Bson::Double(vals.iter().filter_map(|v| bson_number(v)).sum()),
                }
            }
            AggFunc::Mean(field) => {
                let vals: Vec<f64> = docs.iter()
                    .filter_map(|d| d.get(field))
                    .filter_map(|v| bson_number(v))
                    .collect();
                if vals.is_empty() { Bson::Null } else { Bson::Double(vals.iter().sum::<f64>() / vals.len() as f64) }
            }
            // The first of equally-ranked values wins in both directions
            // (`Iterator::max_by` would keep the last).
            AggFunc::Min(field) => docs.iter()
                .filter_map(|d| d.get(field))
                .reduce(|best, v| if sort_cmp(v, best).is_lt() { v } else { best })
                .cloned()
                .unwrap_or(Bson::Null),
            AggFunc::Max(field) => docs.iter()
                .filter_map(|d| d.get(field))
                .reduce(|best, v| if sort_cmp(v, best).is_gt() { v } else { best })
                .cloned()
                .unwrap_or(Bson::Null),
            AggFunc::Collect(field) => Bson::Array(
                docs.iter().filter_map(|d| d.get(field).cloned()).collect(),
            ),
            AggFunc::First(field) => docs.first()
                .and_then(|d| d.get(field).cloned())
                .unwrap_or(Bson::Null),
            AggFunc::Last(field) => docs.last()
                .and_then(|d| d.get(field).cloned())
                .unwrap_or(Bson::Null),
        }
    }
}

/// Rank of a BSON type in the cross-type sort order — MongoDB's: a value of
/// a lower-ranked type sorts before any value of a higher-ranked one.
/// Missing fields sort as `Null`.
fn type_rank(v: &Bson) -> u8 {
    match v {
        Bson::MinKey => 0,
        Bson::Null | Bson::Undefined => 1,
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => 2,
        Bson::Symbol(_) | Bson::String(_) => 3,
        Bson::Document(_) => 4,
        Bson::Array(_) => 5,
        Bson::Binary(_) => 6,
        Bson::ObjectId(_) => 7,
        Bson::Boolean(_) => 8,
        Bson::DateTime(_) => 9,
        Bson::Timestamp(_) => 10,
        Bson::RegularExpression(_) => 11,
        Bson::JavaScriptCode(_) | Bson::JavaScriptCodeWithScope(_) | Bson::DbPointer(_) => 12,
        Bson::MaxKey => 13,
    }
}

/// Total order used by `sort()` and by the `min`/`max` aggregations.
///
/// Unlike [`bson_cmp`] — which answers "is this range operator satisfied"
/// and so refuses to compare across types — this must order *every* pair,
/// or the sort is not a sort: treating incomparable values as equal is not
/// transitive, and a column mixing nulls and numbers came back in an order
/// that depended on the input.  Across types it follows [`type_rank`];
/// numbers compare by value whatever their width, with NaN below every
/// other number.  `moofile/query.py` (`sort_key`) mirrors this exactly.
pub(crate) fn sort_cmp(a: &Bson, b: &Bson) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let (ra, rb) = (type_rank(a), type_rank(b));
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        (Bson::Int32(_) | Bson::Int64(_), Bson::Int32(_) | Bson::Int64(_)) => {
            bson_int(a).cmp(&bson_int(b))
        }
        (Bson::Decimal128(x), Bson::Decimal128(y)) => x.bytes().cmp(&y.bytes()),
        (Bson::Decimal128(_), _) => Ordering::Greater,
        (_, Bson::Decimal128(_)) => Ordering::Less,
        _ if ra == 2 => {
            let (x, y) = (bson_number(a).unwrap_or(f64::NAN), bson_number(b).unwrap_or(f64::NAN));
            match (x.is_nan(), y.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
            }
        }
        (Bson::String(x) | Bson::Symbol(x), Bson::String(y) | Bson::Symbol(y)) => x.cmp(y),
        (Bson::Document(x), Bson::Document(y)) => {
            for ((ka, va), (kb, vb)) in x.iter().zip(y.iter()) {
                let ord = ka.cmp(kb).then_with(|| sort_cmp(va, vb));
                if ord.is_ne() {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        (Bson::Array(x), Bson::Array(y)) => {
            for (va, vb) in x.iter().zip(y.iter()) {
                let ord = sort_cmp(va, vb);
                if ord.is_ne() {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        (Bson::Binary(x), Bson::Binary(y)) => x.bytes.cmp(&y.bytes),
        (Bson::ObjectId(x), Bson::ObjectId(y)) => x.bytes().cmp(&y.bytes()),
        (Bson::Boolean(x), Bson::Boolean(y)) => x.cmp(y),
        (Bson::DateTime(x), Bson::DateTime(y)) => x.cmp(y),
        (Bson::Timestamp(x), Bson::Timestamp(y)) => (x.time, x.increment).cmp(&(y.time, y.increment)),
        (Bson::RegularExpression(x), Bson::RegularExpression(y)) => {
            (&x.pattern, &x.options).cmp(&(&y.pattern, &y.options))
        }
        _ => Ordering::Equal,
    }
}

fn bson_int(v: &Bson) -> i64 {
    match v {
        Bson::Int32(i) => *i as i64,
        Bson::Int64(i) => *i,
        _ => 0,
    }
}

fn bson_number(v: &Bson) -> Option<f64> {
    match v {
        Bson::Int32(i) => Some(*i as f64),
        Bson::Int64(i) => Some(*i as f64),
        Bson::Double(f) => Some(*f),
        _ => None,
    }
}

/// The named top-level fields of a stored document, decoded; the rest of
/// the document is never touched.
fn project(raw: &bson::raw::RawDocumentBuf, fields: &[&str]) -> Document {
    let mut out = Document::new();
    for &f in fields {
        if out.contains_key(f) {
            continue;
        }
        if let Some(v) = raw.get(f).ok().flatten().and_then(|v| Bson::try_from(v).ok()) {
            out.insert(f, v);
        }
    }
    out
}

fn apply_group_agg(
    docs: Vec<Document>,
    group_field: &str,
    agg_funcs: &[AggFunc],
) -> Vec<Document> {
    // Group rows carry the *original* Bson value of the group field, not a
    // stringified one — `Bson::to_string()` renders a string as `"eng"`
    // (quotes included) and an integer as text, which would make the Rust
    // backend's group output differ from the Python one for every type.
    // The stringified form is used only as the lookup key.
    //
    // First-seen order is preserved, matching the Python implementation's
    // dict ordering; callers wanting a defined order chain `.sort()`.
    let mut index: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut groups: Vec<(Bson, Vec<Document>)> = Vec::new();

    for doc in docs {
        let value = doc.get(group_field).cloned().unwrap_or(Bson::Null);
        let key = value.to_string();
        match index.get(&key) {
            Some(&i) => groups[i].1.push(doc),
            None => {
                index.insert(key, groups.len());
                groups.push((value, vec![doc]));
            }
        }
    }

    let mut result = Vec::new();
    for (value, group_docs) in groups {
        let mut row = Document::new();
        row.insert(group_field, value);
        for func in agg_funcs {
            row.insert(func.output_name(), func.compute(&group_docs));
        }
        result.push(row);
    }
    result
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    #[test]
    fn implicit_eq() {
        let doc = doc! { "name": "Alice", "age": 30 };
        assert!(matches(&doc, &doc! { "name": "Alice" }));
        assert!(!matches(&doc, &doc! { "name": "Bob" }));
    }

    #[test]
    fn comparison_ops() {
        let doc = doc! { "age": 30 };
        assert!(matches(&doc, &doc! { "age": { "$gt": 25 } }));
        assert!(matches(&doc, &doc! { "age": { "$lt": 35 } }));
        assert!(matches(&doc, &doc! { "age": { "$gte": 30 } }));
        assert!(!matches(&doc, &doc! { "age": { "$gt": 30 } }));
    }

    #[test]
    fn logical_and_or() {
        let doc = doc! { "age": 30, "status": "active" };
        assert!(matches(&doc, &doc! { "$and": [ { "age": { "$gt": 20 } }, { "status": "active" } ] }));
        assert!(matches(&doc, &doc! { "$or": [ { "status": "inactive" }, { "age": 30 } ] }));
        assert!(!matches(&doc, &doc! { "$or": [ { "status": "inactive" }, { "age": 99 } ] }));
    }

    #[test]
    fn nin_operator() {
        let doc = doc! { "color": "red" };
        assert!(matches(&doc, &doc! { "color": { "$nin": ["blue", "green"] } }));
        assert!(!matches(&doc, &doc! { "color": { "$nin": ["red", "green"] } }));
    }

    #[test]
    fn exists_operator() {
        let doc = doc! { "name": "Alice" };
        assert!(matches(&doc, &doc! { "name": { "$exists": true } }));
        assert!(!matches(&doc, &doc! { "age": { "$exists": true } }));
        assert!(matches(&doc, &doc! { "age": { "$exists": false } }));
    }
}

#[cfg(test)]
mod validation_tests {
    use super::*;
    use bson::doc;

    // --- Missing fields are not comparable (regression) ---

    #[test]
    fn missing_field_never_satisfies_range_ops() {
        let d = doc! { "name": "Alice" }; // no "age"
        assert!(!matches(&d, &doc! { "age": { "$gt": 10 } }));
        assert!(!matches(&d, &doc! { "age": { "$gte": 10 } }));
        assert!(!matches(&d, &doc! { "age": { "$lt": 10 } }));
        assert!(!matches(&d, &doc! { "age": { "$lte": 10 } }));
    }

    #[test]
    fn present_field_still_compares() {
        let d = doc! { "age": 30 };
        assert!(matches(&d, &doc! { "age": { "$gt": 10 } }));
        assert!(!matches(&d, &doc! { "age": { "$gt": 30 } }));
        assert!(matches(&d, &doc! { "age": { "$gte": 30 } }));
    }

    // --- matches() is total: malformed input must never panic ---

    #[test]
    fn malformed_logical_operators_do_not_panic() {
        let d = doc! { "a": 1 };
        assert!(!matches(&d, &doc! { "$or": ["not a document"] }));
        assert!(!matches(&d, &doc! { "$and": [42] }));
        assert!(!matches(&d, &doc! { "$or": "not an array" }));
        // A valid element alongside an invalid one still evaluates.
        assert!(matches(&d, &doc! { "$or": [ { "a": 1 }, "junk" ] }));
    }

    // --- validate_filter ---

    #[test]
    fn validate_accepts_well_formed_filters() {
        assert!(validate_filter(&doc! {}).is_ok());
        assert!(validate_filter(&doc! { "a": 1, "b": { "$gt": 2 } }).is_ok());
        assert!(validate_filter(&doc! { "$or": [ { "a": 1 }, { "b": 2 } ] }).is_ok());
        assert!(validate_filter(&doc! { "$and": [ { "$or": [ { "a": 1 } ] } ] }).is_ok());
        assert!(validate_filter(&doc! { "$not": { "a": 1 } }).is_ok());
        // A nested document that is not an operator doc is a plain equality.
        assert!(validate_filter(&doc! { "a": { "nested": 1 } }).is_ok());
    }

    #[test]
    fn validate_rejects_malformed_filters() {
        for bad in [
            doc! { "$or": ["x"] },
            doc! { "$and": [1] },
            doc! { "$or": "x" },
            doc! { "$not": 5 },
            doc! { "$bogus": [] },
            doc! { "age": { "$bogus": 1 } },
            doc! { "$or": [ { "age": { "$nope": 1 } } ] },
        ] {
            assert!(
                matches!(validate_filter(&bad), Err(MooFileError::InvalidFilter(_))),
                "expected InvalidFilter for {bad:?}"
            );
        }
    }
}
