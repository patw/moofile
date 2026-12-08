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
        c if !is_operator_doc(c) => bare_condition_matches(field_val, c),
        Bson::Document(ops) => {
            for (op, op_val) in ops {
                match op.as_str() {
                    "$eq" => { if !eq_matches(field_val, op_val) { return false; } }
                    "$ne" => { if eq_matches(field_val, op_val) { return false; } }
                    "$gt" => { if !range_matches(field_val, op_val, std::cmp::Ordering::Greater, false) { return false; } }
                    "$gte" => {
                        if !range_matches(field_val, op_val, std::cmp::Ordering::Greater, true) { return false; }
                    }
                    "$lt" => { if !range_matches(field_val, op_val, std::cmp::Ordering::Less, false) { return false; } }
                    "$lte" => {
                        if !range_matches(field_val, op_val, std::cmp::Ordering::Less, true) { return false; }
                    }
                    "$in" => match op_val {
                        Bson::Array(list) => {
                            if !in_matches(field_val, list) { return false; }
                        }
                        _ => return false,
                    },
                    "$nin" => match op_val {
                        Bson::Array(list) => {
                            if in_matches(field_val, list) { return false; }
                        }
                        _ => return false,
                    },
                    "$all" => match op_val {
                        Bson::Array(queries) => {
                            let arr = match field_val {
                                Some(Bson::Array(a)) => a,
                                _ => return false,
                            };
                            for q in queries {
                                if !arr.iter().any(|e| element_matches_query(e, q)) { return false; }
                            }
                        }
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

/// MongoDB's array semantics for a bare (non-operator) condition: an array
/// field matches when the array itself equals the condition, or when any
/// element matches — scalar elements by equality, document elements by
/// sub-filter (`{items: {sku: "x"}}` against an array of item docs).
fn bare_condition_matches(field_val: Option<&Bson>, condition: &Bson) -> bool {
    if let Some(Bson::Array(arr)) = field_val {
        if values_equal(field_val, condition) {
            return true;
        }
        return arr.iter().any(|e| element_satisfies(e, condition));
    }
    values_equal(field_val, condition)
}

/// Does a single array element satisfy a bare condition? Scalar elements
/// compare by equality; document elements are tested as sub-filters.
fn element_satisfies(elem: &Bson, condition: &Bson) -> bool {
    if let Bson::Document(sub) = condition {
        if !is_operator_doc(condition) {
            return match elem {
                Bson::Document(e) => matches(e, sub),
                _ => false,
            };
        }
    }
    values_equal(Some(elem), condition)
}

/// Does a single array element satisfy a `$all` query operand? Operands may
/// be scalars, sub-filter documents, or operator expressions. Also used by
/// `$pull`, whose operand follows the same grammar.
pub(crate) fn element_matches_query(elem: &Bson, q: &Bson) -> bool {
    if let Bson::Document(_) = q {
        if is_operator_doc(q) {
            return eval_field_condition(Some(elem), q);
        }
    }
    element_satisfies(elem, q)
}

/// `$eq`/`$ne` with MongoDB's array rule: an array field matches when the
/// whole value equals the operand, or — when the operand is not itself an
/// array — when any element does.
fn eq_matches(field_val: Option<&Bson>, operand: &Bson) -> bool {
    if let Some(Bson::Array(arr)) = field_val {
        if !matches!(operand, Bson::Array(_)) && arr.iter().any(|e| values_equal(Some(e), operand)) {
            return true;
        }
    }
    values_equal(field_val, operand)
}

/// Range operators with MongoDB's array rule: an array field matches when
/// any element falls in the range. Non-array fields compare as before.
fn range_matches(
    field_val: Option<&Bson>,
    op_val: &Bson,
    target: std::cmp::Ordering,
    inclusive: bool,
) -> bool {
    if let Some(Bson::Array(arr)) = field_val {
        return arr.iter().any(|e| {
            let ev = Some(e);
            if inclusive {
                cmp_op_inclusive(ev, op_val, target)
            } else {
                cmp_op(ev, op_val, target)
            }
        });
    }
    if inclusive {
        cmp_op_inclusive(field_val, op_val, target)
    } else {
        cmp_op(field_val, op_val, target)
    }
}

/// `$in`/`$nin` with MongoDB's array rule: an array field matches when any
/// element is in the list, or the whole value is.
fn in_matches(field_val: Option<&Bson>, list: &[Bson]) -> bool {
    let in_list = |v: &Bson| list.iter().any(|o| values_equal(Some(v), o));
    if let Some(Bson::Array(arr)) = field_val {
        return arr.iter().any(in_list) || list.iter().any(|o| values_equal(field_val, o));
    }
    match field_val {
        None => false,
        Some(v) => in_list(v),
    }
}

pub(crate) fn is_operator_doc(val: &Bson) -> bool {
    match val {
        Bson::Document(d) => d.keys().any(|k| k.starts_with('$')),
        _ => false,
    }
}

/// Field-level operators understood by [`eval_field_condition`].
const FIELD_OPERATORS: &[&str] = &[
    "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$all", "$exists", "$elemMatch",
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
    if !comparable(a, b) {
        return false;
    }
    value_cmp(a, b) == target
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

/// Does a range comparison apply between two values at all?
///
/// This is all that is left of the old `bson_cmp`, which was a second, partial
/// ordering: it listed the numeric arms itself (widening an `Int64` to `f64`,
/// lossy above 2^53) and returned `None` for everything else. Comparison is now
/// [`value_cmp`]'s job; this only decides whether to ask.
fn comparable(a: &Bson, b: &Bson) -> bool {
    same_type_class(a, b)
}

// ---------------------------------------------------------------------------
// Query builder
// ---------------------------------------------------------------------------

/// One sort key: a field, a direction, and an optional chain of fallback
/// fields. The sort value of a document for this key is the first field in
/// `[field, ..fallbacks]` that is present and not null — MongoDB has no
/// coalesce in sort, but "order by modified, falling back to created" is a
/// real embedded-store need (BotTalk's "last activity" ordering), and
/// expressing it store-side keeps skip/limit a true top-N instead of forcing
/// callers to fetch the whole matching set and sort in their own language.
#[derive(Debug, Clone)]
pub struct SortKey {
    pub(crate) field: String,
    pub(crate) desc: bool,
    pub(crate) fallbacks: Vec<String>,
}

/// One group key: a field plus an optional chain of fallback fields.
///
/// The key value of a document is the first field in `[field, ..fallbacks]`
/// that is present and not null — the same coalesce rule [`SortKey`] uses, so
/// "group by model_display, falling back to model_name" is one key instead of
/// a caller-side pass that loses the fallback. A chain that is entirely
/// missing groups under `Bson::Null`, as a missing group field always did.
#[derive(Debug, Clone)]
pub struct GroupKey {
    pub(crate) field: String,
    pub(crate) fallbacks: Vec<String>,
}

/// How a query partitions documents before aggregation.
#[derive(Debug, Clone)]
pub enum GroupSpec {
    /// `$group: {_id: null}` — every matching document is one group, and rows
    /// carry only the aggregate outputs. Lifetime totals.
    All,
    /// One or more keys (never empty). Group identity is the tuple of resolved
    /// values, and each row carries every key's value under its own field
    /// name — deliberately not a nested `_id` document, which no sort stage
    /// could order without dotted-path field refs.
    Keys(Vec<GroupKey>),
}

impl GroupSpec {
    /// The keys of this spec; empty for [`GroupSpec::All`].
    pub(crate) fn keys(&self) -> &[GroupKey] {
        match self {
            GroupSpec::All => &[],
            GroupSpec::Keys(keys) => keys,
        }
    }
}

/// Lazy query chain.
#[derive(Debug, Clone)]
pub struct Query {
    pub(crate) inner: Arc<RwLock<CollectionInner>>,
    pub(crate) filter: Document,
    pub(crate) sort_keys: Vec<SortKey>,
    pub(crate) skip_n: usize,
    pub(crate) limit_n: Option<usize>,
    pub(crate) group_spec: Option<GroupSpec>,
    pub(crate) agg_funcs: Vec<AggFunc>,
}

impl Query {
    pub(crate) fn new(inner: Arc<RwLock<CollectionInner>>, filter: Document) -> Self {
        Self {
            inner,
            filter,
            sort_keys: Vec::new(),
            skip_n: 0,
            limit_n: None,
            group_spec: None,
            agg_funcs: Vec::new(),
        }
    }

    pub fn sort(mut self, field: impl Into<String>, descending: bool) -> Self {
        self.sort_keys = vec![SortKey {
            field: field.into(),
            desc: descending,
            fallbacks: Vec::new(),
        }];
        self
    }

    /// Multi-key sort. Each key is `(field, descending, fallbacks)`; keys are
    /// applied most-significant first. A key whose whole fallback chain is
    /// missing sorts as null (MongoDB's type rank: first ascending, last
    /// descending), same as a single missing field.
    pub fn sort_multi(
        mut self,
        keys: Vec<(String, bool, Vec<String>)>,
    ) -> Self {
        self.sort_keys = keys
            .into_iter()
            .map(|(field, desc, fallbacks)| SortKey { field, desc, fallbacks })
            .collect();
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

    /// Group by one field.
    pub fn group(mut self, field: impl Into<String>) -> Self {
        self.group_spec = Some(GroupSpec::Keys(vec![GroupKey {
            field: field.into(),
            fallbacks: Vec::new(),
        }]));
        self
    }

    /// Group by one or more keys, each `(field, fallbacks)`. Keys are applied
    /// as the group identity tuple, and each row carries every key's value
    /// separately. An empty list groups every document together, the same as
    /// [`group_all`](Self::group_all).
    pub fn group_multi(mut self, keys: Vec<(String, Vec<String>)>) -> Self {
        self.group_spec = Some(if keys.is_empty() {
            GroupSpec::All
        } else {
            GroupSpec::Keys(
                keys.into_iter()
                    .map(|(field, fallbacks)| GroupKey { field, fallbacks })
                    .collect(),
            )
        });
        self
    }

    /// One group containing every matching document: `$group: {_id: null}`.
    /// Rows carry only the aggregate outputs.
    pub fn group_all(mut self) -> Self {
        self.group_spec = Some(GroupSpec::All);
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
            Some(n) if self.sort_keys.is_empty() && self.group_spec.is_none() => self.skip_n.saturating_add(n),
            _ => usize::MAX,
        };
        let matched: Vec<Arc<bson::raw::RawDocumentBuf>> =
            inner.index_manager.get_matching_first(&self.filter, wanted);

        if let Some(ref spec) = self.group_spec {
            // Aggregation reads every input regardless of the eventual
            // limit, but only the group keys (and their fallback chains) and
            // the aggregated fields of each: decode just those.  Decoding
            // whole documents (and then cloning each into its group) peaked
            // at ~6 GB for a 1M-document group-by over 270-byte documents.
            let mut wanted: Vec<&str> = Vec::new();
            for key in spec.keys() {
                wanted.push(key.field.as_str());
                wanted.extend(key.fallbacks.iter().map(String::as_str));
            }
            wanted.extend(self.agg_funcs.iter().filter_map(AggFunc::field));
            let projected: Vec<Document> = matched.iter().map(|raw| project(raw, &wanted)).collect();
            let mut docs = apply_group_agg(projected, spec, &self.agg_funcs);
            // Grouped rows are ordinary rows for ordering purposes: every sort
            // key applies, most-significant first, each with its own fallback
            // chain — the same comparator the ungrouped path uses.  (This
            // branch used to apply only `sort_keys.first()` and no fallbacks,
            // so a two-key sort ordered differently here than on plain
            // documents.)
            if !self.sort_keys.is_empty() {
                let mut keyed: Vec<(Vec<Option<Bson>>, Document)> = docs
                    .into_iter()
                    .map(|d| {
                        let vals = self.sort_keys.iter().map(|k| doc_sort_value(&d, k)).collect();
                        (vals, d)
                    })
                    .collect();
                let keys = &self.sort_keys;
                keyed.sort_by(|(ka, _), (kb, _)| compare_by_keys(ka, kb, keys));
                docs = keyed.into_iter().map(|(_, d)| d).collect();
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

        if !self.sort_keys.is_empty() {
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
            //
            // With multiple keys each document carries one resolved value
            // per key (first present, non-null field of the key's fallback
            // chain), and the comparator walks the keys most-significant
            // first. A missing chain resolves to `None`, which compares as
            // `Bson::Null` — exactly what a single missing field did before.
            let mut keyed: Vec<(Vec<Option<Bson>>, Arc<bson::raw::RawDocumentBuf>)> = docs
                .into_iter()
                .map(|d| {
                    let vals = self
                        .sort_keys
                        .iter()
                        .map(|k| sort_value_for(&d, k))
                        .collect();
                    (vals, d)
                })
                .collect();
            keyed.sort_by(|(ka, _), (kb, _)| compare_by_keys(ka, kb, &self.sort_keys));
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
        if self.group_spec.is_none() && self.sort_keys.is_empty() && self.skip_n == 0 {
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
                .reduce(|best, v| if value_cmp(v, best).is_lt() { v } else { best })
                .cloned()
                .unwrap_or(Bson::Null),
            AggFunc::Max(field) => docs.iter()
                .filter_map(|d| d.get(field))
                .reduce(|best, v| if value_cmp(v, best).is_gt() { v } else { best })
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

/// The ONE ordering in this crate. Everything that compares two BSON values —
/// filters, sorts, aggregations, and the regular indexes — goes through it.
///
/// It had been three implementations that disagreed:
///
/// * `sort_cmp` — total, by value, "numbers compare by value whatever their
///   width" (v1.3.0), with `Decimal128` ranked by TYPE;
/// * `bson_cmp` — partial, by value for the numeric types it listed, and `None`
///   (incomparable) for anything else, `Decimal128` included;
/// * `Value`'s derived `Ord` — by enum VARIANT, so `I32(x) < I64(y)` always.
///
/// The third is what made an indexed `$gte` return 0 where a full scan returned
/// every matching row: the index ordered by variant while the filter compared by
/// value, and a pure range is an `IndexResult::Exact` the caller never re-checks.
/// The equality fix made the filter and the index agree by having the filter
/// delegate to `Value`; this finishes it by making `Value` the single authority
/// for both, so neither the sort nor the filter can drift from it again.
///
/// # Why it is total
///
/// Every pair is ordered, because a sort that treats some pairs as equal is not a
/// sort — "incomparable" is not transitive, and a column mixing nulls and numbers
/// came back in an input-dependent order. The old `bson_cmp` returned `None` for
/// exactly that reason, which is why it could not be the authority. Filters now
/// use this total order and separately ask whether two values are in the same
/// type class ([`same_type_class`]), which is the question `None` was standing in
/// for.
///
/// # What it guarantees
///
/// * Numbers compare by value whatever their width, **exactly** — an integer and
///   a double are compared through their exact values, so `2^53 + 1` and `2^53`
///   stay distinct. Rounding would make equality non-transitive, and the indexes
///   are `BTreeMap`s, which a non-transitive order corrupts silently.
/// * `NaN` sorts below every other number; `+0.0` and `-0.0` are the same number.
/// * Across types, [`type_rank`] decides, and it is MongoDB's order.
/// * `Decimal128` is a NUMERIC type: it compares by value against integers and
///   doubles, not by type rank. It used to be ranked above every type for
///   sorting and treated as incomparable for filtering — two answers to one
///   question about one type.
pub(crate) fn value_cmp(a: &Bson, b: &Bson) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let (ra, rb) = (type_rank(a), type_rank(b));
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        // Rank 2 is the numeric group.
        _ if ra == 2 => {
            // NaN sorts below every other number. This has to be decided BEFORE
            // the exact/fallback split below, because the two halves disagree
            // about it: the exact path knows NaN, the f64 fallback turns a NaN
            // comparison into `None` and would have defaulted it to Equal — which
            // made `NaN == Decimal128(1.5)` while `NaN < Int32(-1)`, i.e. a
            // non-transitive order. A `BTreeMap` handed one of those is silently
            // corrupt, and the regular indexes are exactly that.
            let (na, nb) = (is_nan_value(a), is_nan_value(b));
            match (na, nb) {
                (true, true) => return Ordering::Equal,
                (true, false) => return Ordering::Less,
                (false, true) => return Ordering::Greater,
                (false, false) => {}
            }
            match numeric_cmp(a, b) {
                Some(o) => o,
                // Neither is a type `Value` can key (Decimal128 today). Fall back
                // to the f64 view rather than calling them equal: equal would sort
                // two distinct values as one.
                None => bson_number(a)
                    .unwrap_or(f64::NAN)
                    .partial_cmp(&bson_number(b).unwrap_or(f64::NAN))
                    .unwrap_or(Ordering::Equal),
            }
        }
        (Bson::String(x) | Bson::Symbol(x), Bson::String(y) | Bson::Symbol(y)) => x.cmp(y),
        (Bson::Document(x), Bson::Document(y)) => {
            for ((ka, va), (kb, vb)) in x.iter().zip(y.iter()) {
                let ord = ka.cmp(kb).then_with(|| value_cmp(va, vb));
                if ord.is_ne() {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        (Bson::Array(x), Bson::Array(y)) => {
            for (va, vb) in x.iter().zip(y.iter()) {
                let ord = value_cmp(va, vb);
                if ord.is_ne() {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        (Bson::Binary(x), Bson::Binary(y)) => x.bytes.cmp(&y.bytes),
        (Bson::ObjectId(x), Bson::ObjectId(y)) => x.cmp(y),
        (Bson::Boolean(x), Bson::Boolean(y)) => x.cmp(y),
        (Bson::DateTime(x), Bson::DateTime(y)) => x.cmp(y),
        (Bson::Timestamp(x), Bson::Timestamp(y)) => {
            (x.time, x.increment).cmp(&(y.time, y.increment))
        }
        (Bson::RegularExpression(x), Bson::RegularExpression(y)) => {
            (&x.pattern, &x.options).cmp(&(&y.pattern, &y.options))
        }
        // Same type rank, no comparison defined for it (MinKey/MaxKey, or two
        // Decimal128s `numeric_cmp` declined). Equal rather than a panic: the
        // sort must terminate, and this arm is unreachable for the types that
        // matter.
        _ => Ordering::Equal,
    }
}

/// Are two values in the same type class for comparison purposes?
///
/// This is the question `bson_cmp`'s `None` was standing in for. A filter operand
/// of one type must not order against a field of another — `{"a": 5}` should not
/// match a field holding `"5"`, and a missing field satisfies no range operator
/// at all — but "must not order" is not the same as "incomparable everywhere",
/// and conflating the two is why there were two orderings.
fn same_type_class(a: &Bson, b: &Bson) -> bool {
    type_rank(a) == type_rank(b)
}


/// A BSON value as an `f64`, for the places that need one and cannot use the
/// exact ordering — aggregations, and ordering a type the index cannot key.
///
/// `Decimal128` is here because it shares the numeric type rank with the other
/// numbers, so excluding it made `value_cmp` fall through to "equal" for every
/// decimal-vs-number pair: `Decimal128("1.5")` sorted as the same value as
/// `Int32(2)`. That is worse than the ordering it replaced, which at least
/// ordered them (by type rank, wrongly, but deterministically).
///
/// **Lossy, and knowingly.** `bson::Decimal128` is a raw 16-byte wrapper with no
/// public numeric API — its `ParsedDecimal128` is private — so the value is read
/// back through its `Display` form. That is exact for the decimals retrieval and
/// telemetry actually store, and rounds above 2^53. The *index* path is exact
/// (`Value::cmp` compares through exact mantissas); this is the fallback for the
/// types the index cannot key at all, and `Decimal128` is not indexable today.
/// Is this a numeric value that is NaN?
///
/// `Double(NaN)` directly, or a `Decimal128` whose `Display` form is "NaN" —
/// which is how bson renders a NaN decimal, since it exposes no numeric API.
fn is_nan_value(v: &Bson) -> bool {
    match v {
        Bson::Double(f) => f.is_nan(),
        Bson::Decimal128(d) => d.to_string() == "NaN",
        _ => false,
    }
}

fn bson_number(v: &Bson) -> Option<f64> {
    match v {
        Bson::Int32(i) => Some(*i as f64),
        Bson::Int64(i) => Some(*i as f64),
        Bson::Double(f) => Some(*f),
        // Display gives the plain decimal form; parse it back. Unparseable
        // (a NaN/Infinity decimal, which Display renders as "NaN") falls through
        // to the caller's NaN handling rather than pretending to be zero.
        Bson::Decimal128(d) => d.to_string().parse::<f64>().ok(),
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

/// The first present, non-null value of a key's fallback chain.
///
/// `None` (whole chain missing) compares as `Bson::Null`, as a missing field
/// always did; two lookups (raw bytes and decoded document) share this walk so
/// sort and group cannot disagree about which field wins.
fn chain_value(k: &SortKey, mut get: impl FnMut(&str) -> Option<Bson>) -> Option<Bson> {
    for f in std::iter::once(&k.field).chain(k.fallbacks.iter()) {
        if let Some(v) = get(f) {
            if !matches!(v, Bson::Null) {
                return Some(v);
            }
        }
    }
    None
}

/// The sort value of one stored document for one [`SortKey`].
fn sort_value_for(d: &bson::raw::RawDocumentBuf, k: &SortKey) -> Option<Bson> {
    chain_value(k, |f| {
        d.get(f).ok().flatten().and_then(|v| Bson::try_from(v).ok())
    })
}

/// The sort value of one decoded document for one [`SortKey`] — the group
/// path, whose rows are `Document`s rather than raw bytes.
fn doc_sort_value(d: &Document, k: &SortKey) -> Option<Bson> {
    chain_value(k, |f| d.get(f).cloned())
}

/// Order two documents by their resolved sort values, most-significant key
/// first. A missing chain resolves to `None`, which compares as `Bson::Null`.
fn compare_by_keys(
    a: &[Option<Bson>],
    b: &[Option<Bson>],
    keys: &[SortKey],
) -> std::cmp::Ordering {
    for (k, (va, vb)) in keys.iter().zip(a.iter().zip(b.iter())) {
        let ord = value_cmp(
            va.as_ref().unwrap_or(&Bson::Null),
            vb.as_ref().unwrap_or(&Bson::Null),
        );
        let ord = if k.desc { ord.reverse() } else { ord };
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

/// Compute aggregates per group.
///
/// A group key whose resolved value is an array contributes one group per
/// element. **This is a deliberate deviation from MongoDB**, where `$group`
/// keys on the whole array and per-element counting needs an `$unwind` stage
/// first; moofile has no `$unwind`, so `group()` does it for you. With several keys the elements
/// combine as a cartesian product, so `group_multi([date, tags])` yields one
/// row per `(date, tag)` pair. An empty array contributes no groups, as
/// `$unwind` drops the document; keys are resolved before unwinding, so a
/// coalesce chain whose chosen field holds an array unwinds that array.
///
/// Rows carry each key's value under its own field name in first-seen order —
/// a compound group is deliberately not a nested `_id` document: callers pivot
/// on the fields, and no sort could reach inside it without dotted-path refs.
/// [`GroupSpec::All`] has no keys, so every document lands in one group keyed
/// by the empty tuple.
fn apply_group_agg(
    docs: Vec<Document>,
    spec: &GroupSpec,
    agg_funcs: &[AggFunc],
) -> Vec<Document> {
    // Group rows carry the *original* Bson value of each group key, not a
    // stringified one — `Bson::to_string()` renders a string as `"eng"`
    // (quotes included) and an integer as text, which would make the Rust
    // backend's group output differ from the Python one for every type.
    // The stringified form is used only as the lookup key, one entry per key:
    // a `Vec<String>` key needs no separator, so no value can forge a group
    // boundary.
    //
    // First-seen order is preserved, matching the Python implementation's
    // dict ordering; callers wanting a defined order chain `.sort()`.
    let keys = spec.keys();
    let mut index: std::collections::HashMap<Vec<String>, usize> = std::collections::HashMap::new();
    let mut groups: Vec<(Vec<Bson>, Vec<Document>)> = Vec::new();

    // An array-valued key contributes one group per element — a deliberate
    // deviation from `$group`, which would key on the whole array and need an
    // `$unwind` stage moofile does not have. So `group("tags")` over a
    // collection of tagged documents is a tag frequency count instead of a
    // Python loop over every whole document. An element repeated within one document
    // contributes to its group once per occurrence, matching the per-element
    // counting a caller's own loop would do. Missing/null fields still group
    // under `Bson::Null` as before.
    for doc in docs {
        let per_key: Vec<Vec<Bson>> = keys
            .iter()
            .map(|k| {
                let value = group_value_for(&doc, k);
                match value {
                    Bson::Array(elements) => elements,
                    other => vec![other],
                }
            })
            .collect();
        for combo in cross_product(&per_key) {
            let key: Vec<String> = combo.iter().map(Bson::to_string).collect();
            match index.get(&key) {
                Some(&i) => groups[i].1.push(doc.clone()),
                None => {
                    index.insert(key, groups.len());
                    groups.push((combo, vec![doc.clone()]));
                }
            }
        }
    }

    let mut result = Vec::new();
    for (values, group_docs) in groups {
        let mut row = Document::new();
        for (k, v) in keys.iter().zip(values) {
            row.insert(k.field.clone(), v);
        }
        for func in agg_funcs {
            row.insert(func.output_name(), func.compute(&group_docs));
        }
        result.push(row);
    }
    result
}

/// The group value of one document for one [`GroupKey`]: the first present,
/// non-null field of the key's chain, else `Bson::Null`.
fn group_value_for(d: &Document, k: &GroupKey) -> Bson {
    for f in std::iter::once(&k.field).chain(k.fallbacks.iter()) {
        if let Some(v) = d.get(f) {
            if !matches!(v, Bson::Null) {
                return v.clone();
            }
        }
    }
    Bson::Null
}

/// Every combination picking one element from each list, in first-seen order.
/// A single empty input list yields nothing (the document drops out, as
/// `$unwind` drops it); no input lists yields one empty combination, which is
/// the constant group `$group: {_id: null}` produces.
fn cross_product(lists: &[Vec<Bson>]) -> Vec<Vec<Bson>> {
    let mut out: Vec<Vec<Bson>> = vec![Vec::new()];
    for values in lists {
        let mut next = Vec::with_capacity(out.len() * values.len());
        for prefix in &out {
            for v in values {
                let mut combo = prefix.clone();
                combo.push(v.clone());
                next.push(combo);
            }
        }
        out = next;
    }
    out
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

    /// A field of one type must not order against an operand of another.
    ///
    /// This is what `comparable`/`same_type_class` exist for. Without the guard
    /// the total order would answer it — and answer it WRONG, because a total
    /// order has to place a string somewhere relative to a number, and then
    /// `{"a": {"$gt": 5}}` would match a field holding `"5"`. "Must not order"
    /// is not the same as "incomparable everywhere", and conflating them is why
    /// there were two orderings in the first place.
    #[test]
    fn a_filter_operand_does_not_order_against_a_different_type() {
        // A string field must not satisfy a numeric range, in either direction.
        for (stored, op) in [
            (Bson::String("5".into()), "$gt"),
            (Bson::String("5".into()), "$gte"),
            (Bson::String("5".into()), "$lt"),
            (Bson::String("5".into()), "$lte"),
        ] {
            let mut inner = bson::Document::new();
            inner.insert(op, Bson::Int32(1));
            let filter = doc! { "a": Bson::Document(inner) };
            assert!(
                !matches(&doc! { "a": stored.clone() }, &filter),
                "{stored:?} should not satisfy {op} against a number"
            );
        }
        // The same for a null field against a number, and a number against a
        // null: neither is a meaningful range.
        assert!(!matches(&doc! { "a": Bson::Null }, &doc! { "a": { "$gt": 5 } }));
        assert!(!matches(&doc! { "a": Bson::Int32(5) }, &doc! { "a": { "$lt": Bson::Null } }));

        // But the numeric types ARE one class, which is the other half of the
        // same rule — that is what the equality fix established.
        assert!(matches(
            &doc! { "a": Bson::Int32(5) },
            &doc! { "a": { "$gt": Bson::Double(4.0) } }
        ));
    }

    /// One ordering, one answer: the same question asked through a sort, a
    /// filter and an index must not produce three results. `Decimal128` is the
    /// case that proved it — it was ranked above every type for sorting and
    /// treated as incomparable for filtering.
    #[test]
    fn decimal128_is_a_numeric_type_everywhere() {
        use std::cmp::Ordering::*;
        let d = |s: &str| Bson::Decimal128(s.parse().unwrap());

        // By value against the other numeric widths, not by type rank.
        assert_eq!(value_cmp(&d("1.5"), &Bson::Int32(2)), Less);
        assert_eq!(value_cmp(&Bson::Int32(2), &d("1.5")), Greater);
        assert_eq!(value_cmp(&d("2.5"), &Bson::Double(2.5)), Equal);
        assert_eq!(value_cmp(&d("-1.5"), &Bson::Int32(2)), Less);
        assert_eq!(value_cmp(&d("1.5"), &d("2.5")), Less);
        assert_eq!(value_cmp(&d("2.5"), &d("2.5")), Equal);
        // A negative decimal is smaller, not "greater by type rank".
        assert_eq!(value_cmp(&d("-99.5"), &Bson::Int32(-100)), Greater);

        // And the filter path agrees with the sort path — that agreement is the
        // whole point of having one ordering.
        let stored = d("1.5");
        assert!(cmp_op(Some(&stored), &Bson::Int32(2), Less));
        assert!(!cmp_op(Some(&stored), &Bson::Int32(2), Greater));
        assert!(cmp_op(Some(&stored), &Bson::Int64(1), Greater));
    }

    /// The ordering must stay total and transitive with `Decimal128` in the set.
    /// A `BTreeMap` handed a non-transitive order is silently corrupt, and the
    /// regular indexes are exactly that.
    #[test]
    fn ordering_is_total_with_decimal_in_the_set() {
        let vals: Vec<Bson> = vec![
            Bson::Null,
            Bson::Boolean(true),
            Bson::Int32(-1),
            Bson::Int32(0),
            Bson::Int64(5),
            Bson::Double(5.0),
            Bson::Double(f64::NAN),
            Bson::Decimal128("1.5".parse().unwrap()),
            Bson::Decimal128("5.0".parse().unwrap()),
            Bson::Decimal128("-2.5".parse().unwrap()),
            Bson::String("a".into()),
        ];
        for a in &vals {
            assert_eq!(value_cmp(a, a), std::cmp::Ordering::Equal, "reflexivity {a:?}");
            for b in &vals {
                assert_eq!(
                    value_cmp(a, b).reverse(),
                    value_cmp(b, a),
                    "antisymmetry {a:?} vs {b:?}"
                );
                for c in &vals {
                    if value_cmp(a, b) == std::cmp::Ordering::Less
                        && value_cmp(b, c) == std::cmp::Ordering::Less
                    {
                        assert_eq!(
                            value_cmp(a, c),
                            std::cmp::Ordering::Less,
                            "order not transitive: {a:?} {b:?} {c:?}"
                        );
                    }
                }
            }
        }
        let mut sorted = vals.clone();
        sorted.sort_by(|a, b| value_cmp(a, b));
        for w in sorted.windows(2) {
            assert!(
                value_cmp(&w[0], &w[1]) != std::cmp::Ordering::Greater,
                "sorted output is not ordered: {w:?}"
            );
        }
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

    // ------------------------------------------------------------------
    // MongoDB array semantics (Tier-1 parity work, 2026-12-06)
    // ------------------------------------------------------------------

    #[test]
    fn array_bare_eq_matches_elements_and_whole_value() {
        let doc = doc! { "tags": ["a", "b"] };
        assert!(matches(&doc, &doc! { "tags": "a" }));
        assert!(matches(&doc, &doc! { "tags": "b" }));
        assert!(!matches(&doc, &doc! { "tags": "c" }));
        // Whole-array equality still matches.
        assert!(matches(&doc, &doc! { "tags": ["a", "b"] }));
        // A scalar field is unaffected: it never matches an array operand.
        let s = doc! { "tags": "a" };
        assert!(matches(&s, &doc! { "tags": "a" }));
        assert!(!matches(&s, &doc! { "tags": ["a"] }));
    }

    #[test]
    fn array_ne_negates_element_matching() {
        let doc = doc! { "tags": ["a", "b"] };
        assert!(!matches(&doc, &doc! { "tags": { "$ne": "a" } }));
        assert!(matches(&doc, &doc! { "tags": { "$ne": "c" } }));
    }

    #[test]
    fn array_range_matches_any_element() {
        let doc = doc! { "scores": [1, 10, 20] };
        assert!(matches(&doc, &doc! { "scores": { "$gt": 5 } }));
        assert!(matches(&doc, &doc! { "scores": { "$gte": 20 } }));
        assert!(!matches(&doc, &doc! { "scores": { "$lt": 1 } }));
        assert!(!matches(&doc, &doc! { "scores": { "$gt": 100 } }));
        // A missing field still satisfies no range operator.
        let m = doc! { "other": 1 };
        assert!(!matches(&m, &doc! { "scores": { "$gte": 0 } }));
    }

    #[test]
    fn array_in_nin_all() {
        let doc = doc! { "tags": ["a", "b"] };
        assert!(matches(&doc, &doc! { "tags": { "$in": ["b", "c"] } }));
        assert!(!matches(&doc, &doc! { "tags": { "$nin": ["b"] } }));
        assert!(matches(&doc, &doc! { "tags": { "$all": ["a", "b"] } }));
        assert!(!matches(&doc, &doc! { "tags": { "$all": ["a", "z"] } }));
        // $all operands may be operator expressions.
        assert!(matches(
            &doc,
            &doc! { "tags": { "$all": [{ "$eq": "a" }, { "$ne": "z" }] } }
        ));
        // Missing field: $all and $in never match; $nin matches.
        let m = doc! { "other": 1 };
        assert!(!matches(&m, &doc! { "tags": { "$all": ["a"] } }));
        assert!(!matches(&m, &doc! { "tags": { "$in": ["a"] } }));
        assert!(matches(&m, &doc! { "tags": { "$nin": ["a"] } }));
    }

    #[test]
    fn array_of_documents_subfilter() {
        let doc = doc! {
            "items": [
                doc! { "sku": "x", "q": 1 },
                doc! { "sku": "y", "q": 5 },
            ]
        };
        assert!(matches(&doc, &doc! { "items": { "sku": "y" } }));
        assert!(!matches(&doc, &doc! { "items": { "sku": "z" } }));
        assert!(matches(&doc, &doc! { "items": { "q": { "$gte": 5 } } }));
    }

    #[test]
    fn validate_accepts_all() {
        assert!(validate_filter(&doc! { "tags": { "$all": ["a"] } }).is_ok());
    }

    #[test]
    fn group_by_array_elements() {
        let docs = vec![
            doc! { "tags": ["a", "b"] },
            doc! { "tags": ["a"] },
            doc! { "tags": [] },
            doc! { "other": 1 },
        ];
        let rows = apply_group_agg(
            docs,
            &GroupSpec::Keys(vec![GroupKey {
                field: "tags".into(),
                fallbacks: Vec::new(),
            }]),
            &[AggFunc::Count],
        );
        // a, b, and the Null group from the document missing the field;
        // the empty-array document contributes nothing.
        assert_eq!(rows.len(), 3);
        let count_of = |tag: &str| {
            rows.iter()
                .find(|r| r.get("tags") == Some(&Bson::String(tag.into())))
                .and_then(|r| r.get_i32("count").ok())
        };
        assert_eq!(count_of("a"), Some(2));
        assert_eq!(count_of("b"), Some(1));
        assert!(rows.iter().any(|r| r.get("tags") == Some(&Bson::Null)));
    }

    /// Build a group spec from `(field, fallbacks)` pairs.
    fn keys(spec: &[(&str, &[&str])]) -> Vec<GroupKey> {
        spec.iter()
            .map(|(f, fb)| GroupKey {
                field: (*f).to_string(),
                fallbacks: fb.iter().map(|s| (*s).to_string()).collect(),
            })
            .collect()
    }

    fn count_of(row: &Document) -> i32 {
        row.get_i32("count").expect("count column")
    }

    #[test]
    fn group_all_puts_every_document_in_one_group() {
        let docs = vec![doc! { "a": 1 }, doc! { "a": 2, "b": 3 }];
        let rows = apply_group_agg(docs, &GroupSpec::All, &[AggFunc::Count]);
        assert_eq!(rows.len(), 1);
        assert_eq!(count_of(&rows[0]), 2);
        // No key column: the row carries aggregates only, as $group {_id: null}.
        assert_eq!(rows[0].len(), 1);
    }

    #[test]
    fn group_all_over_no_documents_is_no_row() {
        let rows = apply_group_agg(Vec::new(), &GroupSpec::All, &[AggFunc::Count]);
        assert!(rows.is_empty());
    }

    #[test]
    fn coalesce_key_takes_the_first_present_non_null_field() {
        let docs = vec![
            doc! { "display": "D", "name": "n0" },
            doc! { "name": "N" },
            doc! { "display": Bson::Null, "name": "N" },
            doc! { "other": 1 },
        ];
        let rows = apply_group_agg(
            docs,
            &GroupSpec::Keys(keys(&[("display", &["name"])])),
            &[AggFunc::Count],
        );
        // D, N (twice: missing display and null display), and Null.
        assert_eq!(rows.len(), 3);
        let by_value = |v: Option<Bson>| {
            rows.iter()
                .find(|r| r.get("display").cloned() == v)
                .map(count_of)
        };
        assert_eq!(by_value(Some(Bson::String("D".into()))), Some(1));
        assert_eq!(by_value(Some(Bson::String("N".into()))), Some(2));
        assert_eq!(by_value(Some(Bson::Null)), Some(1));
    }

    #[test]
    fn compound_group_carries_each_field_separately() {
        let docs = vec![
            doc! { "date": "d1", "event": "search", "v": 1 },
            doc! { "date": "d1", "event": "search", "v": 2 },
            doc! { "date": "d1", "event": "access", "v": 4 },
        ];
        let rows = apply_group_agg(
            docs,
            &GroupSpec::Keys(keys(&[("date", &[]), ("event", &[])])),
            &[AggFunc::Sum("v".into()), AggFunc::Count],
        );
        assert_eq!(rows.len(), 2);
        // Flat columns, never a nested `_id` document.
        assert!(rows.iter().all(|r| !r.contains_key("_id")));
        assert_eq!(rows[0].get_str("date").unwrap(), "d1");
        assert_eq!(rows[0].get_str("event").unwrap(), "search");
        assert_eq!(rows[0].get_i32("sum_v").unwrap(), 3);
        assert_eq!(count_of(&rows[0]), 2);
        assert_eq!(rows[1].get_str("event").unwrap(), "access");
    }

    #[test]
    fn compound_with_an_array_key_is_a_cartesian_product() {
        let docs = vec![doc! { "day": "d1", "tags": ["a", "b"] }, doc! { "day": "d2", "tags": [] }];
        let rows = apply_group_agg(
            docs,
            &GroupSpec::Keys(keys(&[("day", &[]), ("tags", &[])])),
            &[AggFunc::Count],
        );
        // Two elements of one array; the empty array contributes nothing.
        assert_eq!(rows.len(), 2);
        let pairs: Vec<(String, String)> = rows
            .iter()
            .map(|r| (r.get_str("day").unwrap().to_string(), r.get_str("tags").unwrap().to_string()))
            .collect();
        assert_eq!(pairs, vec![("d1".into(), "a".into()), ("d1".into(), "b".into())]);
    }

    #[test]
    fn cross_product_shapes() {
        // No keys at all is one empty combination (the constant group).
        assert_eq!(cross_product(&[]), vec![Vec::<Bson>::new()]);
        // One empty key list contributes no combinations.
        assert!(cross_product(&[vec![], vec![Bson::Int32(1)]]).is_empty());
        // Two lists multiply, first-seen order.
        let combos = cross_product(&[vec![Bson::Int32(1), Bson::Int32(2)], vec![Bson::String("x".into())]]);
        assert_eq!(combos.len(), 2);
        assert_eq!(combos[0][0], Bson::Int32(1));
        assert_eq!(combos[1][0], Bson::Int32(2));
    }

    #[test]
    fn post_group_comparator_applies_every_key() {
        use std::cmp::Ordering;
        let keys = vec![
            SortKey { field: "sum".into(), desc: true, fallbacks: vec![] },
            SortKey { field: "name".into(), desc: false, fallbacks: vec![] },
        ];
        let a = vec![Some(Bson::Int32(6)), Some(Bson::String("a".into()))];
        let b = vec![Some(Bson::Int32(6)), Some(Bson::String("b".into()))];
        // Tied on the first key, so the tie-break decides.
        assert_eq!(compare_by_keys(&a, &b, &keys), Ordering::Less);
        let c = vec![Some(Bson::Int32(7)), Some(Bson::String("z".into()))];
        assert_eq!(compare_by_keys(&a, &c, &keys), Ordering::Greater);
    }

    #[test]
    fn post_group_comparator_honours_a_fallback_chain() {
        use std::cmp::Ordering;
        let keys = vec![SortKey {
            field: "absent".into(),
            desc: false,
            fallbacks: vec!["event".into()],
        }];
        let doc_a = doc! { "event": "access" };
        let doc_b = doc! { "event": "search" };
        assert_eq!(doc_sort_value(&doc_a, &keys[0]), Some(Bson::String("access".into())));
        let a = vec![doc_sort_value(&doc_a, &keys[0])];
        let b = vec![doc_sort_value(&doc_b, &keys[0])];
        assert_eq!(compare_by_keys(&a, &b, &keys), Ordering::Less);
    }
}
