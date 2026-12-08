//! PyO3 native binding for MooFile.
//!
//! Compiles to `_native.so` and is loaded by `moofile/__init__.py`
//! as a transparent drop-in for the pure-Python `Collection`.

use std::collections::HashMap;

use bson::Document;
use moofile_core::{Collection as RustCollection, UpdateSpec};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

// ---------------------------------------------------------------------------
// Helpers: PyObject ↔ Bson
// ---------------------------------------------------------------------------

/// Cached handle to pymongo's BSON module.
static BSON_MODULE: pyo3::sync::GILOnceCell<PyObject> = pyo3::sync::GILOnceCell::new();

/// Encode a Python document with pymongo, then decode it with Rust BSON.
///
/// PyO3 exact-type fast paths are useful for ordinary JSON-shaped documents,
/// but pymongo owns the complete Python BSON type surface (datetime, Binary,
/// ObjectId, Code, Decimal128, and more). This path preserves those types and
/// gives the native and pure-Python implementations the same acceptance rules.
fn py_document_via_pymongo(dict: &Bound<PyDict>) -> PyResult<Document> {
    let py = dict.py();
    let module = BSON_MODULE
        .get_or_try_init(py, || py.import("bson").map(|m| m.unbind().into_any()))?
        .bind(py);
    let encoded = module.call_method1("encode", (dict,))?;
    let bytes: Vec<u8> = encoded.extract()?;
    bson::from_slice(&bytes).map_err(|e| {
        PyErr::new::<pyo3::exceptions::PyTypeError, _>(format!(
            "could not decode document as BSON: {e}"
        ))
    })
}

/// Encode a BSON document to raw bytes for Python-side decoding (item #6).
/// Returning raw bytes avoids the slow recursive PyDict building in bson_to_py
/// and the lossy _ => val.to_string() fallback.
/// Encode a document for return to Python.
///
/// This used to be `unwrap_or_default()`, which handed back an empty buffer on
/// an encode failure — the adapter then decoded it and raised pymongo's
/// "not enough data for a BSON document", naming neither the document nor the
/// real cause.  The core now rejects unencodable documents on the way in, so
/// this should be unreachable; if it ever is reached, say so.
fn doc_to_bson_bytes(doc: &Document, py: Python<'_>) -> PyResult<PyObject> {
    match bson::to_vec(doc) {
        Ok(bytes) => Ok(PyBytes::new(py, &bytes).into()),
        Err(e) => Err(PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "cannot encode result document: {e}"
        ))),
    }
}

/// Build an [`AutoEmbedConfig`] from the Python dict for one source field.
///
/// The accepted keys are exactly those the C ABI parses out of `config_json`
/// (`bindings/c/src/lib.rs`), so an `auto_embed` block is portable verbatim
/// between Python and every other binding. Unknown keys are rejected rather
/// than ignored: a typo like `precison` would otherwise silently leave the
/// vectors at f32 and quadruple the stored size.
fn py_auto_embed_config(
    source_field: &str,
    cfg: &Bound<PyDict>,
) -> PyResult<moofile_core::AutoEmbedConfig> {
    let err = |msg: String| PyErr::new::<pyo3::exceptions::PyValueError, _>(msg);

    for key in cfg.keys() {
        let key: String = key.extract()?;
        if !matches!(
            key.as_str(),
            "model" | "target" | "dims" | "precision" | "normalize" | "query_prefix" | "doc_prefix" | "max_length"
                | "batch_size" | "max_batch_tokens"
        ) {
            return Err(err(format!(
                "auto_embed['{source_field}']: unknown key '{key}' (expected one of: \
                 model, target, dims, precision, normalize, query_prefix, doc_prefix, \
                 max_length, batch_size, max_batch_tokens)"
            )));
        }
    }

    let mut out = moofile_core::AutoEmbedConfig::default();

    // `model` is optional and defaults to voyage-4-nano — modern configs omit
    // it entirely.  It is only honoured when it names the built-in model (or a
    // local directory); anything else is rejected at model-resolution time so
    // an old config can't silently swap models.
    if let Some(v) = cfg.get_item("model")? {
        out.model = v.extract()?;
    }
    if let Some(v) = cfg.get_item("target")? {
        out.target_field = v.extract()?;
    }
    if let Some(v) = cfg.get_item("dims")? {
        out.dims = v.extract()?;
    }
    if let Some(v) = cfg.get_item("max_length")? {
        out.max_length = v.extract()?;
    }
    // Both batching knobs bound peak memory during embedding; see
    // AutoEmbedConfig::max_batch_tokens.  They were previously reachable only
    // from Rust, which left Python callers with no way to cap a re-embed.
    if let Some(v) = cfg.get_item("batch_size")? {
        out.batch_size = v.extract()?;
    }
    if let Some(v) = cfg.get_item("max_batch_tokens")? {
        out.max_batch_tokens = v.extract()?;
    }
    if let Some(v) = cfg.get_item("precision")? {
        let p: String = v.extract()?;
        out.precision = match p.as_str() {
            "f32" => moofile_core::EmbeddingPrecision::F32,
            "int8" => moofile_core::EmbeddingPrecision::Int8,
            "uint8" => moofile_core::EmbeddingPrecision::Uint8,
            "binary" => moofile_core::EmbeddingPrecision::Binary,
            other => {
                return Err(err(format!(
                    "auto_embed['{source_field}']: unknown precision '{other}' \
                     (expected 'f32', 'int8', 'uint8' or 'binary')"
                )))
            }
        };
    }
    if let Some(v) = cfg.get_item("normalize")? {
        out.normalize = v.extract()?;
    }
    if let Some(v) = cfg.get_item("query_prefix")? {
        out.query_prefix = v.extract()?;
    }
    if let Some(v) = cfg.get_item("doc_prefix")? {
        out.doc_prefix = v.extract()?;
    }

    Ok(out)
}

// ---------------------------------------------------------------------------
// NativeCollection
// ---------------------------------------------------------------------------

#[pyclass(name = "NativeCollection")]
struct NativeCollection {
    inner: RustCollection,
}

#[pymethods]
impl NativeCollection {
    #[new]
    #[pyo3(signature = (path, indexes=None, vector_indexes=None, text_indexes=None, readonly=false, durability="os", auto_embed=None, model_cache_dir=None, repair=false))]
    fn new(
        path: String,
        indexes: Option<Vec<String>>,
        vector_indexes: Option<HashMap<String, usize>>,
        text_indexes: Option<Vec<String>>,
        readonly: bool,
        durability: &str,
        auto_embed: Option<&Bound<PyDict>>,
        model_cache_dir: Option<String>,
        repair: bool,
    ) -> PyResult<Self> {
        let dur = match durability {
            "none" => moofile_core::Durability::None,
            "os" => moofile_core::Durability::Os,
            "fsync" => moofile_core::Durability::Fsync,
            other => return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                format!("invalid durability '{}': must be 'none', 'os', or 'fsync'", other),
            )),
        };
        let mut builder = RustCollection::builder(&path).durability(dur);
        if let Some(idxs) = &indexes {
            let refs: Vec<&str> = idxs.iter().map(|s| s.as_str()).collect();
            builder = builder.indexes(&refs);
        }
        if let Some(vi) = &vector_indexes {
            for (field, dim) in vi {
                builder = builder.vector_index(field, *dim);
            }
        }
        if let Some(ti) = &text_indexes {
            for field in ti {
                builder = builder.text_index(field.as_str());
            }
        }
        if let Some(ae) = auto_embed {
            for (source_field, cfg) in ae.iter() {
                let source_field: String = source_field.extract()?;
                let cfg = cfg.downcast::<PyDict>().map_err(|_| {
                    PyErr::new::<pyo3::exceptions::PyTypeError, _>(format!(
                        "auto_embed['{source_field}']: config must be a dict"
                    ))
                })?;
                builder =
                    builder.auto_embed(source_field.as_str(), py_auto_embed_config(&source_field, cfg)?);
            }
        }
        if let Some(dir) = model_cache_dir {
            builder = builder.model_cache_dir(dir);
        }
        if readonly {
            builder = builder.readonly();
        }
        if repair {
            builder = builder.repair();
        }
        let inner = builder
            .open()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;
        Ok(Self { inner })
    }

    // --- Bulk operations (fast paths that avoid per-doc round-trips) ---

    /// Insert many documents in a single Rust loop — much faster than
    /// calling `insert()` N times from Python.
    /// Returns a list of raw BSON bytes for Python-side decoding.
    fn insert_many(&self, py: Python<'_>, docs: &Bound<PyList>) -> PyResult<PyObject> {
        let mut rust_docs = Vec::with_capacity(docs.len());
        for item in docs.iter() {
            let dict = item.downcast::<PyDict>()?;
            rust_docs.push(py_document_via_pymongo(dict)?);
        }
        let results = self.inner.insert_many(rust_docs).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyValueError, _>(e.to_string())
        })?;
        let encoded = results
            .iter()
            .map(|d| doc_to_bson_bytes(d, py))
            .collect::<PyResult<Vec<_>>>()?;
        let list = PyList::new(py, encoded);
        Ok(list.unwrap().into())
    }

    /// Find all matching documents and return as a Python list of dicts.
    /// Single PyO3 round-trip, no per-doc conversion overhead in Python.
    fn find(&self, py: Python<'_>, filter: Option<&Bound<PyDict>>) -> PyResult<PyObject> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        let results = self
            .inner
            .find(f)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?
            .to_list()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;
        let encoded = results
            .iter()
            .map(|d| doc_to_bson_bytes(d, py))
            .collect::<PyResult<Vec<_>>>()?;
        let list = PyList::new(py, encoded);
        Ok(list.unwrap().into())
    }

    // --- Single-document ops ---

    /// Returns raw BSON bytes; the adapter decodes with pymongo's C decoder.
    /// Building a PyDict here went through `bson_to_py`, which stringified
    /// every type it did not know (datetime, Binary, ObjectId, ...).
    fn insert(&self, py: Python<'_>, doc: &Bound<PyDict>) -> PyResult<PyObject> {
        let d = py_document_via_pymongo(doc)?;
        let result = self.inner.insert(d).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyValueError, _>(e.to_string())
        })?;
        doc_to_bson_bytes(&result, py)
    }

    fn find_one(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<PyDict>>,
    ) -> PyResult<PyObject> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        let result = self.inner.find_one(f).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })?;
        match result {
            Some(doc) => doc_to_bson_bytes(&doc, py),
            None => Ok(py.None()),
        }
    }

    // --- Raw BSON passthrough (item #6) ---
    // Returns raw BSON bytes for Python-side decoding with pymongo's C decoder.
    // This avoids the slow recursive PyDict building in bson_to_py and fixes
    // the lossy _ => val.to_string() fallback that mangles datetimes, binary,
    // ObjectIds, etc.

    /// Find all matching documents and return as a list of raw BSON bytes.
    ///
    /// Every stage — group/agg, sort, skip, limit — runs in the core, before
    /// any document is decoded or crosses the boundary.  Doing them in Python
    /// afterwards made `find(range).limit(10)` cost as much as returning every
    /// match, and gave the Python binding different sort and aggregation
    /// semantics from every other binding.
    ///
    /// `aggs` is a list of `(func, field)` pairs, `field` being `None` for
    /// `count` — the same names `moofile_find_query` accepts.  `group` is a
    /// list of `(field, fallbacks)` keys; an empty list is the constant group
    /// (`$group: {_id: null}`), and `None` means no grouping at all — the two
    /// cannot be spelled the same way, because `None` already means "this
    /// query is not grouped" to every count/fast path.
    #[pyo3(signature = (filter, skip=0, limit=None, sort=None, group=None, aggs=None))]
    #[allow(clippy::too_many_arguments)]
    fn find_raw(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<PyDict>>,
        skip: usize,
        limit: Option<usize>,
        sort: Option<Vec<(String, bool, Vec<String>)>>,
        group: Option<Vec<(String, Vec<String>)>>,
        aggs: Option<Vec<(String, Option<String>)>>,
    ) -> PyResult<PyObject> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        let mut query = self
            .inner
            .find(f)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?
            .skip(skip);
        if let Some(n) = limit {
            query = query.limit(n);
        }
        // Each sort key is `(field, descending, fallbacks)`; the adapter
        // normalises every sort() call into this shape, so a single-key
        // sort is a one-element list.
        if let Some(keys) = sort {
            query = query.sort_multi(keys);
        }
        if let Some(keys) = group {
            let funcs = aggs
                .unwrap_or_default()
                .into_iter()
                .map(|(func, field)| {
                    let field = || {
                        field.clone().ok_or_else(|| {
                            PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
                                "aggregation '{func}' needs a field"
                            ))
                        })
                    };
                    Ok(match func.as_str() {
                        "count" => moofile_core::AggFunc::Count,
                        "sum" => moofile_core::AggFunc::Sum(field()?),
                        "mean" => moofile_core::AggFunc::Mean(field()?),
                        "min" => moofile_core::AggFunc::Min(field()?),
                        "max" => moofile_core::AggFunc::Max(field()?),
                        "collect" => moofile_core::AggFunc::Collect(field()?),
                        "first" => moofile_core::AggFunc::First(field()?),
                        "last" => moofile_core::AggFunc::Last(field()?),
                        other => {
                            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                                format!("unknown aggregation '{other}'"),
                            ))
                        }
                    })
                })
                .collect::<PyResult<Vec<_>>>()?;
            query = if keys.is_empty() {
                query.group_all()
            } else {
                query.group_multi(keys)
            }
            .agg(funcs);
        }
        let results = query
            .to_list()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;
        let encoded = results
            .iter()
            .map(|d| doc_to_bson_bytes(d, py))
            .collect::<PyResult<Vec<_>>>()?;
        let list = PyList::new(py, encoded);
        Ok(list.unwrap().into())
    }

    /// Find one matching document and return as raw BSON bytes (or None).
    fn find_one_raw(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<PyDict>>,
    ) -> PyResult<PyObject> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        let result = self.inner.find_one(f).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })?;
        match result {
            Some(doc) => doc_to_bson_bytes(&doc, py),
            None => Ok(py.None()),
        }
    }

    fn count(&self, filter: Option<&Bound<PyDict>>) -> PyResult<usize> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        self.inner.count(f).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    #[pyo3(signature = (where_clause, set=None, unset=None, inc=None, push=None, add_to_set=None, pull=None, upsert=false))]
    fn update_one(
        &self,
        where_clause: &Bound<PyDict>,
        set: Option<&Bound<PyDict>>,
        unset: Option<Vec<String>>,
        inc: Option<&Bound<PyDict>>,
        push: Option<&Bound<PyDict>>,
        add_to_set: Option<&Bound<PyDict>>,
        pull: Option<&Bound<PyDict>>,
        upsert: bool,
    ) -> PyResult<bool> {
        let w = py_document_via_pymongo(where_clause)?;
        let s = set.map(|d| py_document_via_pymongo(d)).transpose()?;
        let i = inc.map(|d| py_document_via_pymongo(d)).transpose()?;
        let p = push.map(|d| py_document_via_pymongo(d)).transpose()?;
        let a = add_to_set.map(|d| py_document_via_pymongo(d)).transpose()?;
        let pl = pull.map(|d| py_document_via_pymongo(d)).transpose()?;
        let spec = UpdateSpec {
            set: s.as_ref(),
            unset: unset.as_ref(),
            inc: i.as_ref(),
            push: p.as_ref(),
            add_to_set: a.as_ref(),
            pull: pl.as_ref(),
            upsert,
        };
        self.inner.update_one_spec(w, &spec).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    #[pyo3(signature = (where_clause, set=None, unset=None, inc=None, push=None, add_to_set=None, pull=None, upsert=false))]
    fn update_many(
        &self,
        where_clause: &Bound<PyDict>,
        set: Option<&Bound<PyDict>>,
        unset: Option<Vec<String>>,
        inc: Option<&Bound<PyDict>>,
        push: Option<&Bound<PyDict>>,
        add_to_set: Option<&Bound<PyDict>>,
        pull: Option<&Bound<PyDict>>,
        upsert: bool,
    ) -> PyResult<usize> {
        let w = py_document_via_pymongo(where_clause)?;
        let s = set.map(|d| py_document_via_pymongo(d)).transpose()?;
        let i = inc.map(|d| py_document_via_pymongo(d)).transpose()?;
        let p = push.map(|d| py_document_via_pymongo(d)).transpose()?;
        let a = add_to_set.map(|d| py_document_via_pymongo(d)).transpose()?;
        let pl = pull.map(|d| py_document_via_pymongo(d)).transpose()?;
        let spec = UpdateSpec {
            set: s.as_ref(),
            unset: unset.as_ref(),
            inc: i.as_ref(),
            push: p.as_ref(),
            add_to_set: a.as_ref(),
            pull: pl.as_ref(),
            upsert,
        };
        self.inner.update_many_spec(w, &spec).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    fn replace_one(
        &self,
        where_clause: &Bound<PyDict>,
        replacement: &Bound<PyDict>,
    ) -> PyResult<bool> {
        let w = py_document_via_pymongo(where_clause)?;
        let r = py_document_via_pymongo(replacement)?;
        self.inner.replace_one(w, r).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    fn delete_one(&self, where_clause: &Bound<PyDict>) -> PyResult<bool> {
        let w = py_document_via_pymongo(where_clause)?;
        self.inner.delete_one(w).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    fn delete_many(&self, where_clause: &Bound<PyDict>) -> PyResult<usize> {
        let w = py_document_via_pymongo(where_clause)?;
        self.inner.delete_many(w).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    /// Vector similarity search — returns list of (raw_bson_bytes, score) tuples.
    #[pyo3(signature = (filter, field, query_vector, limit=10))]
    fn vector_search_raw(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<PyDict>>,
        field: &str,
        query_vector: Vec<f32>,
        limit: usize,
    ) -> PyResult<PyObject> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        let results = self
            .inner
            .find(f)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?
            .vector_search(field, query_vector, limit)
            .to_list()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;

        let encoded = results
            .iter()
            .map(|(doc, score)| {
                let bytes = doc_to_bson_bytes(doc, py)?;
                Ok((bytes, *score as f64).to_object(py))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let list = PyList::new(py, encoded);
        Ok(list.unwrap().into())
    }

    /// BM25 text search — returns list of (raw_bson_bytes, score) tuples.
    #[pyo3(signature = (filter, field, query, limit=10))]
    fn text_search_raw(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<PyDict>>,
        field: &str,
        query: &str,
        limit: usize,
    ) -> PyResult<PyObject> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        let results = self
            .inner
            .find(f)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?
            .text_search(field, query, limit)
            .to_list()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;

        let encoded = results
            .iter()
            .map(|(doc, score)| {
                let bytes = doc_to_bson_bytes(doc, py)?;
                Ok((bytes, *score as f64).to_object(py))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let list = PyList::new(py, encoded);
        Ok(list.unwrap().into())
    }

    /// Semantic search — auto-embeds `query_text` with the model configured
    /// for `source_field`, then runs a vector search.  Returns a list of
    /// (raw_bson_bytes, score) tuples.
    #[pyo3(signature = (filter, source_field, query_text, limit=10))]
    fn semantic_search_raw(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<PyDict>>,
        source_field: &str,
        query_text: &str,
        limit: usize,
    ) -> PyResult<PyObject> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        let results = self
            .inner
            .find(f)
            .and_then(|q| q.semantic(source_field, query_text, limit))
            .and_then(|vq| vq.to_list())
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;

        let encoded = results
            .iter()
            .map(|(doc, score)| {
                let bytes = doc_to_bson_bytes(doc, py)?;
                Ok((bytes, *score as f64).to_object(py))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let list = PyList::new(py, encoded);
        Ok(list.unwrap().into())
    }

    /// Hybrid search (RRF) — returns list of (raw_bson_bytes, score) tuples.
    #[pyo3(signature = (filter, text_field, vector_field, query_text, query_vector, limit=10))]
    fn hybrid_search_raw(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<PyDict>>,
        text_field: &str,
        vector_field: &str,
        query_text: &str,
        query_vector: Vec<f32>,
        limit: usize,
    ) -> PyResult<PyObject> {
        let f = match filter {
            Some(d) => py_document_via_pymongo(d)?,
            None => Document::new(),
        };
        let results = self
            .inner
            .find(f)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?
            .hybrid_search(text_field, vector_field, query_text, Some(query_vector), limit)
            .to_list()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;

        let encoded = results
            .iter()
            .map(|(doc, score)| {
                let bytes = doc_to_bson_bytes(doc, py)?;
                Ok((bytes, *score as f64).to_object(py))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let list = PyList::new(py, encoded);
        Ok(list.unwrap().into())
    }

    // --- Batch writes ---

    /// Begin a batch write context.  All subsequent writes are buffered
    /// until `batch_commit` is called.
    fn batch_begin(&self) -> PyResult<()> {
        self.inner.batch_begin().map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    /// Commit the active batch: append all buffered records in a single
    /// write and apply all index mutations.
    fn batch_commit(&self) -> PyResult<()> {
        self.inner.batch_commit().map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    /// Rollback the active batch: discard all buffered operations.
    fn batch_rollback(&self) -> PyResult<()> {
        self.inner.batch_rollback().map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    /// Return index configuration for compatibility shims.
    /// Whether the index came from the `.cache` snapshot rather than a scan.
    /// Diagnostic only — see `Collection::loaded_from_cache`.
    fn loaded_from_cache(&self) -> bool {
        self.inner.loaded_from_cache()
    }

    fn index_config(&self) -> PyResult<(Vec<String>, HashMap<String, usize>, Vec<String>)> {
        // Read the meta file to get the configured indexes.
        // This is a simplified approach — the Rust core doesn't expose
        // the IndexManager's field lists directly.
        let path = self.inner.path();
        let meta_path = path.with_extension("bson.meta");
        if let Ok(raw) = std::fs::read_to_string(&meta_path) {
            if let Ok(meta) = serde_json::from_str::<serde_json::Value>(&raw) {
                let indexes: Vec<String> = meta["indexes"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                let vector_indexes: HashMap<String, usize> = meta["vector_indexes"]
                    .as_object()
                    .map(|m| {
                        m.iter()
                            .filter_map(|(k, v)| v.as_u64().map(|d| (k.clone(), d as usize)))
                            .collect()
                    })
                    .unwrap_or_default();
                let text_indexes: Vec<String> = meta["text_indexes"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                return Ok((indexes, vector_indexes, text_indexes));
            }
        }
        Ok((Vec::new(), HashMap::new(), Vec::new()))
    }

    fn stats(&self) -> PyResult<HashMap<String, f64>> {
        let s = self.inner.stats().map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })?;
        let mut map = HashMap::new();
        map.insert("documents".into(), s.documents as f64);
        map.insert("dead_records".into(), s.dead_records as f64);
        map.insert("file_size_bytes".into(), s.file_size_bytes as f64);
        map.insert("dead_ratio".into(), s.dead_ratio);
        Ok(map)
    }

    /// Re-embed every document carrying `source_field`, rewriting its
    /// configured vector field at the model's current width.
    fn reembed(&self, source_field: &str) -> PyResult<usize> {
        self.inner.reembed(source_field).map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    fn compact(&self) -> PyResult<()> {
        self.inner.compact().map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    fn sync(&self) -> PyResult<()> {
        self.inner.sync().map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    fn save_cache(&self) -> PyResult<()> {
        self.inner.save_cache().map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    fn close(&self) -> PyResult<()> {
        self.inner.close().map_err(|e| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string())
        })
    }

    fn __repr__(&self) -> String {
        "NativeCollection(...)".into()
    }
}

// ---------------------------------------------------------------------------
// Module
// ---------------------------------------------------------------------------

/// Salvage a damaged data file without opening it.
///
/// Returns `(records_kept, bytes_kept, bytes_dropped, rewritten, gaps)` where
/// `gaps` is a list of `(offset, length, to_end_of_file)`.  The adapter turns
/// that into the same `RepairReport` the pure-Python backend returns — this
/// stays a plain tuple so the two backends share one Python-side type rather
/// than each defining their own.
#[pyfunction]
fn repair(path: String) -> PyResult<(u64, u64, u64, bool, Vec<(u64, u64, bool)>)> {
    let report = RustCollection::repair(&path)
        .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;
    let gaps = report
        .gaps
        .iter()
        .map(|g| (g.offset, g.length, g.to_end_of_file))
        .collect();
    Ok((
        report.records_kept,
        report.bytes_kept,
        report.bytes_dropped,
        report.rewritten,
        gaps,
    ))
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeCollection>()?;
    m.add_function(wrap_pyfunction!(repair, m)?)?;
    Ok(())
}
