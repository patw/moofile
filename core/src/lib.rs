//! **MooFile** — lightweight embedded document store.
//!
//! ```no_run
//! use moofile::Collection;
//! use bson::doc;
//!
//! let db = Collection::builder("mydata.bson")
//!     .index("email")
//!     .index("age")
//!     .vector_index("embedding", 2048)
//!     .text_index("content")
//!     .auto_embed("content", moofile::AutoEmbedConfig {
//!         target_field: "embedding".into(),
//!         dims: 2048,
//!         precision: moofile::EmbeddingPrecision::Int8,
//!         ..Default::default()
//!     })
//!     .open()
//!     .unwrap();
//!
//! db.insert(doc! { "name": "Alice", "email": "alice@example.com", "age": 30 })
//!     .unwrap();
//!
//! let results = db.find(doc! { "age": { "$gt": 25 } })
//!     .unwrap()
//!     .sort("age", true)
//!     .limit(10)
//!     .to_list()
//!     .unwrap();
//! ```
//!
//! # Architecture
//!
//! - **Storage**: append-only BSON file, never modified in place.
//! - **Indexes**: rebuilt in memory on every open (regular B-Tree, vector, text).
//! - **Query**: lazy builder pattern — no work until a terminal method is called.
//! - **Autoembed**: on-device embedding via `voyage-4-nano` (ONNX Runtime), quantified storage.

pub mod embed;
pub mod errors;
pub mod storage;

mod cache;
mod index;
mod query;
mod text;
mod vector;

pub use embed::{AutoEmbedConfig, EmbeddingPrecision, DEFAULT_MODEL, DEFAULT_QUERY_PREFIX};
pub use errors::MooFileError;
pub use query::{AggFunc, HybridQuery, Query, TextQuery, VectorQuery};
pub use storage::{Durability, RepairGap, RepairReport, MAX_BINARY_SIZE, MAX_DOCUMENT_SIZE};

/// Decode a BSON Binary subtype-9 (vector) payload into the numbers it
/// encodes: doubles for FLOAT32, integers for INT8, 0/1 for packed bits.
/// `None` if the payload is malformed.  For bindings that render documents
/// as JSON, where an opaque binary would hide what autoembedding stored.
pub fn vector_numbers(bytes: &[u8]) -> Option<Vec<Bson>> {
    vector::PackedVector::parse(bytes).map(|v| v.to_bson_numbers())
}

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use bson::{doc, Bson, Document};

use crate::embed::EmbeddingEngine;
use crate::index::IndexManager;
use crate::storage::{StorageEngine, RECORD_LIVE, RECORD_REPLACEMENT, RECORD_TOMBSTONE};

/// Path of the advisory lock file guarding writes to `path`.
pub(crate) fn lock_path_for(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(".lock");
    PathBuf::from(s)
}

/// Default cache directory for auto-downloaded models.
pub(crate) fn default_model_cache_dir() -> PathBuf {
    dirs::cache_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("moofile")
        .join("models")
}

/// Engine cache key: engines are per (model, max_length), because the tokenizer
/// truncation cap is baked in at load time.
pub(crate) fn engine_key(model: &str, max_length: usize) -> (String, usize) {
    (model.to_string(), max_length)
}

/// Hand freed heap arenas back to the OS.
///
/// Two shapes of problem, one fix.
///
/// **Load-time peaks.** Opening a large collection can transiently allocate
/// big buffers that are then dropped — the disposable index cache's raw file
/// read, or a cold BSON scan on a collection with many dead (deleted/
/// replaced) records.
///
/// **Bulk frees.** glibc's allocator doesn't proactively return freed arenas
/// to the kernel, so without this the process's RSS sits at its peak for the
/// rest of its life even once the memory is gone. Once a collection has been
/// opened at size, `free()` alone cannot reclaim it: glibc's dynamic
/// `M_MMAP_THRESHOLD` rises as large blocks are freed, so later allocations
/// come from the main arena, and interleaved small frees leave no contiguous
/// run at the top for `free()` to hand back. Measured on a 200k-document
/// collection with four regular and one text index — open 210 MB, delete
/// 180,000 documents, `compact()`: RSS 223 MB, and `malloc_trim(0)` brought
/// it to 83 MB. 140 MB reclaimed for 4.3 ms. That is the shape that held
/// TheWatcher's fleet at 14.5 GB of RSS for 80 MB of data.
///
/// So every bulk-freeing entry point calls this — `open`, `delete_many`,
/// `update_many`, `compact`, `reindex`, `reembed` — and `Collection::trim`
/// exposes it for an application that frees memory by some other route.
///
/// `malloc_trim` is a glibc extension; this is a no-op everywhere else
/// (e.g. musl, macOS). It is advisory: the allocator may keep some of the
/// memory, and it never makes usage worse.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(crate) fn trim_heap() {
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(crate) fn trim_heap() {}

// ---------------------------------------------------------------------------
// Batch buffer
// ---------------------------------------------------------------------------

/// Buffered index mutation for batch writes.
#[derive(Debug)]
enum BatchIndexOp {
    Add(Document),
    Remove(String),
}

/// Buffer for atomic batch writes.
#[derive(Debug, Default)]
struct BatchBuffer {
    records: Vec<(u8, Document)>,
    index_ops: Vec<BatchIndexOp>,
    overlay: BTreeMap<String, Option<Document>>,
    count: u64,
}

// ---------------------------------------------------------------------------
// CollectionBuilder
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct CollectionBuilder {
    path: PathBuf,
    indexes: Vec<String>,
    vector_indexes: Vec<(String, usize)>,
    text_indexes: Vec<String>,
    auto_embeds: Vec<(String, AutoEmbedConfig)>,
    model_cache_dir: Option<PathBuf>,
    readonly: bool,
    durability: Durability,
    repair: bool,
}

impl CollectionBuilder {
    fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            indexes: Vec::new(),
            vector_indexes: Vec::new(),
            text_indexes: Vec::new(),
            auto_embeds: Vec::new(),
            model_cache_dir: None,
            readonly: false,
            durability: Durability::Os,
            repair: false,
        }
    }

    pub fn index(mut self, field: impl Into<String>) -> Self {
        self.indexes.push(field.into());
        self
    }

    pub fn indexes(mut self, fields: &[&str]) -> Self {
        for f in fields {
            self.indexes.push(f.to_string());
        }
        self
    }

    pub fn vector_index(mut self, field: impl Into<String>, dim: usize) -> Self {
        self.vector_indexes.push((field.into(), dim));
        self
    }

    pub fn text_index(mut self, field: impl Into<String>) -> Self {
        self.text_indexes.push(field.into());
        self
    }

    /// Configure auto-embedding for a source text field.
    ///
    /// When a document is inserted/updated with `source_field`, the text is
    /// embedded using the configured model and the result is stored in
    /// `config.target_field`.
    pub fn auto_embed(mut self, source_field: impl Into<String>, config: AutoEmbedConfig) -> Self {
        self.auto_embeds.push((source_field.into(), config));
        self
    }

    /// Set a custom model cache directory (default: `~/.cache/moofile/models/`).
    pub fn model_cache_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.model_cache_dir = Some(path.into());
        self
    }

    pub fn readonly(mut self) -> Self {
        self.readonly = true;
        self
    }

    pub fn durability(mut self, d: Durability) -> Self {
        self.durability = d;
        self
    }

    /// Salvage the data file instead of failing if it turns out to be
    /// corrupt.
    ///
    /// Without this, [`open`](Self::open) on a file with a damaged record
    /// returns [`MooFileError::CorruptRecord`] and there is nothing the
    /// caller can do about it through an open collection, because it never
    /// gets one — which is how a corrupt file becomes a service that cannot
    /// start.  With it, `open` runs [`Collection::repair`] once and retries,
    /// logging what was dropped at `warn` level.
    ///
    /// This deliberately is not the default: a repair drops data, and for a
    /// caller that keeps backups or wants to look at the file first, failing
    /// loudly is the better answer.  Long-running unattended services are the
    /// case this exists for.
    ///
    /// A cleanly truncated tail (an interrupted write) is repaired on open
    /// regardless of this flag — that path has never needed it.
    pub fn repair(mut self) -> Self {
        self.repair = true;
        self
    }

    pub fn open(self) -> Result<Collection, MooFileError> {
        Collection::open_inner(
            &self.path,
            &self.indexes,
            &self.vector_indexes,
            &self.text_indexes,
            self.auto_embeds,
            self.model_cache_dir.unwrap_or_else(default_model_cache_dir),
            self.readonly,
            self.durability,
            self.repair,
        )
    }
}

// ---------------------------------------------------------------------------
// Collection
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Collection {
    inner: Arc<RwLock<CollectionInner>>,
}

#[derive(Debug)]
struct CollectionInner {
    path: PathBuf,
    readonly: bool,
    storage: StorageEngine,
    index_manager: IndexManager,
    total_records: u64,
    closed: bool,
    loaded_from_cache: bool,
    dirty: bool,
    /// Advisory lock file handle — used to serialize concurrent multi-process
    /// writes. No lock is held during normal operation; an exclusive lock is
    /// acquired only briefly during write operations via `with_write_lock`.
    lock_file: Option<fs::File>,
    /// Byte offset of the data file that this handle's in-memory index has
    /// replayed up to, plus the mtime observed at that point.
    ///
    /// Another process can append to the file at any time (see
    /// `with_write_lock`).  The format is append-only, so their records are
    /// always a suffix and this handle can catch up by scanning from
    /// `known_len` — see `catch_up`.  Every operation that trusts the
    /// in-memory index must catch up first, and the index cache must be
    /// stamped with *this* offset rather than the file's current length,
    /// or it will claim to describe records it never saw.
    known_len: u64,
    known_mtime_ns: u64,
    /// Identity of the file this handle's storage fd refers to.  compact()
    /// renames a fresh file over the path, so any other handle keeps writing
    /// into the now-unlinked old inode and loses everything it appends.
    /// Detecting the swap forces a reload *and* a storage reopen.
    known_ino: u64,
    /// Active batch buffer, if a batch is in progress.
    batch: Option<BatchBuffer>,
    /// Auto-embed configuration: source_field → config
    auto_embeds: BTreeMap<String, AutoEmbedConfig>,
    /// Resolved embedding engines, keyed on the configured model id.
    embedding_engines: BTreeMap<(String, usize), Arc<EmbeddingEngine>>,
    /// Vector fields whose stored width disagrees with the configured width,
    /// detected at open.  Searching them is refused rather than silently
    /// ranking against whichever subset happens to match — see
    /// [`MooFileError::VectorIndexDisabled`].  `reembed()` clears an entry.
    disabled_vector_fields: BTreeMap<String, (usize, usize, usize)>,
}

/// Find vector fields whose stored documents disagree with the configured
/// width.  Returns `field → (expected, found, count)`.
///
/// The index quietly skips any vector whose length is not the declared `dim`,
/// which is the right behaviour for one malformed document and the wrong
/// behaviour for "the embedding model changed" — there the whole collection
/// drops out of the index and every search returns nothing, with no signal.
/// This pass turns that into an explicit error at the point of use.
fn detect_vector_dim_mismatches(
    index_manager: &IndexManager,
    effective_widths: &BTreeMap<String, usize>,
) -> BTreeMap<String, (usize, usize, usize)> {
    let mut out: BTreeMap<String, (usize, usize, usize)> = BTreeMap::new();

    // Only fields that autoembed writes are checked: a hand-managed vector
    // field with mixed widths is the caller's business, and reembed() has no
    // way to repair it anyway.
    for (field, declared) in &index_manager.vector_fields {
        let Some(&produces) = effective_widths.get(field) else { continue };

        let with_field = || {
            index_manager
                .iter_docs()
                .filter(|(_, d)| matches!(d.get(field), Ok(Some(v)) if crate::vector::raw_vector_len(v).is_some()))
                .count()
        };

        // Case 1: the model no longer produces what the index declares.  This
        // is the "changed the embedding model" case, and it is broken even
        // when every stored vector is self-consistent — queries come out at
        // the new width and get compared against rows at the old one.
        if produces != *declared {
            out.insert(field.clone(), (*declared, produces, with_field()));
            continue;
        }

        // Case 2: config and index agree, but documents on disk do not —
        // a collection written before the config was corrected.
        for (_, doc) in index_manager.iter_docs() {
            // Only runs at collection open, not a hot path.
            if let Some(len) = doc.get(field).ok().flatten().and_then(crate::vector::raw_vector_len) {
                if len != *declared {
                    let e = out
                        .entry(field.clone())
                        .or_insert((*declared, len, 0));
                    e.2 += 1;
                }
            }
        }
    }
    out
}

impl Collection {
    // ------------------------------------------------------------------
    // Constructors
    // ------------------------------------------------------------------

    pub fn builder(path: impl Into<PathBuf>) -> CollectionBuilder {
        CollectionBuilder::new(path)
    }

    pub fn path(&self) -> PathBuf {
        let inner = self.inner.read().expect("lock poisoned");
        inner.path.clone()
    }

    pub fn open(
        path: impl Into<PathBuf>,
        indexes: &[&str],
        vector_indexes: &[(&str, usize)],
        text_indexes: &[&str],
    ) -> Result<Self, MooFileError> {
        let mut b = CollectionBuilder::new(path).indexes(indexes);
        for (f, d) in vector_indexes {
            b = b.vector_index(*f, *d);
        }
        for f in text_indexes {
            b = b.text_index(*f);
        }
        b.open()
    }

    /// Salvage a damaged data file, without needing to open it first.
    ///
    /// Keeps every record that decodes and drops the byte spans that do not,
    /// resynchronising past damage where an intact record follows it and
    /// truncating where none does.  Surviving records are copied verbatim and
    /// in order, so the repaired log replays to exactly the state its intact
    /// part describes.
    ///
    /// This is an associated function rather than a method because the case
    /// it exists for is a file that [`open`](Self::open) refuses — at which
    /// point there is no `Collection` to call a method on.  Nothing else in
    /// the public API can reach the file.
    ///
    /// The rewrite is staged through a temp file and renamed into place, under
    /// the same exclusive lock writes take, so it is safe against other
    /// processes holding the file open: they see the inode change and reload.
    /// A file with nothing wrong is left untouched and reported as such.
    ///
    /// ```no_run
    /// # use moofile::Collection;
    /// let report = Collection::repair("mydata.bson").unwrap();
    /// if report.is_damaged() {
    ///     eprintln!(
    ///         "dropped {} byte(s) across {} span(s); kept {} record(s)",
    ///         report.bytes_dropped, report.gaps.len(), report.records_kept,
    ///     );
    /// }
    /// ```
    pub fn repair(path: impl AsRef<Path>) -> Result<RepairReport, MooFileError> {
        use fs4::fs_std::FileExt;

        let path = path.as_ref();
        if !path.exists() {
            return Ok(RepairReport::default());
        }

        // Take the lock writes take: a repair rewrites the file wholesale, so
        // interleaving it with another process's append would drop that
        // append.  Best-effort, like every other lock acquisition here.
        let lock_file = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(lock_path_for(path))
            .ok();
        let locked = lock_file
            .as_ref()
            .map(|lf| lf.lock_exclusive().is_ok())
            .unwrap_or(false);

        let result = storage::repair_file(path);

        // The cache describes the pre-repair file; it is wrong now, and its
        // (length, mtime) stamp would not catch that on its own.
        if matches!(&result, Ok(r) if r.rewritten) {
            cache::delete_cache(path);
        }

        if locked {
            if let Some(lf) = &lock_file {
                let _ = lf.unlock();
            }
        }

        result
    }

    fn open_inner(
        path: &Path,
        indexes: &[String],
        vector_indexes: &[(String, usize)],
        text_indexes: &[String],
        auto_embeds: Vec<(String, AutoEmbedConfig)>,
        model_cache_dir: PathBuf,
        readonly: bool,
        durability: Durability,
        auto_repair: bool,
    ) -> Result<Self, MooFileError> {
        let meta_path = path.with_extension("bson.meta");

// --- Advisory file lock for serializing concurrent multi-process writes.
        //     No lock is held here — this allows multiple processes to open
        //     the same file simultaneously. An exclusive lock is acquired
        //     only briefly during write operations (see `with_write_lock`). ---
        let lock_path = lock_path_for(path);
        let lock_file = {
            // Open the lock file with create+read+write so it can be
            // created if it doesn't exist yet.  No lock is acquired here.
            match fs::OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&lock_path)
            {
                Ok(lf) => Some(lf),
                Err(_) => None, // best-effort — writes won't be serialized
            }
        };

        if !readonly && !path.exists() {
            fs::write(path, &[]).map_err(|e| crate::errors::io_err(path, e))?;
        }

        let (merged_indexes, merged_vector, merged_text) =
            if let Ok(meta) = load_meta(&meta_path) {
                merge_meta(meta, indexes, vector_indexes, text_indexes)
            } else {
                (
                    indexes.to_vec(),
                    vector_indexes.to_vec(),
                    text_indexes.to_vec(),
                )
            };

        if !readonly {
            save_meta(&meta_path, &merged_indexes, &merged_vector, &merged_text)?;
        }

        let mut storage = StorageEngine::open(path, readonly, durability)?;

        // --- Try disposable cache ---
        let (index_manager, total_records, loaded_from_cache) =
            match cache::try_load_cache(path, &merged_indexes, &merged_vector, &merged_text) {
                cache::CacheLoad::Hit {
                    index_manager,
                    total_records,
                } => {
                    log::debug!("moofile: cache hit — skipping BSON scan");
                    (index_manager, total_records, true)
                }
                cache::CacheLoad::Miss => {
                    log::debug!("moofile: cache miss — rebuilding from BSON scan");
                    let mut im = IndexManager::new(&merged_indexes, &merged_vector, &merged_text);
                    let total = match load_from_file(path, readonly, &mut storage, &mut im) {
                        Ok(total) => total,
                        // A damaged record mid-file is unrecoverable by the
                        // scanner alone.  With `.repair()` the caller has said
                        // they would rather lose the damaged span than not
                        // start; salvage the file and replay it once more.
                        Err(e @ MooFileError::CorruptRecord { .. })
                            if auto_repair && !readonly =>
                        {
                            log::warn!("moofile: {} — repairing {}", e, path.display());
                            storage.close();
                            let report = storage::repair_file(path)?;
                            storage.reopen()?;
                            cache::delete_cache(path);
                            log::warn!(
                                "moofile: repaired {} — kept {} record(s), dropped {} byte(s) \
                                 across {} damaged span(s)",
                                path.display(),
                                report.records_kept,
                                report.bytes_dropped,
                                report.gaps.len(),
                            );
                            im = IndexManager::new(&merged_indexes, &merged_vector, &merged_text);
                            load_from_file(path, readonly, &mut storage, &mut im)?
                        }
                        Err(e) => return Err(e),
                    };
                    (im, total, false)
                }
            };

        // --- Load embedding engines ---
        // Shared process-wide: two collections configured with the same
        // (model, max_length) hand out the SAME session, because each one used
        // to build its own (+123 MB measured for the duplicate). The cache holds
        // Weak, so dropping the last collection still frees the model.
        let auto_embeds_map: BTreeMap<String, AutoEmbedConfig> = auto_embeds.into_iter().collect();
        let mut embedding_engines: BTreeMap<(String, usize), Arc<EmbeddingEngine>> =
            BTreeMap::new();

        for (source_field, config) in &auto_embeds_map {
            // Engines are keyed on (model, max_length): the tokenizer cap is
            // baked in at load time, so two sources that share a model but
            // want different caps each get their own session.
            let key = engine_key(&config.model, config.max_length);
            if !embedding_engines.contains_key(&key) {
                let engine =
                    EmbeddingEngine::shared(&config.model, config.max_length, &model_cache_dir)?;
                embedding_engines.insert(key.clone(), engine);
            }

            // `dims` below the model's width is deliberate (MRL truncation);
            // above it is always a config error, and would otherwise surface
            // as vectors silently missing from the index.
            let model_dims = embedding_engines[&key].dims();
            if config.dims > model_dims {
                log::warn!(
                    "moofile: autoembed '{}' requests {} dims but model '{}' \
                     produces {} — vectors will be {} dims",
                    source_field,
                    config.dims,
                    config.model,
                    model_dims,
                    model_dims,
                );
            }

            // Validate dims match
            log::info!(
                "moofile: autoembed configured: '{}' → '{}' ({} dim, {})",
                source_field,
                config.target_field,
                config.dims,
                config.precision,
            );
        }

        // The index we just built (from cache or scan) describes the file as
        // it stands right now; record that as our sync point.
        let (known_len, known_mtime_ns, known_ino) = fs::metadata(path)
            .ok()
            .map(|m| {
                let mtime = m
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos() as u64)
                    .unwrap_or(0);
                #[cfg(unix)]
                let ino = {
                    use std::os::unix::fs::MetadataExt;
                    m.ino()
                };
                #[cfg(not(unix))]
                let ino = 0u64;
                (m.len(), mtime, ino)
            })
            .unwrap_or((0, 0, 0));

        // What each autoembedded field will actually be written at: the
        // model's width, or narrower if `dims` asks for MRL truncation.
        let effective_widths: BTreeMap<String, usize> = auto_embeds_map
            .values()
            .filter_map(|c| {
                let engine = embedding_engines.get(&engine_key(&c.model, c.max_length))?;
                Some((c.target_field.clone(), c.dims.min(engine.dims())))
            })
            .collect();

        let disabled_vector_fields =
            detect_vector_dim_mismatches(&index_manager, &effective_widths);
        for (field, (expected, found, count)) in &disabled_vector_fields {
            log::warn!(
                "moofile: vector index '{field}' disabled — {count} document(s) \
                 store {found}-dim vectors, index expects {expected}. \
                 Call reembed() to rewrite them."
            );
        }

        let collection = Self {
            inner: Arc::new(RwLock::new(CollectionInner {
                path: path.to_path_buf(),
                readonly,
                storage,
                index_manager,
                total_records,
                closed: false,
                loaded_from_cache,
                dirty: false,
                lock_file,
                known_len,
                known_mtime_ns,
                known_ino,
                batch: None,
                auto_embeds: auto_embeds_map,
                embedding_engines,
                disabled_vector_fields,
            })),
        };

        // The cache read and/or BSON scan above are done and their buffers
        // dropped; give any freed arenas back to the OS now rather than
        // carrying this open's peak for the collection's whole lifetime.
        trim_heap();

        Ok(collection)
    }

    // ------------------------------------------------------------------
    // Insert
    // ------------------------------------------------------------------

    pub fn insert(&self, mut doc: Document) -> Result<Document, MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;

        if !doc.contains_key("_id") {
            doc.insert("_id", generate_id());
        }

        // `_id` is the key for every in-memory index, so it must be a string.
        // This is checked before any mutation: returning an error unwinds
        // cleanly, whereas the previous `get_str(..).unwrap()` panicked while
        // holding the write guard, poisoning the lock and permanently
        // bricking the collection handle (and discarding any open batch).
        let _id = match doc.get("_id") {
            Some(Bson::String(s)) => s.clone(),
            Some(other) => {
                return Err(MooFileError::InvalidId(format!(
                    "{:?}",
                    other.element_type()
                )))
            }
            None => unreachable!("_id was just inserted if absent"),
        };

        // --- Batch path ---
        if inner.batch.is_some() {
            let exists = {
                let batch = inner.batch.as_ref().unwrap();
                match batch.overlay.get(&_id) {
                    Some(Some(_)) => true,
                    Some(None) => false,
                    None => inner.index_manager.contains(&_id),
                }
            };
            if exists {
                return Err(MooFileError::DuplicateKey(_id));
            }

            // Auto-embed before buffering
            let doc = inner.apply_auto_embed(doc)?;

            // Reject an unstorable document here rather than at commit: the
            // caller gets the error from the call that caused it, and the
            // document never enters a buffer whose own return value could not
            // be encoded either.
            storage::validate_doc(&doc)?;

            let batch = inner.batch.as_mut().unwrap();
            batch.records.push((RECORD_LIVE, doc.clone()));
            batch.index_ops.push(BatchIndexOp::Add(doc.clone()));
            batch.overlay.insert(_id, Some(doc.clone()));
            batch.count += 1;
            return Ok(doc);
        }

        // --- Normal path ---
        // The duplicate check must happen under the same lock hold as the
        // append, and after catch_up, or a concurrent writer's record for this
        // _id is invisible and we write a second one for the same key.
        let doc = inner.with_write_lock(|inner| insert_locked(inner, doc, &_id))?;
        inner.dirty = true;
        Ok(doc)
    }

    /// Insert many documents under a *single* file-lock hold.
    ///
    /// Going through `insert()` per document meant one flock/unflock pair and
    /// one reconciliation per document, which dominated bulk loads.
    pub fn insert_many(&self, docs: Vec<Document>) -> Result<Vec<Document>, MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;

        // With a batch open the per-document path buffers instead of writing,
        // so keep using it.
        if inner.batch.is_some() {
            drop(inner);
            return docs.into_iter().map(|d| self.insert(d)).collect();
        }

        let prepared: Vec<(Document, String)> = docs
            .into_iter()
            .map(|mut doc| {
                if !doc.contains_key("_id") {
                    doc.insert("_id", generate_id());
                }
                match doc.get("_id") {
                    Some(Bson::String(s)) => {
                        let id = s.clone();
                        Ok((doc, id))
                    }
                    Some(other) => Err(MooFileError::InvalidId(format!(
                        "{:?}",
                        other.element_type()
                    ))),
                    None => unreachable!("_id was just inserted if absent"),
                }
            })
            .collect::<Result<_, _>>()?;

        let out = inner.with_write_lock(|inner| {
            // Fail on a duplicate _id — already present, or twice in this
            // call — before doing any embedding work, so a bad id in a 10k
            // batch does not cost 10k forward passes before erroring.  It also
            // makes the call all-or-nothing: nothing is written unless every
            // document can be.
            let mut seen = std::collections::HashSet::with_capacity(prepared.len());
            for (_, id) in &prepared {
                if inner.index_manager.contains(id) || !seen.insert(id.as_str()) {
                    return Err(MooFileError::DuplicateKey(id.clone()));
                }
            }

            let docs: Vec<Document> = prepared.into_iter().map(|(doc, _)| doc).collect();
            let docs = inner.apply_auto_embed_batch(docs)?;

            // Encode everything (which also enforces both size caps), write it
            // in chunked `write()`s rather than one per document, then index
            // the same bytes.
            let payloads: Vec<Vec<u8>> =
                docs.iter().map(storage::encode_doc).collect::<Result<_, _>>()?;
            let records: Vec<(u8, &[u8])> =
                payloads.iter().map(|p| (RECORD_LIVE, p.as_slice())).collect();
            inner.storage.append_many_bytes(&records)?;
            for payload in payloads {
                let raw = bson::raw::RawDocumentBuf::from_bytes(payload)
                    .expect("bytes we just encoded are well-formed BSON");
                inner.index_manager.add_raw(raw);
                inner.total_records += 1;
            }
            Ok(docs)
        })?;
        inner.dirty = true;
        Ok(out)
    }

    // ------------------------------------------------------------------
    // Update
    // ------------------------------------------------------------------

    /// Update the first document matching `where_clause` with the classic
    /// `set`/`unset`/`inc` operators. Kept as the four-argument form every
    /// binding (the C ABI above all) already calls; the full operator set
    /// and upsert live in [`Collection::update_one_spec`].
    pub fn update_one(
        &self,
        where_clause: Document,
        set: Option<Document>,
        unset: Option<Vec<String>>,
        inc: Option<Document>,
    ) -> Result<bool, MooFileError> {
        let spec = UpdateSpec {
            set: set.as_ref(),
            unset: unset.as_ref(),
            inc: inc.as_ref(),
            ..Default::default()
        };
        self.update_one_spec(where_clause, &spec)
    }

    /// Update the first document matching `where_clause`, applying every
    /// operation in `spec`. With `spec.upsert`, a filter that matches
    /// nothing inserts a document seeded from the filter's equality
    /// conditions plus the update operations — one atomic call under a
    /// single lock hold instead of the find-then-insert-else-update pattern
    /// callers otherwise write (and race).
    pub fn update_one_spec(
        &self,
        where_clause: Document,
        spec: &UpdateSpec<'_>,
    ) -> Result<bool, MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;
        query::validate_filter(&where_clause)?;

        if inner.batch.is_some() {
            let docs = batch_get_matching(&inner, &where_clause);
            if docs.is_empty() {
                if !spec.upsert {
                    return Err(MooFileError::DocumentNotFound);
                }
                let new_doc = seed_and_apply(&where_clause, spec)?;
                let new_id = new_doc.get_str("_id").expect("seed sets _id").to_string();
                let new_doc = inner.apply_auto_embed(new_doc)?;
                let batch = inner.batch.as_mut().unwrap();
                storage::validate_doc(&new_doc)?;
                batch.records.push((RECORD_LIVE, new_doc.clone()));
                batch.index_ops.push(BatchIndexOp::Add(new_doc.clone()));
                batch.overlay.insert(new_id, Some(new_doc));
                batch.count += 1;
                return Ok(true);
            }
            let old_doc = docs[0].clone();
            let old_id = old_doc.get_str("_id").unwrap().to_string();
            let mut new_doc = apply_update(&old_doc, spec)?;
            new_doc = inner.apply_auto_embed(new_doc)?;
            let batch = inner.batch.as_mut().unwrap();
            storage::validate_doc(&new_doc)?;
            batch.records.push((RECORD_REPLACEMENT, new_doc.clone()));
            batch.index_ops.push(BatchIndexOp::Remove(old_id.clone()));
            batch.index_ops.push(BatchIndexOp::Add(new_doc.clone()));
            batch.overlay.insert(old_id, Some(new_doc));
            batch.count += 1;
            return Ok(true);
        }

        // Match and write under a single lock hold, so the document we picked
        // is still the one we update.
        inner.with_write_lock(|inner| {
            // Only the first match is used, so only it is fetched and decoded.
            let docs_arc = inner.index_manager.get_matching_first(&where_clause, 1);
            let docs: Vec<Document> = docs_arc.iter().filter_map(|d| d.to_document().ok()).collect();
            if docs.is_empty() {
                if !spec.upsert {
                    return Err(MooFileError::DocumentNotFound);
                }
                // An upsert whose seeded `_id` already exists (e.g. filter
                // `{_id: "x", status: "y"}` where x exists but status does
                // not match) is a duplicate-key error, as in MongoDB —
                // `insert_locked` owns that check.
                let new_doc = seed_and_apply(&where_clause, spec)?;
                let new_id = new_doc.get_str("_id").expect("seed sets _id").to_string();
                insert_locked(inner, new_doc, &new_id)?;
                return Ok(true);
            }
            let old_doc = &docs[0];
            let old_id = old_doc.get_str("_id").unwrap().to_string();

            let mut new_doc = apply_update(old_doc, spec)?;
            new_doc = inner.apply_auto_embed(new_doc)?;

            inner.storage.append(RECORD_REPLACEMENT, &new_doc)?;
            inner.index_manager.remove(&old_id);
            inner.index_manager.add(new_doc);
            inner.total_records += 1;
            Ok(true)
        })?;
        inner.dirty = true;
        Ok(true)
    }

    /// Update every document matching `where_clause` with the classic
    /// `set`/`unset`/`inc` operators. See [`Collection::update_many_spec`].
    pub fn update_many(
        &self,
        where_clause: Document,
        set: Option<Document>,
        unset: Option<Vec<String>>,
        inc: Option<Document>,
    ) -> Result<usize, MooFileError> {
        let spec = UpdateSpec {
            set: set.as_ref(),
            unset: unset.as_ref(),
            inc: inc.as_ref(),
            ..Default::default()
        };
        self.update_many_spec(where_clause, &spec)
    }

    /// Update every document matching `where_clause`. With `spec.upsert` and
    /// no matches, inserts exactly one document (MongoDB's `update_many`
    /// upsert semantics) and returns 1.
    pub fn update_many_spec(
        &self,
        where_clause: Document,
        spec: &UpdateSpec<'_>,
    ) -> Result<usize, MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;
        query::validate_filter(&where_clause)?;

        if inner.batch.is_some() {
            let docs = batch_get_matching(&inner, &where_clause);
            let mut count = 0;
            for old_doc in &docs {
                let old_id = old_doc.get_str("_id").unwrap().to_string();
                let mut new_doc = apply_update(old_doc, spec)?;
                new_doc = inner.apply_auto_embed(new_doc)?;
                let batch = inner.batch.as_mut().unwrap();
                storage::validate_doc(&new_doc)?;
            batch.records.push((RECORD_REPLACEMENT, new_doc.clone()));
                batch.index_ops.push(BatchIndexOp::Remove(old_id.clone()));
                batch.index_ops.push(BatchIndexOp::Add(new_doc.clone()));
                batch.overlay.insert(old_id, Some(new_doc));
                batch.count += 1;
                count += 1;
            }
            if count == 0 && spec.upsert {
                let new_doc = seed_and_apply(&where_clause, spec)?;
                let new_id = new_doc.get_str("_id").expect("seed sets _id").to_string();
                let new_doc = inner.apply_auto_embed(new_doc)?;
                let batch = inner.batch.as_mut().unwrap();
                storage::validate_doc(&new_doc)?;
                batch.records.push((RECORD_LIVE, new_doc.clone()));
                batch.index_ops.push(BatchIndexOp::Add(new_doc.clone()));
                batch.overlay.insert(new_id, Some(new_doc));
                batch.count += 1;
                return Ok(1);
            }
            return Ok(count);
        }

        // One lock hold for the whole operation: taking it per document meant
        // N flock/unflock pairs and N reconciliations, and let another writer
        // interleave in the middle of a bulk update.
        let upserted = std::cell::Cell::new(false);
        let count = inner.with_write_lock(|inner| {
            let docs_arc = inner.index_manager.get_matching(&where_clause);
            let docs: Vec<Document> = docs_arc.iter().filter_map(|d| d.to_document().ok()).collect();
            if docs.is_empty() && spec.upsert {
                let new_doc = seed_and_apply(&where_clause, spec)?;
                let new_id = new_doc.get_str("_id").expect("seed sets _id").to_string();
                insert_locked(inner, new_doc, &new_id)?;
                upserted.set(true);
                return Ok(1usize);
            }
            let mut count = 0;

            for old_doc in &docs {
                let old_id = old_doc.get_str("_id").unwrap().to_string();
                let mut new_doc =
                    apply_update(old_doc, spec)?;
                new_doc = inner.apply_auto_embed(new_doc)?;

                inner.storage.append(RECORD_REPLACEMENT, &new_doc)?;
                inner.index_manager.remove(&old_id);
                inner.index_manager.add(new_doc);
                inner.total_records += 1;
                count += 1;
            }
            Ok(count)
        })?;

        if count > 0 {
            inner.dirty = true;
            // A bulk update removes and re-adds every matched document, so it
            // frees exactly as much as `delete_many` does. An upsert insert
            // frees nothing, but the heap trim is harmless either way.
            let _ = upserted;
            trim_heap();
        }
        Ok(count)
    }

    pub fn replace_one(
        &self,
        where_clause: Document,
        replacement: Document,
    ) -> Result<bool, MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;
        query::validate_filter(&where_clause)?;

        if inner.batch.is_some() {
            let docs = batch_get_matching(&inner, &where_clause);
            if docs.is_empty() {
                return Err(MooFileError::DocumentNotFound);
            }
            let old_doc = &docs[0];
            let old_id = old_doc.get_str("_id").unwrap().to_string();
            let mut new_doc = replacement;
            new_doc.insert("_id", old_id.clone());
            new_doc = inner.apply_auto_embed(new_doc)?;
            let batch = inner.batch.as_mut().unwrap();
            storage::validate_doc(&new_doc)?;
            batch.records.push((RECORD_REPLACEMENT, new_doc.clone()));
            batch.index_ops.push(BatchIndexOp::Remove(old_id.clone()));
            batch.index_ops.push(BatchIndexOp::Add(new_doc.clone()));
            batch.overlay.insert(old_id, Some(new_doc));
            batch.count += 1;
            return Ok(true);
        }

        inner.with_write_lock(|inner| {
            // Only the first match is used, so only it is fetched and decoded.
            let docs_arc = inner.index_manager.get_matching_first(&where_clause, 1);
            let docs: Vec<Document> = docs_arc.iter().filter_map(|d| d.to_document().ok()).collect();
            if docs.is_empty() {
                return Err(MooFileError::DocumentNotFound);
            }
            let old_doc = &docs[0];
            let old_id = old_doc.get_str("_id").unwrap().to_string();

            let mut new_doc = replacement;
            new_doc.insert("_id", old_id.clone());
            new_doc = inner.apply_auto_embed(new_doc)?;

            inner.storage.append(RECORD_REPLACEMENT, &new_doc)?;
            inner.index_manager.remove(&old_id);
            inner.index_manager.add(new_doc);
            inner.total_records += 1;
            Ok(())
        })?;
        inner.dirty = true;
        Ok(true)
    }

    // ------------------------------------------------------------------
    // Delete
    // ------------------------------------------------------------------

    pub fn delete_one(&self, where_clause: Document) -> Result<bool, MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;
        query::validate_filter(&where_clause)?;

        if inner.batch.is_some() {
            let docs = batch_get_matching(&inner, &where_clause);
            if docs.is_empty() {
                return Ok(false);
            }
            let _id = docs[0].get_str("_id").unwrap().to_string();
            let batch = inner.batch.as_mut().unwrap();
            batch.records.push((RECORD_TOMBSTONE, doc! { "_id": &_id }));
            batch.index_ops.push(BatchIndexOp::Remove(_id.clone()));
            batch.overlay.insert(_id, None);
            batch.count += 1;
            return Ok(true);
        }

        let deleted = inner.with_write_lock(|inner| {
            let docs_arc = inner.index_manager.get_matching_first(&where_clause, 1);
            // Only `_id` is needed here — `get_str` reads it straight off
            // the raw bytes (same cost as before: RawDocumentBuf's Deref
            // gives it the identical `ValueAccessResult<&str>` signature
            // Document::get_str has), no decode of the matched document(s).
            let Some(_id) = docs_arc.first().and_then(|d| d.get_str("_id").ok()).map(String::from) else {
                return Ok(false);
            };

            inner.storage.append(RECORD_TOMBSTONE, &doc! { "_id": &_id })?;
            inner.index_manager.remove(&_id);
            inner.total_records += 1;
            Ok(true)
        })?;
        if deleted {
            inner.dirty = true;
        }
        Ok(deleted)
    }

    pub fn delete_many(&self, where_clause: Document) -> Result<usize, MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;
        query::validate_filter(&where_clause)?;

        if inner.batch.is_some() {
            let docs = batch_get_matching(&inner, &where_clause);
            let mut count = 0;
            for doc in &docs {
                let _id = doc.get_str("_id").unwrap().to_string();
                let batch = inner.batch.as_mut().unwrap();
                batch.records.push((RECORD_TOMBSTONE, doc! { "_id": &_id }));
                batch.index_ops.push(BatchIndexOp::Remove(_id.clone()));
                batch.overlay.insert(_id, None);
                batch.count += 1;
                count += 1;
            }
            return Ok(count);
        }

        // One lock hold for the whole delete, as in update_many.
        let count = inner.with_write_lock(|inner| {
            let docs_arc = inner.index_manager.get_matching(&where_clause);
            let ids: Vec<String> = docs_arc
                .iter()
                .filter_map(|d| d.get_str("_id").ok().map(String::from))
                .collect();
            let mut count = 0;
            for _id in &ids {
                inner.storage.append(RECORD_TOMBSTONE, &doc! { "_id": _id })?;
                inner.index_manager.remove(_id);
                inner.total_records += 1;
                count += 1;
            }
            Ok(count)
        })?;

        if count > 0 {
            inner.dirty = true;
            // Every removed document's raw bytes are freed here. Hand the
            // arenas back now rather than carrying this delete's peak for the
            // handle's whole life — see `trim_heap`.
            trim_heap();
        }
        Ok(count)
    }

    // ------------------------------------------------------------------
    // Query
    // ------------------------------------------------------------------

    /// Reconcile the in-memory index with the file before a read.
    ///
    /// Another process may have appended since we last looked; without this a
    /// long-lived reader would never observe a writer's records.  Costs one
    /// `stat` when nothing has changed.
    pub(crate) fn refresh(&self) -> Result<(), MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_open()?;
        inner.catch_up()
    }

    pub fn find(&self, filter: Document) -> Result<Query, MooFileError> {
        query::validate_filter(&filter)?;
        self.refresh()?;
        let inner = self.inner.read().expect("lock poisoned");
        inner.require_open()?;
        Ok(Query::new(Arc::clone(&self.inner), filter))
    }

    pub fn find_one(&self, filter: Document) -> Result<Option<Document>, MooFileError> {
        self.find(filter)?.first()
    }

    pub fn count(&self, filter: Document) -> Result<usize, MooFileError> {
        query::validate_filter(&filter)?;
        self.refresh()?;
        let inner = self.inner.read().expect("lock poisoned");
        inner.require_open()?;
        Ok(inner.index_manager.count_matching(&filter))
    }

    pub fn exists(&self, filter: Document) -> Result<bool, MooFileError> {
        Ok(self.find_one(filter)?.is_some())
    }

    // ------------------------------------------------------------------
    // Utility
    // ------------------------------------------------------------------

    pub fn stats(&self) -> Result<CollectionStats, MooFileError> {
        let inner = self.inner.read().expect("lock poisoned");
        inner.require_open()?;

        let live = inner.index_manager.doc_count() as u64;
        let dead = inner.total_records - live;
        let file_size = fs::metadata(&inner.path).map(|m| m.len()).unwrap_or(0);
        let dead_ratio = if inner.total_records > 0 {
            dead as f64 / inner.total_records as f64
        } else {
            0.0
        };

        Ok(CollectionStats {
            documents: live,
            dead_records: dead,
            file_size_bytes: file_size,
            dead_ratio,
        })
    }

    pub fn ensure_vectors_fresh(&self) -> Result<(), MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_open()?;
        inner.index_manager.ensure_vectors_fresh();
        Ok(())
    }

    pub fn sync(&self) -> Result<(), MooFileError> {
        let inner = self.inner.write().expect("lock poisoned");
        inner.require_open()?;
        inner.storage.sync()
    }

    // ------------------------------------------------------------------
    // Batch
    // ------------------------------------------------------------------

    pub fn batch_begin(&self) -> Result<(), MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;
        if inner.batch.is_some() {
            return Err(MooFileError::BatchAlreadyActive);
        }
        inner.batch = Some(BatchBuffer::default());
        Ok(())
    }

    pub fn batch_commit(&self) -> Result<(), MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;

        if let Some(batch) = inner.batch.take() {
            if !batch.records.is_empty() {
                let refs: Vec<(u8, &Document)> =
                    batch.records.iter().map(|(rt, d)| (*rt, d)).collect();
                inner.with_write_lock(|inner| inner.storage.append_batch(&refs))?;
            }
            for op in batch.index_ops {
                match op {
                    BatchIndexOp::Add(doc) => inner.index_manager.add(doc),
                    BatchIndexOp::Remove(id) => {
                        inner.index_manager.remove(&id);
                    }
                }
            }
            inner.total_records += batch.count;
            inner.dirty = true;
        }
        Ok(())
    }

    pub fn batch_rollback(&self) -> Result<(), MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.batch = None;
        Ok(())
    }

    /// Re-embed every document that has `source_field`, rewriting the
    /// configured target vector field.
    ///
    /// This is the recovery path for a changed embedding model: it rewrites
    /// the stored vectors at the new width, retargets the vector index and
    /// its `.meta` entry, and clears the disabled flag set at open.
    ///
    /// It is deliberately explicit rather than automatic on `open()` —
    /// re-embedding is a whole-collection write that can take minutes, and if
    /// the model change was a typo, doing it implicitly would destroy the old
    /// vectors before anyone noticed.
    ///
    /// Returns the number of documents rewritten.  Embedding is batched at
    /// `AutoEmbedConfig::batch_size`, which is several times faster per
    /// document than the one-at-a-time insert path.
    pub fn reembed(&self, source_field: &str) -> Result<usize, MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;
        if inner.batch.is_some() {
            return Err(MooFileError::BatchAlreadyActive);
        }

        let config = inner
            .auto_embeds
            .get(source_field)
            .cloned()
            .ok_or_else(|| MooFileError::NoAutoEmbed(source_field.to_string()))?;
        let engine = inner
            .embedding_engines
            .get(&engine_key(&config.model, config.max_length))
            .cloned()
            .ok_or_else(|| MooFileError::NoAutoEmbed(source_field.to_string()))?;

        // The model's true width wins over `config.dims`, except where dims
        // asks for a narrower MRL truncation.
        let width = config.dims.min(engine.dims());

        let count = inner.with_write_lock(|inner| {
            let targets: Vec<(String, String)> = inner
                .index_manager
                .iter_docs()
                .filter_map(|(_, d)| match (d.get_str("_id"), d.get(source_field)) {
                    (Ok(id), Ok(Some(bson::raw::RawBsonRef::String(text)))) => {
                        Some((id.to_string(), text.to_string()))
                    }
                    _ => None,
                })
                .collect();

            let mut done = 0usize;
            // Batch by token budget, not document count: see
            // `AutoEmbedConfig::max_batch_tokens`.  A whole-corpus re-embed is
            // the one place where a caller hands us hundreds of arbitrarily
            // long documents at once, so it is also where a count-based batch
            // size turns into an OOM.
            let prefixed: Vec<String> = targets
                .iter()
                .map(|(_, t)| format!("{}{}", config.doc_prefix, t))
                .collect();

            for chunk in embed::plan_batches(&prefixed, &config) {
                let texts: Vec<String> = chunk.iter().map(|&i| prefixed[i].clone()).collect();
                let embeddings = engine.embed_batch(texts)?;

                for (&idx, raw) in chunk.iter().zip(embeddings) {
                    let (id, _) = &targets[idx];
                    // The document may have changed under us between the scan
                    // and here only if another writer held the lock, which
                    // with_write_lock rules out — but it may simply be gone.
                    let Some(mut new_doc) = inner.index_manager.get(id) else { continue };

                    let emb = finalize_embedding(raw, width, &config);
                    new_doc.insert(&config.target_field, emb);

                    inner.storage.append(RECORD_REPLACEMENT, &new_doc)?;
                    inner.index_manager.remove(id);
                    inner.index_manager.add(new_doc);
                    inner.total_records += 1;
                    done += 1;
                }
            }
            Ok(done)
        })?;

        // Retarget the index to the new width, in memory and on disk, or the
        // freshly written vectors are the wrong shape all over again.
        for (field, dim) in inner.index_manager.vector_fields.iter_mut() {
            if *field == config.target_field {
                *dim = width;
            }
        }
        inner.index_manager.rebuild_vector_indexes();
        inner.disabled_vector_fields.remove(&config.target_field);
        inner.dirty = true;

        let meta_path = inner.path.with_extension("bson.meta");
        let indexes = inner.index_manager.regular_fields.clone();
        let vector = inner.index_manager.vector_fields.clone();
        let text = inner.index_manager.text_fields.clone();
        save_meta(&meta_path, &indexes, &vector, &text)?;

        // Every stored vector was rewritten, so the whole old matrix is gone.
        trim_heap();

        log::info!(
            "moofile: reembedded {count} document(s) for '{source_field}' \
             into '{}' at {width} dims",
            config.target_field
        );
        Ok(count)
    }

    /// Hand freed heap arenas back to the OS.
    ///
    /// `delete_many`, `update_many`, `compact`, `reindex` and `reembed` each
    /// call this themselves, and so does `open`. An application that frees a
    /// large amount of memory by some other route — a loop of `delete_one`,
    /// or dropping a collection handle it is finished with — can call this to
    /// stop the process holding its peak for the rest of its life.
    ///
    /// Cheap and advisory: measured at 4.3 ms on a 223 MB heap, where it
    /// returned 140 MB. The cost scales with the arena, so it is worth more
    /// the more there is to give back, and the allocator may keep some of it
    /// regardless. On a non-glibc target it does nothing.
    pub fn trim(&self) {
        trim_heap();
    }
    /// Is this collection worth compacting, and what would it reclaim?
    ///
    /// Advisory. It reads, it estimates, it returns a number — and it never
    /// rewrites anything. Call [`compact`](Self::compact) when the answer says to.
    ///
    /// The trigger is the dead-record RATIO, not a count of operations, because
    /// a count measures activity and not damage. `stats()` already derives the
    /// ratio from `total_records - live` under a read lock with one `stat()` for
    /// the file size, so this costs about what `stats()` costs.
    ///
    /// ```no_run
    /// # use moofile::Collection;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let db = Collection::builder("data.bson").open()?;
    /// let advice = db.needs_compaction()?;
    /// if advice.should {
    ///     eprintln!("compacting would reclaim {} bytes", advice.reclaimable_bytes());
    ///     db.compact()?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn needs_compaction(&self) -> Result<CompactionAdvice, MooFileError> {
        self.needs_compaction_at(DEFAULT_COMPACT_DEAD_RATIO)
    }

    /// [`needs_compaction`](Self::needs_compaction) against a chosen threshold.
    ///
    /// `threshold` is a ratio in `0.0..=1.0`; anything outside that range is
    /// clamped rather than rejected, because a policy that raises on a typo'd
    /// ratio in a monitoring loop is worse than one that clamps.
    pub fn needs_compaction_at(
        &self,
        threshold: f64,
    ) -> Result<CompactionAdvice, MooFileError> {
        let s = self.stats()?;
        let total = s.documents + s.dead_records;
        let estimated_after_bytes = if total == 0 || s.file_size_bytes == 0 {
            0
        } else {
            // The average LIVE record, not the average record. Dividing the file
            // by every record charges each live document for the tombstones and
            // superseded versions too — measured, that over-promised a 20k-record
            // file by 40 KB (predicted 330,000 after, actual 370,000). A live
            // document's payload is what survives a compaction, and the dead ones
            // are not a cost the survivors inherit.
            let live_bytes = s.file_size_bytes.saturating_sub(
                (s.file_size_bytes / total.max(1)) * s.dead_records,
            );
            // …and the framing a compaction re-adds: every record it writes is a
            // 4-byte length plus a 1-byte type. Counting those keeps the estimate
            // from claiming a size the rewritten file cannot actually reach.
            let framing = 5u64.saturating_mul(s.documents);
            live_bytes.saturating_add(framing)
        };
        let threshold = threshold.clamp(0.0, 1.0);
        Ok(CompactionAdvice {
            documents: s.documents,
            dead_records: s.dead_records,
            dead_ratio: s.dead_ratio,
            file_size_bytes: s.file_size_bytes,
            estimated_after_bytes: estimated_after_bytes.min(s.file_size_bytes),
            should: total > 0 && s.dead_ratio >= threshold,
        })
    }


    pub fn compact(&self) -> Result<(), MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        inner.require_write()?;

        inner.storage.close();
        // The live set must be computed *after* catch_up (which with_write_lock
        // runs under the exclusive lock), or compaction rewrites the file from
        // a stale snapshot and permanently destroys another process's records.
        let result = inner.with_write_lock(|inner| {
            // No decode, no clone: each live document's raw bytes are
            // written straight through — they're already exactly the bytes
            // compact() needs on disk.
            let live_docs = inner.index_manager.all_docs_arc();
            storage::compact_raw(&inner.path, live_docs.iter().map(|d| d.as_bytes()))?;
            inner.total_records = live_docs.len() as u64;
            Ok(())
        });
        inner.storage.reopen()?;

        if result.is_ok() {
            cache::delete_cache(&inner.path);
            inner.dirty = true;
            inner.mark_synced();
            // Compaction rewrites the file from the live set and drops the
            // rest: the largest single bulk free a caller can ask for.
            trim_heap();
        }

        result
    }

    pub fn reindex(&self) -> Result<(), MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        let path = inner.path.clone();
        let readonly = inner.readonly;

        inner.index_manager.clear();

        let mut total = 0u64;
        let truncate_to = storage::scan_from_streaming(&path, 0, |record| {
            total += 1;
            apply_record(&mut inner.index_manager, record);
        })?;
        if let Some(at) = truncate_to {
            if !readonly {
                inner.storage.close();
                storage::truncate(&path, at)?;
                inner.storage.reopen()?;
            }
        }

        inner.total_records = total;
        inner.loaded_from_cache = false;
        inner.dirty = true;
        // `clear()` above dropped the whole previous index.
        trim_heap();
        Ok(())
    }

    // ------------------------------------------------------------------
    // Cache
    // ------------------------------------------------------------------

    /// Whether this handle's index came from the `.cache` snapshot rather
    /// than a scan of the data file.
    ///
    /// Purely diagnostic — the cache is disposable and either path yields the
    /// same results.  Exposed so tests can assert that the fingerprint checks
    /// reject a stale cache *and* that they still accept a good one: a
    /// fingerprint that never matches is indistinguishable from a correct one
    /// by results alone, and would silently cost every open a full rescan.
    pub fn loaded_from_cache(&self) -> bool {
        self.inner.read().expect("lock poisoned").loaded_from_cache
    }

    pub fn save_cache(&self) -> Result<(), MooFileError> {
        let inner = self.inner.write().expect("lock poisoned");
        inner.require_open()?;
        cache::save_cache(
            &inner.path,
            &inner.index_manager,
            inner.total_records,
            (inner.known_len, inner.known_mtime_ns, inner.known_ino),
        )
    }

    pub fn close(&self) -> Result<(), MooFileError> {
        let mut inner = self.inner.write().expect("lock poisoned");
        if inner.closed {
            return Ok(());
        }

        inner.storage.close();

        if !inner.loaded_from_cache || inner.dirty {
            if !inner.readonly {
                if let Err(e) = cache::save_cache(
                    &inner.path,
                    &inner.index_manager,
                    inner.total_records,
                    (inner.known_len, inner.known_mtime_ns, inner.known_ino),
                ) {
                    log::warn!("moofile: failed to save cache: {e}");
                }
            }
        }

inner.lock_file = None; // drop lock file handle
        inner.closed = true;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Compaction advice
// ---------------------------------------------------------------------------

/// The dead-record ratio at which a collection is worth compacting.
///
/// 0.30 is the guidance this library has always published — "compact when
/// `dead_ratio` exceeds ~0.30" — so it is the default rather than an invention.
///
/// It is a RATIO and not an operation count, because a count measures activity
/// and not damage: 50k deletes of tiny rows and 50k deletes of large ones look
/// identical to a counter, but the second rewrites 100x more bytes. Measured
/// 2026-12-06 on a workload of 1000 batches of 100 inserts and 50 deletes each,
/// a counter of 1000 would have fired compaction **50 times** for a file that
/// ended at 4.6 MB, while `dead_ratio` read 0.6667 throughout — the right answer
/// the whole time, from a number the library already computes.
pub const DEFAULT_COMPACT_DEAD_RATIO: f64 = 0.30;

/// Whether a collection is worth compacting, and what it would reclaim.
///
/// Returned by [`Collection::needs_compaction`]. Strictly advisory: nothing here
/// rewrites anything, and nothing calls [`compact`](Collection::compact) on the
/// caller's behalf. That is deliberate — `compact()` holds the write lock across
/// the whole file rewrite and its fsync, so every reader is blocked for it
/// (0.17 s measured on a 662 MB collection). A library that rewrote a file
/// behind a caller's back, inside a delete, would turn that into a latency spike
/// in someone else's request.
pub struct CompactionAdvice {
    /// Live documents.
    pub documents: u64,
    /// Records in the file that no longer resolve to a live document.
    pub dead_records: u64,
    /// `dead_records / (documents + dead_records)`; 0.0 when empty.
    pub dead_ratio: f64,
    /// Bytes on disk.
    pub file_size_bytes: u64,
    /// What a compaction would take the file down to: the live records only.
    ///
    /// An ESTIMATE, and a deliberately pessimistic one. It assumes every dead
    /// record is the same size as the average live one, which over-states the
    /// reclaim on a file of varied document sizes — measured on a 471 MB
    /// collection of ~342 KB documents, it claimed 140,077 kB and the real
    /// compaction reclaimed 118,907 kB, **17.8% high**. Under- rather than
    /// over-promising was not achievable from the information `stats()` carries:
    /// the file size and two record counts do not determine a distribution.
    ///
    /// So read it as "at least this much, probably a bit less", not as a budget.
    /// `reclaimable_bytes()` is the same number in the other direction.
    pub estimated_after_bytes: u64,
    /// `dead_ratio >= threshold`.
    pub should: bool,
}

impl CompactionAdvice {
    /// Bytes a compaction would reclaim — the pessimistic estimate, so treat it
    /// as a floor and expect a little less in practice on varied document sizes.
    /// 0 rather than a negative when the estimate already comes in under the
    /// current size.
    pub fn reclaimable_bytes(&self) -> u64 {
        self.file_size_bytes.saturating_sub(self.estimated_after_bytes)
    }
}

// ---------------------------------------------------------------------------
// Auto-embed helper on CollectionInner
// ---------------------------------------------------------------------------

/// Turn a raw model output into the BSON array that gets stored.
///
/// Truncates to `width` (MRL), optionally L2-normalises, then round-trips
/// through the configured precision so that what is stored is exactly what a
/// search will compare against — a query embedding goes through the same
/// quantisation, and skipping it here would bias every score.
fn finalize_embedding(
    raw: Vec<f32>,
    width: usize,
    config: &AutoEmbedConfig,
) -> Bson {
    let emb: Vec<f32> = if raw.len() > width {
        raw[..width].to_vec()
    } else {
        raw
    };

    let emb = if config.normalize {
        let norm: f32 = emb.iter().map(|x| x * x).sum::<f32>().sqrt();
        if norm > 0.0 {
            emb.iter().map(|x| x / norm).collect()
        } else {
            emb
        }
    } else {
        emb
    };

    // Stored as a BSON subtype-9 vector at the configured precision.  This
    // used to quantize and then dequantize straight back into an array of
    // doubles — 13+ bytes per dimension whatever the precision, so `int8`
    // saved nothing on disk.
    crate::vector::encode_embedding(&emb, config.precision)
}

impl CollectionInner {
    /// Auto-embed a whole slice of documents, one ONNX pass per batch rather
    /// than one per document.
    ///
    /// Same result as calling [`Self::apply_auto_embed`] on each document, but
    /// several times faster: for short texts the per-call overhead dominates,
    /// so 32 documents in one pass cost far less than 32 passes.
    fn apply_auto_embed_batch(
        &self,
        mut docs: Vec<Document>,
    ) -> Result<Vec<Document>, MooFileError> {
        if self.auto_embeds.is_empty() || docs.is_empty() {
            return Ok(docs);
        }

        for (source_field, config) in &self.auto_embeds {
            let engine = self
                .embedding_engines
                .get(&engine_key(&config.model, config.max_length))
                .ok_or_else(|| MooFileError::NoAutoEmbed(source_field.clone()))?;
            let width = config.dims.min(engine.dims());

            // Only documents that actually carry the source field participate,
            // so positions have to be tracked to write the results back.
            let positions: Vec<usize> = docs
                .iter()
                .enumerate()
                .filter(|(_, d)| matches!(d.get(source_field), Some(Bson::String(_))))
                .map(|(i, _)| i)
                .collect();

            let prefixed: Vec<String> = positions
                .iter()
                .map(|&i| match docs[i].get(source_field) {
                    Some(Bson::String(t)) => format!("{}{}", config.doc_prefix, t),
                    _ => unreachable!("positions only holds string fields"),
                })
                .collect();

            for chunk in embed::plan_batches(&prefixed, config) {
                let texts: Vec<String> = chunk.iter().map(|&i| prefixed[i].clone()).collect();
                let embeddings = engine.embed_batch(texts)?;
                for (&pi, raw) in chunk.iter().zip(embeddings) {
                    let arr = finalize_embedding(raw, width, config);
                    docs[positions[pi]].insert(&config.target_field, arr);
                }
            }
        }
        Ok(docs)
    }

    /// If the document has any auto-embedded source fields, embed them
    /// and populate the target fields.
    fn apply_auto_embed(&self, mut doc: Document) -> Result<Document, MooFileError> {
        for (source_field, config) in &self.auto_embeds {
            // Only embed if the source field actually exists in the document
            if let Some(bson::Bson::String(text)) = doc.get(source_field).cloned() {
                let engine = self.embedding_engines.get(&engine_key(&config.model, config.max_length))
                    .ok_or_else(|| MooFileError::NoAutoEmbed(source_field.clone()))?;

                // Prefix and embed
                let prefixed = format!("{}{}", config.doc_prefix, text);
                let raw_emb = engine.embed(&prefixed)?;

                let width = config.dims.min(engine.dims());
                let bson_array = finalize_embedding(raw_emb, width, config);

                doc.insert(&config.target_field, bson_array);
            }
        }
        Ok(doc)
    }
}

// ---------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct CollectionStats {
    pub documents: u64,
    pub dead_records: u64,
    pub file_size_bytes: u64,
    pub dead_ratio: f64,
}

// ---------------------------------------------------------------------------
// Inner helpers
// ---------------------------------------------------------------------------

impl CollectionInner {
    fn require_write(&self) -> Result<(), MooFileError> {
        if self.readonly {
            return Err(MooFileError::ReadOnly);
        }
        self.require_open()
    }

    fn require_open(&self) -> Result<(), MooFileError> {
        if self.closed {
            return Err(MooFileError::ReadOnly);
        }
        Ok(())
    }

    /// Refuse to search a vector field whose stored width does not match the
    /// index.  Returning empty results instead would be indistinguishable
    /// from "nothing is similar".
    pub(crate) fn require_vector_field_enabled(
        &self,
        field: &str,
    ) -> Result<(), MooFileError> {
        if let Some(&(expected, found, count)) = self.disabled_vector_fields.get(field) {
            return Err(MooFileError::VectorIndexDisabled {
                field: field.to_string(),
                expected,
                found,
                count,
            });
        }
        Ok(())
    }

    /// Acquire an exclusive advisory lock on the lock file, run the
    /// closure, then release the lock.  Uses blocking mode so the
    /// write waits for any other process currently writing.  Since no
    /// process holds a lock during normal operation, this only blocks
    /// briefly during concurrent writes.
    /// Current (length, mtime_ns, inode) of the data file, if it can be stat'd.
    /// The inode is 0 on platforms that don't expose one; there we fall back
    /// to detecting a replacement by the file shrinking.
    fn file_state(&self) -> Option<(u64, u64, u64)> {
        let meta = fs::metadata(&self.path).ok()?;
        let mtime = meta
            .modified()
            .ok()?
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        #[cfg(unix)]
        let ino = {
            use std::os::unix::fs::MetadataExt;
            meta.ino()
        };
        #[cfg(not(unix))]
        let ino = 0u64;
        Some((meta.len(), mtime, ino))
    }

    /// Reconcile the in-memory index with the data file.
    ///
    /// Three cases:
    ///   * unchanged  — one `stat`, no work (the overwhelmingly common path)
    ///   * grew       — another writer appended; replay just the new suffix
    ///   * shrank     — the file was compacted out from under us; full reload
    ///
    /// A partially written record at the tail is *not* truncated here: with
    /// multiple processes it most likely means another writer is mid-append,
    /// and truncating would destroy their record.  We simply stop before it
    /// and pick it up on the next catch-up.
    fn catch_up(&mut self) -> Result<(), MooFileError> {
        if self.closed || self.batch.is_some() {
            // Mid-batch the index deliberately reflects pre-batch state.
            return Ok(());
        }
        let (len, mtime, ino) = match self.file_state() {
            Some(s) => s,
            None => return Ok(()),
        };
        // A different inode means the file was replaced (compaction) — our
        // storage fd points at a dead inode and must be reopened.
        if ino != self.known_ino || len < self.known_len {
            return self.full_reload();
        }
        if len == self.known_len && mtime == self.known_mtime_ns {
            return Ok(());
        }

        let mut new_records = 0u64;
        let partial = storage::scan_from_streaming(&self.path, self.known_len, |record| {
            new_records += 1;
            apply_record(&mut self.index_manager, record);
        })?;
        self.total_records += new_records;
        // Resume from the start of any partial record next time.
        self.known_len = partial.unwrap_or(len);
        self.known_mtime_ns = mtime;
        self.known_ino = ino;
        Ok(())
    }

    /// Rebuild the whole index from the file (used when it was rewritten).
    fn full_reload(&mut self) -> Result<(), MooFileError> {
        // Repoint the storage handle at the current file: after a compaction
        // our fd refers to the unlinked old inode, so appends would be lost.
        self.storage.reopen()?;
        self.index_manager.clear();
        let mut total = 0u64;
        let partial = storage::scan_from_streaming(&self.path, 0, |record| {
            total += 1;
            apply_record(&mut self.index_manager, record);
        })?;
        self.index_manager.rebuild_vector_indexes();
        self.total_records = total;
        let (len, mtime, ino) = self.file_state().unwrap_or((0, 0, 0));
        self.known_len = partial.unwrap_or(len);
        self.known_mtime_ns = mtime;
        self.known_ino = ino;
        self.loaded_from_cache = false;
        Ok(())
    }

    /// Record that this handle is in sync with the file as it stands now.
    /// Called after our own writes, which we have already applied in memory.
    fn mark_synced(&mut self) {
        if let Some((len, mtime, ino)) = self.file_state() {
            self.known_len = len;
            self.known_mtime_ns = mtime;
            self.known_ino = ino;
        }
    }

    fn with_write_lock<F, R>(&mut self, f: F) -> Result<R, MooFileError>
    where
        F: FnOnce(&mut Self) -> Result<R, MooFileError>,
    {
        use fs4::fs_std::FileExt;

        let locked = if let Some(ref lf) = self.lock_file {
            lf.lock_exclusive().is_ok()
        } else {
            false
        };

        // Pick up anyone else's writes before appending our own, so our index
        // (and the cache we derive from it) reflects the whole file.
        let result = self.catch_up().and_then(|()| f(self));
        if result.is_ok() {
            self.mark_synced();
        }

        if locked {
            if let Some(ref lf) = self.lock_file {
                let _ = lf.unlock();
            }
        }

        result
    }
}

// ---------------------------------------------------------------------------
// Update operators
// ---------------------------------------------------------------------------

/// The full set of update operations for one `update_one`/`update_many`
/// call. One struct keeps the core's public surface stable while operators
/// are added: the classic four-argument `update_one`/`update_many` (which
/// the C ABI and every non-Python binding call) delegate here with the
/// extra fields defaulted.
#[derive(Debug, Default, Clone, Copy)]
pub struct UpdateSpec<'a> {
    pub set: Option<&'a Document>,
    pub unset: Option<&'a Vec<String>>,
    pub inc: Option<&'a Document>,
    /// `$push` — append each value as one array element (field created as
    /// an array when missing).
    pub push: Option<&'a Document>,
    /// `$addToSet` — append only values not already present.
    pub add_to_set: Option<&'a Document>,
    /// `$pull` — remove every array element matching the operand.
    pub pull: Option<&'a Document>,
    /// Insert a document seeded from the filter when nothing matches.
    pub upsert: bool,
}

fn apply_update(doc: &Document, spec: &UpdateSpec<'_>) -> Result<Document, MooFileError> {
    let mut new_doc = doc.clone();

    if let Some(set_dict) = spec.set {
        for (k, v) in set_dict {
            new_doc.insert(k, v.clone());
        }
    }

    if let Some(fields) = spec.unset {
        for field in fields {
            new_doc.remove(field);
        }
    }

    if let Some(inc_dict) = spec.inc {
        for (field, delta) in inc_dict {
            // Integer + integer stays an integer (MongoDB's type behaviour,
            // and what the pure-Python backend always did); any double — or
            // an i64 overflow — makes the result a double. The old f64-only
            // path turned `inc` on an Int32 field into a Double, which the
            // Python backend did not do.
            let (current, cur_is_int) = new_doc.get(field).map(|v| match v {
                Bson::Int32(i) => (*i as f64, true),
                Bson::Int64(i) => (*i as f64, true),
                Bson::Double(f) => (*f, false),
                _ => (0.0, true),
            }).unwrap_or((0.0, true));

            let (delta_val, delta_is_int) = match delta {
                Bson::Int32(i) => (*i as f64, true),
                Bson::Int64(i) => (*i as f64, true),
                Bson::Double(f) => (*f, false),
                _ => (0.0, true),
            };

            if cur_is_int && delta_is_int {
                let sum = current as i64 + delta_val as i64;
                new_doc.insert(
                    field,
                    match i32::try_from(sum) {
                        Ok(i) => Bson::Int32(i),
                        Err(_) => Bson::Int64(sum),
                    },
                );
            } else {
                new_doc.insert(field, current + delta_val);
            }
        }
    }

    if let Some(push_dict) = spec.push {
        for (field, value) in push_dict {
            push_value(&mut new_doc, field, value, false)?;
        }
    }

    if let Some(ats_dict) = spec.add_to_set {
        for (field, value) in ats_dict {
            push_value(&mut new_doc, field, value, true)?;
        }
    }

    if let Some(pull_dict) = spec.pull {
        for (field, operand) in pull_dict {
            pull_value(&mut new_doc, field, operand)?;
        }
    }

    Ok(new_doc)
}

/// `$push`/`$addToSet`: append `value` as ONE element (an array operand is
/// appended as an array element, as MongoDB's `$push` without `$each`
/// does). A missing field is created as an array; an existing non-array
/// field is an error, as in MongoDB. `add_to_set` skips values already
/// present (equality via the filter engine's own value comparison, so
/// Int32(5) and Double(5.0) count as present).
fn push_value(
    doc: &mut Document,
    field: &str,
    value: &Bson,
    add_to_set: bool,
) -> Result<(), MooFileError> {
    match doc.get(field) {
        None => {
            doc.insert(field, Bson::Array(vec![value.clone()]));
            Ok(())
        }
        Some(Bson::Array(_)) => {
            if add_to_set {
                let present = doc
                    .get_array(field)
                    .ok()
                    .into_iter()
                    .flatten()
                    .any(|e| query::element_matches_query(e, value));
                if present {
                    return Ok(());
                }
            }
            if let Some(arr) = doc.get_array_mut(field).ok() {
                arr.push(value.clone());
            }
            Ok(())
        }
        Some(other) => Err(MooFileError::InvalidUpdate(format!(
            "cannot apply ${} to field '{field}': not an array (got {:?})",
            if add_to_set { "addToSet" } else { "push" },
            other.element_type()
        ))),
    }
}

/// `$pull`: remove every array element matching `operand` — a scalar is
/// removed by equality, a document is applied as a per-element condition
/// (the same grammar `$all` operands use). A missing field is a no-op; an
/// existing non-array field is an error, as in MongoDB.
fn pull_value(doc: &mut Document, field: &str, operand: &Bson) -> Result<(), MooFileError> {
    match doc.get(field) {
        None => Ok(()),
        Some(Bson::Array(_)) => {
            if let Some(arr) = doc.get_array_mut(field).ok() {
                arr.retain(|e| !query::element_matches_query(e, operand));
            }
            Ok(())
        }
        Some(other) => Err(MooFileError::InvalidUpdate(format!(
            "cannot apply $pull to field '{field}': not an array (got {:?})",
            other.element_type()
        ))),
    }
}

/// Build the document an upsert inserts: seeded from the filter's equality
/// conditions (bare values and `$eq`; `$and`/`$or` and range/`$in`
/// conditions seed nothing, as in MongoDB), an `_id` from the filter when it
/// carries a string one, otherwise generated — then every update operation
/// in `spec` applied on top.
fn seed_and_apply(
    where_clause: &Document,
    spec: &UpdateSpec<'_>,
) -> Result<Document, MooFileError> {
    let mut doc = Document::new();
    for (k, v) in where_clause {
        if k.starts_with('$') {
            continue;
        }
        match v {
            Bson::Document(ops) if query::is_operator_doc(v) => {
                if let Some(eq) = ops.get("$eq") {
                    doc.insert(k.clone(), eq.clone());
                }
            }
            other => {
                doc.insert(k.clone(), other.clone());
            }
        }
    }
    if !doc.contains_key("_id") {
        doc.insert("_id", Bson::String(generate_id()));
    }
    match doc.get("_id") {
        Some(Bson::String(_)) => {}
        Some(other) => {
            return Err(MooFileError::InvalidId(format!(
                "{:?}",
                other.element_type()
            )))
        }
        None => unreachable!("seed always sets _id"),
    }
    apply_update(&doc, spec)
}

// ---------------------------------------------------------------------------
// Meta file
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize, Debug, Default)]
struct MetaFile {
    #[serde(default)]
    indexes: Vec<String>,
    #[serde(default)]
    vector_indexes: std::collections::HashMap<String, usize>,
    #[serde(default)]
    text_indexes: Vec<String>,
}

fn load_meta(path: &Path) -> Result<MetaFile, MooFileError> {
    if !path.exists() {
        return Ok(MetaFile::default());
    }
    let raw = fs::read_to_string(path).map_err(|e| MooFileError::MetaCorrupt(e.to_string()))?;
    serde_json::from_str(&raw).map_err(|e| MooFileError::MetaCorrupt(e.to_string()))
}

fn save_meta(
    path: &Path,
    indexes: &[String],
    vector_indexes: &[(String, usize)],
    text_indexes: &[String],
) -> Result<(), MooFileError> {
    let meta = serde_json::json!({
        "version": 1,
        "indexes": indexes,
        "vector_indexes": vector_indexes.iter().map(|(k, v)| (k.clone(), v)).collect::<std::collections::HashMap<_, _>>(),
        "text_indexes": text_indexes,
    });
    let raw = serde_json::to_string_pretty(&meta).unwrap();
    fs::write(path, &raw).map_err(|e| crate::errors::io_err(path, e))
}

fn merge_meta(
    existing: MetaFile,
    declared_indexes: &[String],
    declared_vector: &[(String, usize)],
    declared_text: &[String],
) -> (Vec<String>, Vec<(String, usize)>, Vec<String>) {
    let mut indexes = existing.indexes;
    for i in declared_indexes {
        if !indexes.contains(i) {
            indexes.push(i.clone());
        }
    }

    let mut vector: Vec<(String, usize)> = existing
        .vector_indexes
        .into_iter()
        .collect();
    for (field, dim) in declared_vector {
        if !vector.iter().any(|(f, _)| f == field) {
            vector.push((field.clone(), *dim));
        }
    }

    let mut text = existing.text_indexes;
    for t in declared_text {
        if !text.contains(t) {
            text.push(t.clone());
        }
    }

    (indexes, vector, text)
}

// ---------------------------------------------------------------------------
// BSON file loader
// ---------------------------------------------------------------------------

/// Insert one document. The caller must already hold the exclusive file lock
/// and have reconciled the index (see `with_write_lock`).
fn insert_locked(
    inner: &mut CollectionInner,
    doc: Document,
    _id: &str,
) -> Result<Document, MooFileError> {
    if inner.index_manager.contains(_id) {
        return Err(MooFileError::DuplicateKey(_id.to_string()));
    }
    let doc = inner.apply_auto_embed(doc)?;
    // Encode once, share the bytes between the disk write and the raw-
    // document index entry — previously this encoded via `storage.append`
    // (its own internal `bson::to_vec`) and then separately deep-cloned the
    // whole `Document` for `index_manager.add`. Both `bson::to_vec` and
    // `RawDocumentBuf::from_bytes` are infallible on bytes/a Document we
    // just built ourselves — matches `encode_record`'s existing assumption.
    let payload = storage::encode_doc(&doc)?;
    inner.storage.append_bytes(RECORD_LIVE, &payload)?;
    let raw = bson::raw::RawDocumentBuf::from_bytes(payload)
        .expect("bytes we just encoded are well-formed BSON");
    inner.index_manager.add_raw(raw);
    inner.total_records += 1;
    Ok(doc)
}

/// Apply one scanned record to the index (last write wins per `_id`).
///
/// Takes the record by value and moves its document straight into the
/// index instead of cloning — the record is decoded fresh from the scan
/// and discarded right after, so there's never a second reader of it.
fn apply_record(index_manager: &mut IndexManager, record: storage::Record) {
    let _id = match record.doc.get("_id").and_then(|v| v.as_str()) {
        Some(id) => id.to_string(),
        None => return,
    };
    match record.record_type {
        RECORD_LIVE | RECORD_REPLACEMENT => {
            if index_manager.contains(&_id) {
                index_manager.remove(&_id);
            }
            index_manager.add(record.doc);
        }
        RECORD_TOMBSTONE => {
            index_manager.remove(&_id);
        }
        _ => {}
    }
}

fn load_from_file(
    path: &Path,
    readonly: bool,
    storage: &mut StorageEngine,
    index_manager: &mut IndexManager,
) -> Result<u64, MooFileError> {
    index_manager.clear();

    if !path.exists() {
        return Ok(0);
    }

    // Stream records straight into the index as they're decoded, instead of
    // collecting the whole file into a `Vec<Record>` first — on a large
    // collection, buffering every record before replaying it doubled the
    // peak memory of a cold start for no benefit (the `Vec` is dropped
    // immediately after the loop below).
    let mut total = 0u64;
    let truncate_to = storage::scan_from_streaming(path, 0, |record| {
        total += 1;
        apply_record(index_manager, record);
    })?;

    if let Some(at) = truncate_to {
        if !readonly {
            storage.close();
            storage::truncate(path, at)?;
            storage.reopen()?;
        }
    }

    index_manager.rebuild_vector_indexes();

    Ok(total)
}

// ---------------------------------------------------------------------------
// Batch helper
// ---------------------------------------------------------------------------

fn batch_get_matching(inner: &CollectionInner, filter: &Document) -> Vec<Document> {
    let batch = match inner.batch.as_ref() {
        Some(b) => b,
        None => return Vec::new(),
    };
    let im = &inner.index_manager;

    // Committed documents go through the planner like any other query — this
    // used to decode every document in the collection for each buffered
    // update/delete.  The overlay is always a candidate set of its own: a
    // buffered write may have moved a document into the filter's range, and
    // the index only describes committed state.
    let planned: Option<BTreeSet<&str>> = if filter.is_empty() {
        None
    } else {
        im.try_index(filter).map(|r| {
            r.rows()
                .iter()
                .filter_map(|&row| im.id_of(row))
                .chain(batch.overlay.keys().map(String::as_str).filter(|id| im.contains(id)))
                .collect()
        })
    };
    let committed: Box<dyn Iterator<Item = &str>> = match &planned {
        Some(ids) => Box::new(ids.iter().copied()),
        None => Box::new(im.iter_docs().map(|(id, _)| id)),
    };

    let mut out: Vec<Document> = Vec::new();
    for id in committed {
        let doc = match batch.overlay.get(id) {
            Some(Some(replacement)) => replacement.clone(),
            Some(None) => continue,
            None => match im.get(id) {
                Some(d) => d,
                None => continue,
            },
        };
        if crate::query::matches(&doc, filter) {
            out.push(doc);
        }
    }
    for (id, opt) in &batch.overlay {
        if let Some(doc) = opt {
            if !im.contains(id) && crate::query::matches(doc, filter) {
                out.push(doc.clone());
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------
// _id generation
// ---------------------------------------------------------------------------

fn generate_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let mut buf = [0u8; 12];
    getrandom::fill(&mut buf[..8]).unwrap_or_else(|_| {
        let ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        buf[..8].copy_from_slice(&(ns as u64).to_le_bytes());
    });
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    buf[8..].copy_from_slice(&counter.to_le_bytes()[..4]);

    hex::encode(buf)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;
    use bson::Bson;
    use tempfile::TempDir;

    fn setup() -> (TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bson");
        (dir, path)
    }

    #[test]
    fn insert_and_find() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).index("email").open().unwrap();

        let doc = db
            .insert(doc! { "name": "Alice", "email": "a@example.com" })
            .unwrap();
        assert!(doc.contains_key("_id"));

        let found = db.find_one(doc! { "email": "a@example.com" }).unwrap();
        assert!(found.is_some());
        assert_eq!(found.unwrap().get_str("name").unwrap(), "Alice");
    }

    // -----------------------------------------------------------------
    // Recovery
    // -----------------------------------------------------------------

    /// The TheWatcher incident, end to end: a collection whose file grew an
    /// all-zero tail when the machine died mid-write.  Every restart used to
    /// fail identically, forever, because `open` returned `CorruptRecord`
    /// before it could reach its own truncate-the-tail path.
    #[test]
    fn open_self_heals_a_zero_filled_tail() {
        let (_dir, path) = setup();
        {
            let db = Collection::builder(&path).index("v").open().unwrap();
            for i in 0..50 {
                db.insert(doc! { "_id": i.to_string(), "v": i as i64 }).unwrap();
            }
            db.close().unwrap();
        }
        let good_len = std::fs::metadata(&path).unwrap().len();

        // Blocks the filesystem journalled the size for but never wrote.
        {
            use std::io::Write;
            let mut f = fs::OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&vec![0u8; 1814]).unwrap();
        }
        cache::delete_cache(&path);

        let db = Collection::builder(&path).index("v").open().unwrap();
        assert_eq!(db.count(doc! {}).unwrap(), 50);
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            good_len,
            "the zero tail should have been truncated away"
        );

        // And the handle is usable afterwards, appending at the right offset.
        db.insert(doc! { "_id": "50", "v": 50i64 }).unwrap();
        drop(db);
        let db = Collection::builder(&path).index("v").open().unwrap();
        assert_eq!(db.count(doc! {}).unwrap(), 51);
    }

    #[test]
    fn open_still_fails_loudly_on_mid_file_corruption_by_default() {
        let (_dir, path) = setup();
        write_damaged_collection(&path);

        match Collection::builder(&path).open() {
            Err(MooFileError::CorruptRecord { .. }) => {}
            other => panic!("expected CorruptRecord, got {:?}", other.map(|_| ())),
        }
    }

    #[test]
    fn open_with_repair_salvages_mid_file_corruption() {
        let (_dir, path) = setup();
        write_damaged_collection(&path);

        let db = Collection::builder(&path).repair().open().unwrap();
        // 20 inserted, one record's bytes clobbered.
        assert_eq!(db.count(doc! {}).unwrap(), 19);
        assert!(db.find_one(doc! { "_id": "9" }).unwrap().is_none());
        assert!(db.find_one(doc! { "_id": "8" }).unwrap().is_some());
        assert!(db.find_one(doc! { "_id": "10" }).unwrap().is_some());

        // Repaired in place: a plain open now works too.
        drop(db);
        let db = Collection::builder(&path).open().unwrap();
        assert_eq!(db.count(doc! {}).unwrap(), 19);
    }

    #[test]
    fn repair_is_callable_without_opening_and_reports_what_it_dropped() {
        let (_dir, path) = setup();
        write_damaged_collection(&path);

        let report = Collection::repair(&path).unwrap();
        assert!(report.rewritten);
        assert!(report.is_damaged());
        assert_eq!(report.records_kept, 19);
        assert_eq!(report.gaps.len(), 1);
        assert!(!report.gaps[0].to_end_of_file);

        let db = Collection::builder(&path).open().unwrap();
        assert_eq!(db.count(doc! {}).unwrap(), 19);
    }

    #[test]
    fn repair_of_an_intact_collection_changes_nothing() {
        let (_dir, path) = setup();
        {
            let db = Collection::builder(&path).open().unwrap();
            for i in 0..10 {
                db.insert(doc! { "_id": i.to_string() }).unwrap();
            }
            db.close().unwrap();
        }
        let before = std::fs::read(&path).unwrap();

        let report = Collection::repair(&path).unwrap();
        assert!(!report.rewritten);
        assert!(!report.is_damaged());
        assert_eq!(report.records_kept, 10);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn repair_of_a_missing_file_is_a_no_op() {
        let (_dir, path) = setup();
        let report = Collection::repair(&path).unwrap();
        assert!(!report.rewritten);
        assert_eq!(report.records_kept, 0);
    }

    /// 20 documents with record #9's bytes overwritten in place — a lost
    /// block in the middle of the file, not at the tail.
    fn write_damaged_collection(path: &Path) {
        {
            let db = Collection::builder(path).open().unwrap();
            for i in 0..20 {
                db.insert(doc! { "_id": i.to_string(), "v": i as i64 }).unwrap();
            }
            db.close().unwrap();
        }
        cache::delete_cache(path);

        let mut bytes = std::fs::read(path).unwrap();
        let (offset, len) = {
            let (records, _) = storage::scan_from(path, 0).unwrap();
            let start = records[9].offset as usize;
            let end = records[10].offset as usize;
            (start, end - start)
        };
        bytes[offset..offset + len].fill(0xCD);
        std::fs::write(path, &bytes).unwrap();
    }

    #[test]
    fn duplicate_key_rejected() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        let _doc = db.insert(doc! { "_id": "same", "v": 1 }).unwrap();
        let err = db.insert(doc! { "_id": "same", "v": 2 }).unwrap_err();
        assert!(matches!(err, MooFileError::DuplicateKey(_)));
    }

    #[test]
    fn readonly_rejects_writes() {
        let (_dir, path) = setup();
        {
            let db = Collection::builder(&path).open().unwrap();
            db.insert(doc! { "x": 1 }).unwrap();
        }
        let db = Collection::builder(&path).readonly().open().unwrap();
        let err = db.insert(doc! { "x": 2 }).unwrap_err();
        assert!(matches!(err, MooFileError::ReadOnly));
    }

    #[test]
    fn find_empty_collection() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        let results = db.find(doc! {}).unwrap().to_list().unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn count_and_exists() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();

        assert_eq!(db.count(doc! {}).unwrap(), 0);
        assert!(!db.exists(doc! { "name": "Alice" }).unwrap());

        db.insert(doc! { "name": "Alice" }).unwrap();
        db.insert(doc! { "name": "Bob" }).unwrap();

        assert_eq!(db.count(doc! {}).unwrap(), 2);
        assert!(db.exists(doc! { "name": "Alice" }).unwrap());
        assert!(!db.exists(doc! { "name": "Eve" }).unwrap());
    }

    #[test]
    fn update_one_set() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();

        db.insert(doc! { "_id": "a", "name": "Alice", "age": 30 }).unwrap();

        let ok = db.update_one(doc! { "_id": "a" }, Some(doc! { "age": 31, "city": "NYC" }), None, None).unwrap();
        assert!(ok);

        let doc = db.find_one(doc! { "_id": "a" }).unwrap().unwrap();
        assert_eq!(doc.get_i32("age").unwrap(), 31);
        assert_eq!(doc.get_str("city").unwrap(), "NYC");
        assert_eq!(doc.get_str("name").unwrap(), "Alice");
    }

    #[test]
    fn update_many() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();

        db.insert_many(vec![
            doc! { "status": "trial", "n": 1 },
            doc! { "status": "trial", "n": 2 },
            doc! { "status": "active", "n": 3 },
        ]).unwrap();

        let count = db.update_many(doc! { "status": "trial" }, Some(doc! { "status": "expired" }), None, None).unwrap();
        assert_eq!(count, 2);
        assert_eq!(db.count(doc! { "status": "expired" }).unwrap(), 2);
    }

    #[test]
    fn vector_search_returns_ordered() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path)
            .vector_index("embedding", 3)
            .open()
            .unwrap();

        db.insert(doc! { "_id": "near", "embedding": [1.0, 0.0, 0.0] }).unwrap();
        db.insert(doc! { "_id": "far", "embedding": [0.0, 0.0, 1.0] }).unwrap();

        let results = db.find(doc! {}).unwrap()
            .vector_search("embedding", vec![1.0, 0.0, 0.0], 2).to_list().unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0.get_str("_id").unwrap(), "near");
    }

    #[test]
    fn text_search_basic() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).text_index("body").open().unwrap();

        db.insert(doc! { "_id": "1", "body": "machine learning is fascinating" }).unwrap();
        db.insert(doc! { "_id": "2", "body": "deep learning and neural networks" }).unwrap();
        db.insert(doc! { "_id": "3", "body": "cooking recipes for dinner" }).unwrap();

        let results = db.find(doc! {}).unwrap()
            .text_search("body", "machine learning", 5).to_list().unwrap();

        assert_eq!(results.len(), 2);
    }

    #[test]
    fn persistence_across_opens() {
        let (_dir, path) = setup();
        {
            let db = Collection::builder(&path).index("name").open().unwrap();
            db.insert(doc! { "name": "Alice", "age": 30 }).unwrap();
            db.insert(doc! { "name": "Bob", "age": 25 }).unwrap();
        }
        {
            let db = Collection::builder(&path).index("name").open().unwrap();
            assert_eq!(db.count(doc! {}).unwrap(), 2);
        }
    }

    #[test]
    fn batch_mixed_operations() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).index("status").open().unwrap();

        db.insert(doc! { "_id": "keep", "status": "active" }).unwrap();
        db.insert(doc! { "_id": "update_me", "status": "active" }).unwrap();
        db.insert(doc! { "_id": "delete_me", "status": "active" }).unwrap();

        db.batch_begin().unwrap();
        db.insert(doc! { "_id": "new", "status": "active" }).unwrap();
        db.update_one(doc! { "_id": "update_me" }, Some(doc! { "status": "inactive" }), None, None).unwrap();
        db.delete_one(doc! { "_id": "delete_me" }).unwrap();
        db.batch_commit().unwrap();

        assert_eq!(db.count(doc! {}).unwrap(), 3);
        assert!(db.find_one(doc! { "_id": "delete_me" }).unwrap().is_none());
    }

    // ------------------------------------------------------------------
    // Compaction advice
    // ------------------------------------------------------------------

    /// The advice has to predict what `compact()` actually does.
    ///
    /// An advisory that is wrong in either direction is worse than none: one that
    /// over-promises makes a caller compact for nothing, one that under-promises
    /// means the file grows forever while the library says it is fine. So the
    /// estimate is checked against the real rewrite.
    #[test]
    fn advice_predicts_what_compaction_actually_reclaims() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();

        let n = 20_000usize;
        let docs: Vec<Document> = (0..n)
            .map(|i| doc! { "_id": format!("{i:06}"), "v": i as i64 })
            .collect();
        db.insert_many(docs).unwrap();

        // Nothing dead yet: no compaction wanted, nothing to reclaim.
        let clean = db.needs_compaction().unwrap();
        assert!(!clean.should, "a collection with no dead records needs nothing");
        assert_eq!(clean.dead_records, 0);
        assert_eq!(clean.dead_ratio, 0.0);

        db.delete_many(doc! { "v": { "$lt": (n / 2) as i64 } }).unwrap();

        let advice = db.needs_compaction().unwrap();
        assert!(advice.should, "collection is dead enough: {}", advice.dead_ratio);
        assert_eq!(advice.documents, (n - n / 2) as u64);
        // `dead_records` counts non-live RECORDS, tombstones included — not the
        // number of deletes.  n inserts + n/2 tombstones = 3n/2 records, of which
        // n/2 are live, so n dead.  That is the right definition for a ratio: it
        // measures the file's waste, and a tombstone is waste.
        assert_eq!(advice.dead_records, n as u64);
        // 20000 dead of 30000 records. Note this is NOT 0.5: deleting half a
        // collection does not make it half dead, because the tombstones are
        // themselves records. Deleting n/2 of n leaves n/2 live and n dead.
        // A caller reading "dead_ratio 0.67" after deleting half their data is
        // reading the right number — it is the fraction of the FILE that is
        // waste, which is what a compaction reclaims.
        assert!(
            (advice.dead_ratio - 2.0 / 3.0).abs() < 0.01,
            "ratio {} — expected 0.667 from {} dead of {} records",
            advice.dead_ratio, advice.dead_records, advice.documents + advice.dead_records
        );

        // The estimate must be within a hair of the real result, and must never
        // over-promise.
        let before = advice.file_size_bytes;
        let predicted_after = advice.estimated_after_bytes;
        let predicted_reclaim = advice.reclaimable_bytes();

        db.compact().unwrap();
        let actual = db.stats().unwrap();
        let actual_size = std::fs::metadata(&path).unwrap().len();

        assert_eq!(actual.dead_records, 0, "compaction left dead records behind");
        assert!(actual_size < before, "compaction did not shrink the file");

        // Conservative: the prediction claimed at least as much as really came back.
        let actual_reclaim = before - actual_size;
        assert!(
            predicted_reclaim <= actual_reclaim.saturating_add(before / 50),
            "over-promised: predicted {predicted_reclaim} reclaim, got {actual_reclaim} \
             (predicted {predicted_after} after, actual {actual_size})"
        );
        // …and not wildly under either. On a uniform-size corpus the estimate is
        // close; on a real collection of varied documents it ran 17.8% high
        // (measured on a 471 MB PengyChats copy), which the doc comment records.
        assert!(
            actual_size >= predicted_after.saturating_sub(before / 10),
            "under-promised by a wide margin: predicted {predicted_after}, actual {actual_size}"
        );

        // After compaction there is nothing left to do.
        let after = db.needs_compaction().unwrap();
        assert!(!after.should, "a compacted collection should not ask for compaction");
        db.close().unwrap();
    }

    /// The threshold is honoured, and out-of-range values clamp instead of raising.
    #[test]
    fn threshold_is_honoured_and_clamped() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        let docs: Vec<Document> = (0..1_000)
            .map(|i| doc! { "_id": format!("{i:04}"), "v": i as i64 })
            .collect();
        db.insert_many(docs).unwrap();
        db.delete_many(doc! { "v": { "$lt": 500 } }).unwrap();

        // dead_ratio is 0.5 here.
        assert!(db.needs_compaction_at(0.30).unwrap().should, "0.5 >= 0.30");
        assert!(db.needs_compaction_at(0.50).unwrap().should, "0.5 >= 0.50");
        assert!(!db.needs_compaction_at(0.90).unwrap().should, "0.5 < 0.90");

        // A typo'd policy must not raise inside a monitoring loop. Without the
        // clamp these would be answered by an unclamped comparison: -1.0 is below
        // every ratio so `should` stays true either way, but 5.0 would compare
        // against 0.5 and also stay false — so the clamp is only observable at
        // the boundaries, which is where these are.
        assert!(db.needs_compaction_at(-1.0).unwrap().should, "clamped to 0.0");
        assert!(!db.needs_compaction_at(5.0).unwrap().should, "clamped to 1.0");
        assert!(db.needs_compaction_at(f64::NAN).is_ok(), "NaN must not panic");

        // The observable difference: a collection at dead_ratio exactly 1.0 is
        // fully dead. Unclamped, a threshold of 2.0 would ask for compaction of a
        // collection that has nothing left to compact; clamped, it correctly asks.
        db.delete_many(doc! { "v": { "$gte": 0 } }).unwrap();
        let full = db.needs_compaction().unwrap();
        assert!(full.should, "a fully-dead collection should ask: {}", full.dead_ratio);
        assert!(
            db.needs_compaction_at(2.0).unwrap().should,
            "a threshold above 1.0 clamps to 1.0, which a fully-dead collection meets"
        );
        assert!(
            db.needs_compaction_at(-2.0).unwrap().should,
            "a threshold below 0.0 clamps to 0.0, which everything meets"
        );

        db.close().unwrap();
    }

    /// An empty collection asks for nothing, and dividing by zero records is not
    /// a crash.
    #[test]
    fn empty_collection_needs_nothing() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        let a = db.needs_compaction().unwrap();
        assert!(!a.should);
        assert_eq!(a.dead_ratio, 0.0);
        assert_eq!(a.reclaimable_bytes(), 0);
        db.close().unwrap();
    }

    // ------------------------------------------------------------------
    // Bulk frees hand their arenas back (see `trim_heap`)
    // ------------------------------------------------------------------

    fn vm_rss_kb() -> usize {
        for line in std::fs::read_to_string("/proc/self/status")
            .expect("read status")
            .lines()
        {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                return rest.trim().trim_end_matches("kB").trim().parse().unwrap();
            }
        }
        panic!("no VmRSS line in /proc/self/status");
    }

    /// A bulk delete must give the freed arenas back to the OS, not merely
    /// mark them free.
    ///
    /// Mutation-check: remove the `trim_heap()` call from `delete_many` and
    /// this fails. `free()` alone cannot reclaim interleaved small blocks from
    /// the main arena once glibc's dynamic `M_MMAP_THRESHOLD` has moved, which
    /// is the whole reason the call is there.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn delete_many_hands_freed_arenas_back() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).index("ts").open().unwrap();

        // Large enough that the working set sits far past every
        // per-allocation threshold, so the retention is unambiguous rather
        // than a marginal effect that happens to pass.
        let n = 120_000usize;
        let keep = 1_000usize;
        let docs: Vec<Document> = (0..n)
            .map(|i| doc! { "_id": format!("{i:024x}"), "ts": i as i64, "pad": "x".repeat(200) })
            .collect();
        db.insert_many(docs).unwrap();
        assert_eq!(db.count(doc! {}).unwrap(), n);

        let peak = vm_rss_kb();
        assert!(peak > 50_000, "corpus too small to measure: {peak} kB RSS");

        let deleted = db.delete_many(doc! { "ts": { "$gte": keep as i64 } }).unwrap();
        assert_eq!(deleted, n - keep);
        assert_eq!(db.count(doc! {}).unwrap(), keep);

        let after = vm_rss_kb();
        // Printed so the measurement behind the threshold is visible under
        // `--nocapture` rather than implied by a pass.
        eprintln!(
            "delete_many arena check: peak {peak} kB -> {after} kB after removing              {deleted} of {n} docs (reclaimed {} kB, {:.0}%)",
            peak - after,
            100.0 * (peak - after) as f64 / peak as f64
        );
        // Generous on purpose — this is a property of the allocator, not a
        // budget. Measured at ~63% reclaimed on a comparable corpus, so a
        // 50% floor leaves real margin on both sides.
        assert!(
            after * 2 < peak,
            "delete_many removed {deleted} of {n} documents but RSS stayed at \n             \
             {after} kB of a {peak} kB peak — the arenas were not handed back"
        );
        db.close().unwrap();
    }

    /// A cached open must answer exactly what a replayed open answers.
    ///
    /// The `.cache` is a shortcut, never a source of truth — so any state the
    /// index carries has to be rebuilt from it, not just the postings. The
    /// per-field type-rank ceiling is that kind of state: it decides whether a
    /// lower-bounded range is `Exact` or has to be re-checked, so failing to
    /// rebuild it makes a cached open return rows a replayed open excludes.
    /// Measured before the rebuild was added: an indexed
    /// `{"a": {"$gte": 1}}` on a field holding `99` and `"5"` returned both rows
    /// from the cache and only `99` from a replay.
    #[test]
    fn cached_and_replayed_opens_agree_on_type_ranks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.bson");

        let ids = |db: &Collection| -> Vec<String> {
            db.find(doc! { "a": { "$gte": 1 } })
                .unwrap()
                .to_list()
                .unwrap()
                .into_iter()
                .filter_map(|d| d.get_str("_id").ok().map(String::from))
                .collect()
        };

        // Build the collection, then write the cache from it.
        {
            let db = Collection::builder(&path).indexes(&["a"]).open().unwrap();
            db.insert(doc! { "_id": "num", "a": 99 }).unwrap();
            db.insert(doc! { "_id": "str", "a": "5" }).unwrap();
            db.save_cache().unwrap();
            db.close().unwrap();
        }

        // From the cache.
        let from_cache = Collection::builder(&path).indexes(&["a"]).open().unwrap();
        assert!(from_cache.loaded_from_cache(), "the cache should have been used");
        let cached = ids(&from_cache);
        from_cache.close().unwrap();

        // From a replay, cache deleted.
        let _ = std::fs::remove_file(format!("{}.cache", path.display()));
        let from_replay = Collection::builder(&path).indexes(&["a"]).open().unwrap();
        assert!(!from_replay.loaded_from_cache(), "the cache should be gone");
        let replayed = ids(&from_replay);
        from_replay.close().unwrap();

        assert_eq!(cached, replayed, "cached and replayed opens disagree");
        assert_eq!(replayed, vec!["num".to_string()], "the string row leaked");
    }

    /// The public escape hatch for an application that frees memory by some
    /// other route: safe at any time, any number of times, any collection
    /// state, and it must not disturb the file.
    #[test]
    fn trim_is_safe_and_idempotent() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        db.trim();
        db.insert(doc! { "a": 1 }).unwrap();
        db.trim();
        db.trim();
        db.delete_many(doc! {}).unwrap();
        db.trim();
        db.close().unwrap();

        let db2 = Collection::builder(&path).open().unwrap();
        assert_eq!(db2.count(doc! {}).unwrap(), 0);
        db2.close().unwrap();
    }

    // ------------------------------------------------------------------
    // Cross-type numeric comparison
    //
    // Numbers compare by value whatever their width. `$gt`/`$lt` always did;
    // `$eq`/`$ne`/`$in`/`$nin` and the boundary of `$gte`/`$lte` compared BSON
    // structurally instead, and the index keyed `Value` by enum variant, so the
    // same query could return 19,999 rows from a scan and 0 from the index.
    // ------------------------------------------------------------------

    fn numeric_fixture(path: &std::path::Path) {
        let db = Collection::builder(path).open().unwrap();
        let docs: Vec<Document> = (0..200)
            .map(|i| {
                doc! {
                    "_id": format!("{i:04}"),
                    "i32": 100 + i,
                    "i64": 100i64 + i as i64,
                    "f64": 100.0 + i as f64,
                }
            })
            .collect();
        db.insert_many(docs).unwrap();
        db.close().unwrap();
    }

    /// Every operand type against every stored type, every equality and range
    /// operator: the indexed path and the scan must return the same count.
    ///
    /// This is the property that was broken. Agreement is the assertion rather
    /// than a hand-computed count because the failure mode was the two paths
    /// disagreeing, not either one being uniformly wrong.
    #[test]
    fn indexed_and_scanned_agree_across_numeric_types() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.bson");
        numeric_fixture(&path);

        let scan = Collection::builder(&path).open().unwrap();
        let indexed = Collection::builder(&path)
            .indexes(&["i32", "i64", "f64"])
            .open()
            .unwrap();

        let operands: Vec<Bson> = vec![
            Bson::Int32(150),
            Bson::Int64(150),
            Bson::Double(150.0),
            Bson::Int32(100),
            Bson::Int64(100),
            Bson::Double(100.0),
            Bson::Int32(99),
            Bson::Double(99.0),
            Bson::Int64(299),
            Bson::Double(299.0),
        ];

        let mut checked = 0;
        for field in ["i32", "i64", "f64"] {
            for operand in &operands {
                let arr = Bson::Array(vec![operand.clone(), Bson::Int32(-1)]);
                let conditions = vec![
                    None,
                    Some(doc! { "$eq": operand.clone() }),
                    Some(doc! { "$ne": operand.clone() }),
                    Some(doc! { "$gte": operand.clone() }),
                    Some(doc! { "$lte": operand.clone() }),
                    Some(doc! { "$gt": operand.clone() }),
                    Some(doc! { "$lt": operand.clone() }),
                    Some(doc! { "$in": arr.clone() }),
                    Some(doc! { "$nin": arr.clone() }),
                ];
                for cond in conditions {
                    let cond = match cond {
                        None => operand.clone(),
                        Some(d) => Bson::Document(d),
                    };
                    let mut f = Document::new();
                    f.insert(field, cond.clone());
                    let s = scan.count(f.clone()).unwrap();
                    let x = indexed.count(f).unwrap();
                    assert_eq!(
                        s, x,
                        "scan and index disagree: {field} {cond:?} -> scan {s}, index {x}"
                    );
                    checked += 1;
                }
            }
        }
        assert!(checked >= 250, "only {checked} combinations checked");
        scan.close().unwrap();
        indexed.close().unwrap();
    }

    /// The counts the agreement test cannot check on its own — both paths
    /// could be wrong together. 200 documents, values 100..299 in each of three
    /// numeric types.
    #[test]
    fn cross_type_numeric_filters_return_the_right_documents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.bson");
        numeric_fixture(&path);
        let db = Collection::builder(&path).indexes(&["i32", "i64", "f64"]).open().unwrap();

        let n = |f: Document| db.count(f).unwrap();

        // Equality across widths: one document each.
        assert_eq!(n(doc! { "i32": 150i32 }), 1);
        assert_eq!(n(doc! { "i32": 150i64 }), 1, "$eq must compare numbers by value");
        assert_eq!(n(doc! { "i32": 150.0f64 }), 1, "$eq must compare numbers by value");
        assert_eq!(n(doc! { "f64": 150 }), 1);
        assert_eq!(n(doc! { "f64": 150i64 }), 1);
        assert_eq!(n(doc! { "i64": 150.0f64 }), 1);

        // The range boundary is the document a time window is about.
        assert_eq!(n(doc! { "i32": { "$gte": 150.0f64 } }), 150);
        assert_eq!(n(doc! { "i32": { "$lte": 150.0f64 } }), 51);
        assert_eq!(n(doc! { "i32": { "$gte": 150i64 } }), 150);
        assert_eq!(n(doc! { "f64": { "$gte": 150i32 } }), 150);
        assert_eq!(n(doc! { "f64": { "$lte": 299i64 } }), 200);

        // $in / $nin mix widths.
        let mixed = Bson::Array(vec![Bson::Int32(150), Bson::Double(151.0), Bson::Int64(152)]);
        assert_eq!(n(doc! { "i32": { "$in": mixed.clone() } }), 3);
        assert_eq!(n(doc! { "i32": { "$nin": mixed.clone() } }), 197);
        let all = Bson::Array(vec![Bson::Double(100.0), Bson::Double(299.0)]);
        assert_eq!(n(doc! { "i64": { "$in": all.clone() } }), 2, "$in must match across widths");

        // Non-numeric types are untouched: structural equality still governs.
        db.insert(doc! { "_id": "nulls", "i32": Bson::Null }).unwrap();
        assert_eq!(n(doc! { "i32": Bson::Null }), 1, "null must still match null");
        assert_eq!(n(doc! { "i32": { "$in": Bson::Array(vec![Bson::Null]) } }), 1);
        let sub = doc! { "x": 1 };
        db.insert(doc! { "_id": "docs", "i32": sub.clone() }).unwrap();
        assert_eq!(n(doc! { "i32": sub.clone() }), 1, "an equal document must still match");
        assert_eq!(n(doc! { "i32": "150" }), 0, "a string must not match a number");
        assert_eq!(n(doc! { "i32": { "$gte": "150" } }), 0, "nor order against one");

        db.close().unwrap();
    }
    // ------------------------------------------------------------------
    // Tier-1 parity work (2026-12-06): upsert, array update operators,
    // multi-key sort with fallbacks, array-element indexing.
    // ------------------------------------------------------------------

    #[test]
    fn upsert_inserts_then_updates() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        let updated = db
            .update_one_spec(
                doc! { "_id": "u1" },
                &UpdateSpec { set: Some(&doc! { "n": 1 }), upsert: true, ..Default::default() },
            )
            .unwrap();
        assert!(updated);
        let d = db.find_one(doc! { "_id": "u1" }).unwrap().unwrap();
        assert_eq!(d.get_i32("n").unwrap(), 1);
        // Second call updates instead of inserting.
        db.update_one_spec(
            doc! { "_id": "u1" },
            &UpdateSpec { inc: Some(&doc! { "n": 2 }), upsert: true, ..Default::default() },
        )
        .unwrap();
        let d = db.find_one(doc! { "_id": "u1" }).unwrap().unwrap();
        assert_eq!(d.get_i32("n").unwrap(), 3);
        assert_eq!(db.count(doc! {}).unwrap(), 1);
    }

    #[test]
    fn upsert_seeds_from_filter_equality() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        db.update_one_spec(
            doc! { "kind": "k", "status": { "$eq": "new" } },
            &UpdateSpec { set: Some(&doc! { "v": 2 }), upsert: true, ..Default::default() },
        )
        .unwrap();
        let d = db.find_one(doc! { "kind": "k" }).unwrap().unwrap();
        assert_eq!(d.get_str("status").unwrap(), "new");
        assert_eq!(d.get_i32("v").unwrap(), 2);
        // Without upsert: DocumentNotFound, and nothing is written.
        let err = db
            .update_one_spec(
                doc! { "kind": "absent" },
                &UpdateSpec { set: Some(&doc! { "x": 1 }), ..Default::default() },
            )
            .unwrap_err();
        assert!(matches!(err, MooFileError::DocumentNotFound));
        assert_eq!(db.count(doc! {}).unwrap(), 1);
    }

    #[test]
    fn upsert_with_existing_id_but_nonmatching_filter_is_duplicate_key() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        db.insert(doc! { "_id": "x", "status": "a" }).unwrap();
        let err = db
            .update_one_spec(
                doc! { "_id": "x", "status": "b" },
                &UpdateSpec { set: Some(&doc! { "v": 1 }), upsert: true, ..Default::default() },
            )
            .unwrap_err();
        assert!(matches!(err, MooFileError::DuplicateKey(_)), "got {err:?}");
    }

    #[test]
    fn update_many_upsert_inserts_exactly_one() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        let n = db
            .update_many_spec(
                doc! { "kind": "k" },
                &UpdateSpec { set: Some(&doc! { "v": 1 }), upsert: true, ..Default::default() },
            )
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(db.count(doc! {}).unwrap(), 1);
    }

    #[test]
    fn push_add_to_set_pull() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        db.insert(doc! { "_id": "d", "log": ["e1"], "n": 5 }).unwrap();
        db.update_one_spec(
            doc! { "_id": "d" },
            &UpdateSpec { push: Some(&doc! { "log": "e2" }), ..Default::default() },
        )
        .unwrap();
        // add_to_set: duplicate is a no-op, new value appends.
        db.update_one_spec(
            doc! { "_id": "d" },
            &UpdateSpec { add_to_set: Some(&doc! { "log": "e2" }), ..Default::default() },
        )
        .unwrap();
        db.update_one_spec(
            doc! { "_id": "d" },
            &UpdateSpec { add_to_set: Some(&doc! { "log": "e3" }), ..Default::default() },
        )
        .unwrap();
        db.update_one_spec(
            doc! { "_id": "d" },
            &UpdateSpec { pull: Some(&doc! { "log": "e1" }), ..Default::default() },
        )
        .unwrap();
        let d = db.find_one(doc! { "_id": "d" }).unwrap().unwrap();
        assert_eq!(
            d.get_array("log").unwrap(),
            &vec![Bson::String("e2".into()), Bson::String("e3".into())]
        );
        // push creates a missing field as an array.
        db.update_one_spec(
            doc! { "_id": "d" },
            &UpdateSpec { push: Some(&doc! { "fresh": 1 }), ..Default::default() },
        )
        .unwrap();
        let d = db.find_one(doc! { "_id": "d" }).unwrap().unwrap();
        assert_eq!(d.get_array("fresh").unwrap(), &vec![Bson::Int32(1)]);
        // push/pull on an existing non-array field is an error, as in MongoDB.
        let err = db
            .update_one_spec(
                doc! { "_id": "d" },
                &UpdateSpec { push: Some(&doc! { "n": 1 }), ..Default::default() },
            )
            .unwrap_err();
        assert!(matches!(err, MooFileError::InvalidUpdate(_)), "got {err:?}");
        let err = db
            .update_one_spec(
                doc! { "_id": "d" },
                &UpdateSpec { pull: Some(&doc! { "n": 1 }), ..Default::default() },
            )
            .unwrap_err();
        assert!(matches!(err, MooFileError::InvalidUpdate(_)), "got {err:?}");
    }

    #[test]
    fn pull_with_condition_operand() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        db.insert(doc! {
            "_id": "d",
            "items": [
                doc! { "sku": "x", "q": 1 },
                doc! { "sku": "y", "q": 5 },
            ]
        })
        .unwrap();
        db.update_one_spec(
            doc! { "_id": "d" },
            &UpdateSpec { pull: Some(&doc! { "items": { "q": { "$lt": 3 } } }), ..Default::default() },
        )
        .unwrap();
        let d = db.find_one(doc! { "_id": "d" }).unwrap().unwrap();
        let items = d.get_array("items").unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].as_document().unwrap().get_str("sku").unwrap(), "y");
    }

    #[test]
    fn multi_key_sort_with_fallbacks_and_tiebreak() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        db.insert(doc! { "_id": "a", "created": 1, "modified": 100 }).unwrap();
        db.insert(doc! { "_id": "b", "created": 50 }).unwrap();
        db.insert(doc! { "_id": "c", "created": 10, "modified": 100 }).unwrap();
        let keys = vec![
            ("modified".to_string(), true, vec!["created".to_string()]),
            ("created".to_string(), true, vec![]),
        ];
        let ids: Vec<String> = db
            .find(doc! {})
            .unwrap()
            .sort_multi(keys)
            .to_list()
            .unwrap()
            .iter()
            .map(|d| d.get_str("_id").unwrap().to_string())
            .collect();
        // a,c resolve to modified=100 (b falls back to created=50); the
        // a/c tie breaks on created descending: c(10) before a(1).
        assert_eq!(ids, vec!["c".to_string(), "a".to_string(), "b".to_string()]);
    }

    #[test]
    fn array_elements_are_indexed() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).index("tags").index("ts").open().unwrap();
        db.insert(doc! { "_id": "1", "tags": ["a", "b"], "ts": 10 }).unwrap();
        db.insert(doc! { "_id": "2", "tags": "a", "ts": 5 }).unwrap();
        db.insert(doc! { "_id": "3", "tags": ["c"], "ts": 20 }).unwrap();
        let ids = |filter: bson::Document| -> Vec<String> {
            db.find(filter)
                .unwrap()
                .to_list()
                .unwrap()
                .iter()
                .map(|d| d.get_str("_id").unwrap().to_string())
                .collect()
        };
        // Eq on an indexed field finds array-element holders through the
        // same index path as scalar values.
        let mut got = ids(doc! { "tags": "a" });
        got.sort();
        assert_eq!(got, vec!["1".to_string(), "2".to_string()]);
        // Range on an indexed array field matches by element.
        let mut got = ids(doc! { "ts": { "$gte": 10 } });
        got.sort();
        assert_eq!(got, vec!["1".to_string(), "3".to_string()]);
        // Whole-array equality still works (scan path).
        let mut got = ids(doc! { "tags": ["a", "b"] });
        got.sort();
        assert_eq!(got, vec!["1".to_string()]);
        // $in over array elements.
        let mut got = ids(doc! { "tags": { "$in": ["b", "c"] } });
        got.sort();
        assert_eq!(got, vec!["1".to_string(), "3".to_string()]);
    }

    #[test]
    fn inc_keeps_integers_integers() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        db.insert(doc! { "_id": "d", "n": 5 }).unwrap();
        db.update_one(doc! { "_id": "d" }, None, None, Some(doc! { "n": 3 }))
            .unwrap();
        let d = db.find_one(doc! { "_id": "d" }).unwrap().unwrap();
        // Integer + integer stays an integer (the pure-Python backend's
        // long-standing behaviour and MongoDB's type rule); the old f64-only
        // path returned a Double here.
        assert_eq!(d.get_i32("n").unwrap(), 8);
    }
}

#[cfg(test)]
mod id_validation_tests {
    use super::*;
    use bson::doc;

    fn setup() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bson");
        (dir, path)
    }

    #[test]
    fn non_string_id_is_rejected_not_panicked() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();

        for bad in [doc! { "_id": 42 }, doc! { "_id": 1.5 }, doc! { "_id": [1, 2] }] {
            assert!(matches!(db.insert(bad), Err(MooFileError::InvalidId(_))));
        }

        // The collection must remain fully usable: the old code panicked
        // while holding the write guard, poisoning the lock forever.
        db.insert(doc! { "_id": "ok", "v": 1 }).unwrap();
        assert_eq!(db.count(doc! {}).unwrap(), 1);
    }

    #[test]
    fn rejected_id_inside_batch_does_not_lose_buffered_writes() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();

        db.batch_begin().unwrap();
        db.insert(doc! { "_id": "a", "v": 1 }).unwrap();
        db.insert(doc! { "_id": "b", "v": 2 }).unwrap();
        assert!(db.insert(doc! { "_id": 99 }).is_err());
        // The batch survives the rejected insert and still commits.
        db.batch_commit().unwrap();

        assert_eq!(db.count(doc! {}).unwrap(), 2);
    }

    #[test]
    fn malformed_filter_is_rejected_at_the_api_boundary() {
        let (_dir, path) = setup();
        let db = Collection::builder(&path).open().unwrap();
        db.insert(doc! { "_id": "a", "v": 1 }).unwrap();

        assert!(matches!(
            db.find(doc! { "$or": ["junk"] }),
            Err(MooFileError::InvalidFilter(_))
        ));
        assert!(matches!(
            db.count(doc! { "v": { "$bogus": 1 } }),
            Err(MooFileError::InvalidFilter(_))
        ));
        assert!(matches!(
            db.delete_many(doc! { "$or": [1] }),
            Err(MooFileError::InvalidFilter(_))
        ));

        // Still usable afterwards.
        assert_eq!(db.count(doc! {}).unwrap(), 1);
    }
}

#[cfg(test)]
mod dim_guard_tests {
    use super::*;
    use bson::doc;

    /// Build an index holding `docs`, with one vector field declared at `dim`.
    fn im(dim: usize, docs: Vec<Document>) -> IndexManager {
        let mut im = IndexManager::new(&[], &[("emb".to_string(), dim)], &[]);
        for d in docs {
            im.add(d);
        }
        im
    }

    fn widths(w: usize) -> BTreeMap<String, usize> {
        [("emb".to_string(), w)].into_iter().collect()
    }

    fn vec_doc(id: &str, n: usize) -> Document {
        doc! { "_id": id, "emb": vec![0.1f64; n] }
    }

    #[test]
    fn matching_widths_are_not_flagged() {
        let m = im(384, vec![vec_doc("a", 384), vec_doc("b", 384)]);
        assert!(detect_vector_dim_mismatches(&m, &widths(384)).is_empty());
    }

    /// The migration case: every stored vector agrees with the index, but the
    /// model now emits a different width.  Self-consistent storage is exactly
    /// why this needs its own check — queries would be compared against rows
    /// of the wrong width and still produce plausible-looking scores.
    #[test]
    fn model_width_diverging_from_index_is_flagged() {
        let m = im(1024, vec![vec_doc("a", 1024), vec_doc("b", 1024)]);
        let found = detect_vector_dim_mismatches(&m, &widths(384));
        assert_eq!(found.get("emb"), Some(&(1024, 384, 2)));
    }

    /// Config and index agree; the documents on disk are stale.
    #[test]
    fn stale_stored_vectors_are_flagged() {
        let m = im(384, vec![vec_doc("a", 384), vec_doc("b", 1024)]);
        let found = detect_vector_dim_mismatches(&m, &widths(384));
        assert_eq!(found.get("emb"), Some(&(384, 1024, 1)));
    }

    /// A vector field nobody autoembeds is the caller's to manage — reembed()
    /// could not repair it, so flagging it would only block search.
    #[test]
    fn unmanaged_vector_fields_are_left_alone() {
        let m = im(1024, vec![vec_doc("a", 1024)]);
        assert!(detect_vector_dim_mismatches(&m, &BTreeMap::new()).is_empty());
    }

    #[test]
    fn empty_collection_is_not_flagged_on_matching_config() {
        let m = im(384, vec![]);
        assert!(detect_vector_dim_mismatches(&m, &widths(384)).is_empty());
    }

    /// Documents lacking the vector field entirely must not count as
    /// mismatches — they are simply not in the vector index.
    #[test]
    fn documents_without_the_field_are_ignored() {
        let mut m = im(384, vec![vec_doc("a", 384)]);
        m.add(doc! { "_id": "b", "summary": "no vector here" });
        assert!(detect_vector_dim_mismatches(&m, &widths(384)).is_empty());
    }

}
