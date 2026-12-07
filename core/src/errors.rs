/// MooFile error types.
///
/// All errors are variants of [`MooFileError`].  There is no
/// `Result` alias — callers should use `Result<T, MooFileError>`.
use std::path::PathBuf;

use thiserror::Error;

#[derive(Error, Debug)]
pub enum MooFileError {
    /// Inserted a document whose `_id` already exists.
    #[error("duplicate _id: {0}")]
    DuplicateKey(String),

    /// `update_one` / `replace_one` found no matching document.
    #[error("no document matches filter")]
    DocumentNotFound,

    /// Inserted a document whose `_id` is not a string.  `_id` is used as
    /// the in-memory index key and must be a BSON string.
    #[error("_id must be a string, got {0}")]
    InvalidId(String),

    /// A query filter is malformed (e.g. a `$or` element that is not a
    /// document, or an unknown operator).
    #[error("invalid filter: {0}")]
    InvalidFilter(String),

    /// An update operator cannot be applied as given (e.g. `$push` on a
    /// field that exists and is not an array).
    #[error("invalid update: {0}")]
    InvalidUpdate(String),

    /// Attempted a write on a read-only collection.
    #[error("collection is open in read-only mode")]
    ReadOnly,

    /// Underlying I/O error (includes path for context).
    #[error("I/O error on {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    /// A document's encoded size exceeds the largest record the scanner will
    /// read back (`MAX_DOCUMENT_SIZE`).
    ///
    /// The cap exists in the reader to stop a corrupt length field causing a
    /// wild allocation; without the matching check on write, a caller could
    /// append a document that every later `open` refuses — a file broken by
    /// its own writer, which is a worse outcome than a rejected insert.
    #[error("document is {size} bytes, over the {max}-byte limit — a record \
             this large cannot be read back, so it is rejected rather than \
             written to a file that would then fail to open")]
    DocumentTooLarge { size: usize, max: usize },

    /// A binary field exceeds `MAX_BINARY_SIZE`, the largest BSON binary
    /// value the encoder will produce.
    ///
    /// This is a lower limit than `MAX_DOCUMENT_SIZE` and it belongs to the
    /// BSON layer rather than to moofile.  It is checked on write because the
    /// alternatives are all silent: encoding one fails, and a document that
    /// reaches the index without being encodable is dropped from it — so a
    /// record like this sits on disk and reads back as nothing at all.
    #[error("binary field '{field}' is {size} bytes, over the {max}-byte \
             limit for a BSON binary value — a document containing it cannot \
             be encoded, and would be silently absent from the collection")]
    BinaryFieldTooLarge {
        field: String,
        size: usize,
        max: usize,
    },

    /// Corrupt or truncated record in the BSON file.
    #[error("corrupt record at byte {offset}: {reason}")]
    CorruptRecord { offset: u64, reason: String },

    /// BSON deserialisation failure.
    #[error("BSON decode error: {0}")]
    BsonDecode(#[from] bson::de::Error),

    /// BSON serialisation failure.
    #[error("BSON encode error: {0}")]
    BsonEncode(#[from] bson::ser::Error),

    /// Meta-file parse failure — if the .meta file is corrupt, delete it
    /// and re-open; the indexes will be rebuilt.
    #[error("meta file corrupt: {0}")]
    MetaCorrupt(String),

    /// Cache file error (serialisation/deserialisation failure).
    /// Non-fatal — the cache is disposable and will be rebuilt.
    #[error("cache error: {0}")]
    CacheError(String),

    /// Another process has the database file open — concurrent multi-process
    /// access is not supported and would silently corrupt the file.
    #[error("concurrent access detected — file is locked by another process: {0}")]
    ConcurrentAccess(PathBuf),

    /// Attempted to start a batch while another batch is already active.
    #[error("a batch is already active — nested batches are not supported")]
    BatchAlreadyActive,

    /// Autoembed model file not found.
    #[error("autoembed model not found: {0}")]
    ModelNotFound(PathBuf),

    /// Embedding model failed to load or run.
    #[error("embedding error: {0}")]
    EmbeddingError(String),

    /// No autoembed configuration found for a source field.
    #[error("no autoembed configured for source field '{0}'")]
    NoAutoEmbed(String),

    /// Stored vectors do not have the configured width, so the vector index
    /// for the field was disabled at open.  Vectors of different widths cannot
    /// be compared, so searching would silently rank against a subset of the
    /// collection; failing loudly is the lesser evil.  Recover with
    /// `reembed(source_field)`.
    #[error("vector index '{field}' is disabled: it expects {expected}-dim \
             vectors, but the configured model and/or the {count} stored \
             document(s) are {found}-dim. Call reembed() to rewrite them at \
             {found}, or restore the {expected}-dim model.")]
    VectorIndexDisabled {
        field: String,
        expected: usize,
        found: usize,
        count: usize,
    },

    /// Network/download error.
    #[error("download error: {0}")]
    DownloadError(String),

    /// Autoembedding was requested from a build compiled without the `embed`
    /// feature.  The feature is on by default; it is only absent when the
    /// crate was built with `--no-default-features`, which drops the
    /// `v4nano-embed` dependency (and the statically linked ONNX Runtime)
    /// along with everything that runs a model.
    #[error("autoembedding is not available: this build of moofile was \
             compiled without the 'embed' feature (rebuild without \
             --no-default-features to enable it)")]
    EmbedDisabled,
}

/// Convenience: wrap a `std::io::Error` alongside the path that caused it.
pub(crate) fn io_err(path: impl Into<PathBuf>, source: std::io::Error) -> MooFileError {
    MooFileError::Io {
        path: path.into(),
        source,
    }
}
