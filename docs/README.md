# MooFile

> A lightweight, embedded, single-file document store with a developer-friendly query API.
> No server. No infrastructure. Just a file and a library.

```python
from moofile import Collection, count, mean

with Collection("mydata.bson", indexes=["email", "age"]) as db:
    db.insert({"name": "Alice", "email": "alice@example.com", "age": 30})

    result = (
        db.find({"age": {"$gt": 25}})
        .sort("age", descending=True)
        .limit(10)
        .to_list()
    )
```

---

## Why MooFile?

| | SQLite | JSON file | MongoDB | **MooFile** |
|---|---|---|---|---|
| No server | ✓ | ✓ | ✗ | **✓** |
| Document-oriented | ✗ | ✓ | ✓ | **✓** |
| Indexes | ✓ | ✗ | ✓ | **✓** |
| Vector search | ✗ | ✗ | ✓ (Atlas) | **✓** |
| Text search | ✓ (FTS) | ✗ | ✓ | **✓** |
| Developer-friendly API | ✗ (SQL) | ✓ (raw Python) | ✓ | **✓** |
| Single-file portability | ✓ | ✓ | ✗ | **✓** |
| **Rust core available** | ✗ | ✗ | ✗ | **✓ (v0.3+)** |

MooFile is the right tool when you want MongoDB-style ergonomics without running a server: local tooling, embedded applications, tests, small datasets, single-process services.

**Target dataset size:** megabytes to single-digit gigabytes.

---

## Installation

```bash
pip install moofile
# or, with pandas support for .to_df():
pip install "moofile[pandas]"
```

**Dependencies:** `pymongo` (BSON encoding), `sortedcontainers` (sorted indexes), `numpy` (vector search), and `snowballstemmer` (Porter stemming for text search).

---

## Quick Start

```python
from moofile import Collection

# Open or create a collection.  Indexes are declared here.
db = Collection("users.bson", indexes=["email", "status"])

# Insert
alice = db.insert({"name": "Alice", "email": "alice@example.com", "age": 30, "status": "active"})
print(alice["_id"])   # auto-generated 24-char hex string

db.insert_many([
    {"name": "Bob",   "email": "bob@example.com",  "age": 22, "status": "trial"},
    {"name": "Carol", "email": "carol@example.com", "age": 40, "status": "active"},
])

# Query
active = db.find({"status": "active"}).to_list()
young  = db.find({"age": {"$lt": 30}}).sort("age").to_list()
one    = db.find_one({"email": "alice@example.com"})

# Update
db.update_one({"email": "alice@example.com"}, set={"age": 31})
db.update_many({"status": "trial"}, set={"status": "expired"})

# Delete
db.delete_one({"email": "carol@example.com"})
db.delete_many({"status": "expired"})

# Always close when done (or use a context manager)
db.close()
```

---

## Key Differences & Gotchas

MooFile's API looks like MongoDB but has important differences that can trip up coding agents:

- **Updates use Python keyword args**: `update_one(filter, set={...}, inc={...})` NOT `update_one(filter, {"$set": {...}})`
- **update_one/replace_one are strict**: Raise `DocumentNotFoundError` if no match (MongoDB silently no-ops)
- **delete_one returns bool**: Returns `True`/`False`, NOT a result object like MongoDB
- **Vector/text search return tuples**: `[(doc, score), ...]` NOT plain document lists like `find()`
- **Writes are serialized**: a brief advisory file lock covers each cross-process write. Handles reconcile appended records before reads, so the intended deployment is one writer with many readers; many writers queue rather than scale linearly.
- **No nested field indexes**: Only top-level fields can be indexed (no `"user.name"` paths)
- **No joins or $lookup**: No cross-document references or aggregation pipelines
- **No async API**: All operations are synchronous
- **Filters vs updates**: Filters use MongoDB-style `{"field": {"$gt": 5}}` but updates use kwargs `set={"field": value}`
- **Explicit compaction**: Dead records accumulate until you call `db.compact()`

---

## File Layout

A MooFile database is three files (plus an optional cache):

```
users.bson        ← append-only document store, source of truth
users.bson.meta   ← index configuration (JSON, human-readable)
users.bson.lock   ← advisory lock file (serializes cross-process writes)
users.bson.cache  ← disposable index snapshot (optional, accelerates cold opens)
```

The `.lock` file is disposable — safe to delete, re-created on next open. An exclusive advisory lock is held only for each write; readers and other handles reconcile appended records before using their in-memory indexes. Multiple processes may keep a collection open, although many simultaneous writers queue.

The `.meta` file is a small JSON file:

```json
{
  "version": 1,
  "indexes": ["email", "status"],
  "vector_indexes": {"embedding": 384},
  "text_indexes": ["content"],
  "created_at": "2025-01-01T00:00:00+00:00"
}
```

Indexes are **never persisted as a source of truth** — they are rebuilt in memory on every open by scanning the BSON file. If the `.meta` file is lost, delete it and reopen; the data is always safe in the `.bson` file.

### Disposable Index Snapshot Cache (v0.4.0)

On close, MooFile may write `users.bson.cache` — a binary snapshot of the in-memory indexes plus the data file's length and modification time. On the next open, if the cache's fingerprint matches the data file exactly (byte length + mtime + index configuration), the pre-built indexes are loaded directly, skipping the BSON scan, decode, tokenisation, stemming, and vector normalisation that a cold rebuild requires.

The cache is **never a source of truth** and **safe to delete at any time** — any mismatch (modified file, corrupt cache, version or schema change) triggers a full rebuild. The worst case is a cache miss, which is exactly the pre-cache behaviour. A cache written by the Rust engine (bincode) is rejected by the Python engine (pickle) and vice versa; cross-implementation portability is maintained through the BSON file, not the cache.

---

## All Imports

```python
from moofile import (
    Collection,
    count, sum, mean, min, max, collect, first, last,
    MooFileError, DuplicateKeyError, DocumentNotFoundError, ReadOnlyError,
    ConcurrentAccessError, InvalidIdError, InvalidFilterError,
)
```

---

## API Reference

### Return Types Quick Reference

| Method | Returns |
|---|---|
| `find().to_list()` | `list[dict]` |
| `find().first()` | `dict \| None` |
| `find_one()` | `dict \| None` |
| `find().count()` | `int` (0 if no matches) |
| `count()` | `int` (0 if no matches) |
| `exists()` | `bool` |
| `vector_search().to_list()` | `list[tuple[dict, float]]` |
| `text_search().to_list()` | `list[tuple[dict, float]]` |
| `hybrid_search().to_list()` | `list[tuple[dict, float]]` |
| `insert()` | `dict` (with _id populated) |
| `insert_many()` | `list[dict]` |
| `update_one()` | `bool` (always True, raises DocumentNotFoundError if no match) |
| `update_many()` | `int` (count of updated docs) |
| `replace_one()` | `bool` (always True, raises DocumentNotFoundError if no match) |
| `delete_one()` | `bool` |
| `delete_many()` | `int` |

### Opening a Collection

```python
db = Collection(
    path,                        # path to the .bson file (created if absent)
    indexes=[],                  # list of top-level field names to index
    vector_indexes={},           # dict: field -> vector_dimension
    text_indexes=[],             # list of field names for full-text search
    auto_embed={},               # dict: source_field -> config (v0.5.0+, Rust core only)
    model_cache_dir=None,        # override the model download cache (see note below)
    readonly=False,              # True to prevent all writes
    schema=None,                 # optional hints, ignored in v1
    durability="os",             # "none" | "os" (default) | "fsync"
)
```

Use as a context manager for automatic cleanup:

```python
with Collection("data.bson", 
                indexes=["email"], 
                vector_indexes={"embedding": 384},
                text_indexes=["title", "content"]) as db:
    db.insert({
        "email": "bob@example.com",
        "title": "Machine Learning Guide",
        "content": "Introduction to ML algorithms",
        "embedding": [0.1, 0.2, ...]  # 384-dimensional vector
    })
```

---

### Insert

```python
doc  = db.insert({"name": "alice", "age": 30})
# → dict with _id populated

docs = db.insert_many([{...}, {...}])
# → list of dicts with _id populated
```

- If `_id` is absent, a random 24-char hex string is generated.
- Custom `_id` must be a **string** — non-string `_id` values raise `InvalidIdError`.
- `DuplicateKeyError` is raised if `_id` already exists.

### _id Behavior

- **Auto-generated type**: 24-character hex string (e.g., `"507f1f77bcf86cd799439011"`)
- **Custom _id**: Must be a **string** — both backends enforce this. Non-string `_id` values raise `InvalidIdError`. (The Rust backend silently skips non-string `_id` records on replay, so both backends reject them up front to prevent silent data loss.)
- **Always present**: `_id` is populated on all returned documents after insert
- **Uniqueness**: Enforced at insert time — duplicates raise `DuplicateKeyError`
- **Preserved**: `_id` cannot be changed by updates, always preserved during `replace_one()`

---

### Find

```python
# Return all matching documents as a list
db.find({"status": "active"}).to_list()

# Return first match or None
db.find_one({"email": "alice@example.com"})

# Count without materialising documents
db.count({"status": "active"})

# Existence check
db.exists({"email": "alice@example.com"})
```

`.find()` returns a lazy `Query` object.  No work is done until a terminal method is called.

### Empty/Edge Case Behavior

- **find() with no matches**: `to_list()` → `[]`, `first()` → `None`, `count()` → `0`
- **find_one() with no matches**: → `None`
- **count()/exists() with no matches**: → `0` / `False`
- **update_many() with no matches**: → `0` (count of updated docs, not an error)
- **group().agg() with no documents**: → `[]` (empty list, no group rows created)

---

### Query Chains

```python
results = (
    db.find({"status": "active"})
    .sort("age", descending=True)
    .skip(20)
    .limit(10)
    .to_list()
)
```

**Builder methods** (each returns a new `Query`):

| Method | Description |
|---|---|
| `.sort(field, descending=False)` | Sort by field |
| `.skip(n)` | Skip the first n results |
| `.limit(n)` | Return at most n results |
| `.group(key, fallbacks=None)` | Group by a field, a coalesce chain (`fallbacks=`), or a list of fields; `None` groups everything together |
| `.totals(*funcs)` | Aggregate over every match as one row — the same as `.group(None).agg(*funcs)` |
| `.agg(*funcs)` | Apply aggregation functions to each group |

**Terminal methods** (trigger execution):

| Method | Returns |
|---|---|
| `.to_list()` | `list[dict]` |
| `.first()` | `dict` or `None` |
| `.count()` | `int` |
| `.to_df()` | `pandas.DataFrame` (requires pandas) |

---

### Filter Operators

#### Comparison

```python
{"age": 30}                        # implicit $eq
{"age": {"$eq": 30}}               # explicit $eq
{"age": {"$ne": 30}}               # not equal
{"age": {"$gt": 25}}               # greater than
{"age": {"$gte": 25}}              # greater than or equal
{"age": {"$lt": 40}}               # less than
{"age": {"$lte": 40}}              # less than or equal
{"age": {"$gte": 25, "$lt": 40}}   # range
{"status": {"$in":  ["active", "trial"]}}
{"status": {"$nin": ["expired", "archived"]}}
```

> **Numbers compare by value, whatever their width.** `1700000000`, `1700000000.0`
> and a 64-bit `1700000000` are the same number to *every* filter operator —
> `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin` and the implicit
> equality — in the index and in the full scan alike. The comparison is exact,
> not rounded: an integer and a double are compared through their exact values,
> so `2**53 + 1` and `float(2**53)` stay distinct. This is the same rule `sort()`
> uses.
>
> Everything else compares **structurally**: `null` matches `null`, two equal
> documents are equal, and a string never matches a number. A missing field
> satisfies no comparison operator at all, `$eq` included.
>
> ```python
> db.find({"ts": 1700000000.0})                    # matches a field stored as int
> db.find({"ts": {"$gte": 1700000000.0}})          # the boundary document is included
> db.find({"ts": {"$in": [1700000000, 1700000001.5]}})
> ```

#### Logical

```python
{"$and": [{"age": {"$gt": 25}}, {"status": "active"}]}
{"$or":  [{"status": "active"}, {"status": "trial"}]}
{"$not": {"status": "archived"}}
```

#### Element

```python
{"email": {"$exists": True}}    # field must be present
{"email": {"$exists": False}}   # field must be absent
```

#### Array

```python
# At least one element of 'tags' equals "vip"
{"tags": {"$elemMatch": {"$eq": "vip"}}}

# At least one element of 'scores' is > 90
{"scores": {"$elemMatch": {"$gt": 90}}}

# At least one element of 'items' matches a sub-document filter
{"items": {"$elemMatch": {"product": "xyz", "qty": {"$gt": 5}}}}
```

---

### Update

```python
# Update first match — raises DocumentNotFoundError if no match
db.update_one(
    where={"email": "alice@example.com"},
    set={"age": 31},           # $set: set field values
    unset=["temp_field"],      # $unset: remove fields
    inc={"login_count": 1},    # $inc: increment numeric fields
)

# Update all matches — returns count of updated documents
n = db.update_many(
    where={"status": "trial"},
    set={"status": "expired"},
)

# Replace entire document — preserves _id, raises DocumentNotFoundError if no match
db.replace_one({"_id": "abc123"}, {"name": "Alice", "age": 32})
```

---

### Delete

```python
# Delete first match — returns True if deleted, False if nothing matched
db.delete_one({"_id": "abc123"})

# Delete all matches — returns count
n = db.delete_many({"status": "archived"})
```

---

### Aggregation

Group documents and compute aggregate statistics:

```python
from moofile import count, sum, mean, min, max, collect, first, last

results = (
    db.find({"status": "active"})
    .group("city")
    .agg(
        count(),
        mean("age"),
        sum("revenue"),
        min("created_at"),
        max("created_at"),
    )
    .sort("count", descending=True)
    .limit(10)
    .to_list()
)
```

**Group keys.** `group()` takes one field, a field with a coalesce chain, or a list of fields:

```python
db.find({}).group("city").agg(count())                         # one key
db.find({}).group("display", fallbacks=["name"]).agg(count())  # first present, non-null field
db.find({}).group(["date", "event"]).agg(count())              # compound: one row per key tuple
db.find({}).totals(sum("revenue"), count())                    # one row, no key column
```

`totals(*funcs)` is `group(None).agg(*funcs)` — `$group: {_id: null}` — for lifetime figures
without fetching every document. A compound row carries each key under its own field name (not a
nested `_id` document), so `sort()` works on it like any other row. A key holding an array groups
by each element — a deliberate deviation from MongoDB's `$group`, which keys on the whole array and
needs an `$unwind` stage first — and several keys combine as a cartesian product.

**Aggregation functions:**

| Function | Output field | Description |
|---|---|---|
| `count()` | `"count"` | Number of documents in group |
| `sum("field")` | `"sum_field"` | Sum of field values |
| `mean("field")` | `"mean_field"` | Arithmetic mean of field values |
| `min("field")` | `"min_field"` | Minimum field value |
| `max("field")` | `"max_field"` | Maximum field value |
| `collect("field")` | `"collect_field"` | List of all values |
| `first("field")` | `"first_field"` | First value encountered |
| `last("field")` | `"last_field"` | Last value encountered |

Documents where the aggregated field is absent are excluded from the computation (but still counted by `count()`).

---

### Vector Search

Vector similarity search using cosine similarity. Requires numpy.

```python
# Setup collection with vector index
db = Collection("docs.bson", vector_indexes={"embedding": 384})

# Insert documents with vector embeddings
db.insert({
    "title": "Machine Learning",
    "content": "Introduction to ML algorithms",
    "embedding": [0.1, 0.2, 0.3, ...]  # 384-dimensional vector
})

# Perform vector search
query_vector = [0.15, 0.25, 0.35, ...]  # Your query embedding
results = db.find({}).vector_search("embedding", query_vector, limit=10).to_list()

# Results are (document, similarity_score) tuples
for doc, score in results:
    print(f"{doc['title']}: {score:.3f}")

# Combine with filters
results = (
    db.find({"category": "AI"})
    .vector_search("embedding", query_vector, limit=5)
    .to_list()
)
```

**Vector search features:**
- Uses cosine similarity (values from -1 to 1, higher is more similar)
- Brute-force search rebuilds vector arrays on collection open
- Invalid vectors (wrong dimension, non-numeric) are ignored
- Pre-filtering with `.find()` conditions is supported

---

### Text Search

BM25 full-text search with Porter stemming. Requires snowballstemmer.

```python
# Setup collection with text index
db = Collection("docs.bson", text_indexes=["title", "content"])

# Insert documents with text content
db.insert({
    "title": "Machine Learning Introduction",
    "content": "Learn about supervised and unsupervised learning algorithms.",
    "category": "AI"
})

# Perform text search
results = db.find({}).text_search("content", "machine learning", limit=10).to_list()

# Results are (document, relevance_score) tuples
for doc, score in results:
    print(f"{doc['title']}: {score:.3f}")

# Combine with filters
results = (
    db.find({"category": "AI"})
    .text_search("content", "neural networks", limit=5)
    .to_list()
)

# Search specific fields
title_results = db.find({}).text_search("title", "introduction").to_list()
```

**Text search features:**
- BM25 scoring algorithm with stemming (higher scores = more relevant)
- Porter stemming handles word variations ("running" matches "run", "runs")
- Tokenizes words, digits, and compound identifiers such as `llama.cpp`, `x86-64-v3`, and `595.71.05`; compounds are also searchable by their parts
- Array fields are flattened (including nested arrays) and indexed as multi-valued text; scalar elements are stringified
- Pre-filtering with `.find()` conditions is supported
- Numeric and boolean scalar elements in arrays are stringified; other values are ignored

---

### Hybrid Search (RRF)

Reciprocal Rank Fusion combines BM25 text search and vector cosine similarity into a single ranked list. It fuses **rank positions** rather than raw scores, which avoids the score-normalization problem (BM25 scores are unbounded; cosine similarity is in [-1, 1]).

```python
# Setup: you need both a text index and a vector index on the same collection
db = Collection("docs.bson",
    text_indexes=["content"],
    vector_indexes={"embedding": 384},
)

# Insert documents with both text content and embeddings
db.insert({
    "content": "Introduction to machine learning algorithms",
    "embedding": [0.1, 0.2, 0.3, ...],
})

# Hybrid search: fuse BM25 text ranking + vector cosine ranking
query_text = "machine learning"
query_vector = [0.15, 0.25, 0.35, ...]
results = (
    db.find({})
    .hybrid_search("content", "embedding", query_text, query_vector, limit=10)
    .to_list()
)

# Results are (document, rrf_score) tuples
for doc, score in results:
    print(f"{doc['content'][:50]}...: {score:.5f}")

# Combine with pre-filters
results = (
    db.find({"category": "AI"})
    .hybrid_search("content", "embedding", query_text, query_vector, limit=5)
    .to_list()
)
```

**How RRF works:**

For each document that appears in either ranker's results, MooFile computes:

```
RRF_score(d) = Σ 1/(k + rank + 1)
```

where `k = 60` (the canonical RRF constant) and `rank` is the document's 0-based position in each ranker's list. A document that appears in **both** the text and vector results gets two contributions, boosting it above documents that appear in only one.

MooFile pulls a wider candidate pool (`max(limit × 5, 50)`) from each ranker to ensure enough overlap for meaningful fusion.

**Why RRF over weighted score fusion?** BM25 scores are positive but unbounded, and their scale depends on the corpus. Cosine similarity is bounded in [-1, 1]. Naively combining them with weights requires score normalization, which is fragile. RRF uses only rank positions, making it robust to any score distribution.

No other embedded single-file document store offers BM25 + cosine + RRF fusion behind a single method call.

---

### Autoembedding (Semantic Search, v0.5.0+)

MooFile runs **voyage-4-nano** on-device through ONNX Runtime — no external embedding APIs.

> **Requires the Rust core.** The pure-Python fallback cannot run an embedding model, so
> `auto_embed` and `.semantic()` both raise `NotImplementedError` there. Check which
> backend you are on with `moofile._NATIVE_LOADED`; the fallback also warns at import.

**Configuration — `auto_embed` parameter on `Collection`:**

```python
db = Collection("docs.bson",
    vector_indexes={"embedding": 2048},
    auto_embed={
        "content": {                              # source text field
            "target": "embedding",                # target vector field
            "dims": 2048,                         # embedding dimensions (2048/1024/512/256)
            "max_length": 1024,                   # tokenizer cap (default 1024, max 32768)
            "batch_size": 32,                      # document-count cap per inference pass
            "max_batch_tokens": 8192,              # padded-token budget; bounds peak RAM
            "precision": "int8",                  # "f32" | "int8" | "uint8" | "binary"
            "normalize": True,
            "query_prefix": "Represent the query for retrieving supporting documents: ",
            "doc_prefix": "",
        },
    })
```

Unknown keys and unknown `precision` values are rejected with a `ValueError` naming the
offender, rather than being ignored — silently dropping a misspelled `precision` would
leave the vectors at full `f32` fidelity instead of the requested quantization.

The same block is accepted verbatim as JSON by every other binding.

**Model selection:**

```
(omit model)            → voyage-4-nano, the default — auto-downloaded from HuggingFace
./models/voyage-4-nano  → a local directory holding model_quantized.onnx + tokenizer.json
/abs/path/to/model      → absolute path to the same
```

`model` is optional and defaults to voyage-4-nano; modern configs omit it. Setting it to
anything other than a local directory is rejected at open (see the error table below).
On first open the model is downloaded from HuggingFace
(`onnx-community/voyage-4-nano-ONNX`, ~422 MB int8 export) into
`~/.cache/moofile/models/`. Subsequent opens load it from disk in well under a second.

`dims` below the model's 2048 is deliberate MRL truncation (the model is trained for
2048/1024/512/256); `dims` above 2048 is a config error.

`max_length` caps how many tokens of a document are embedded (default **1024**, clamped
to 1–32768). It is a memory guard as much as a knob: the export materializes a full
`[1, 16, T, T]` attention mask, so memory is 16·T²·4 bytes — 1024 tokens is 67 MB and
~0.7 s, but 32k needs ~64 GB and fails with a clean embedding error. Raise it only for
whole-document embedding on hardware that can afford it.

`batch_size` (default **32**) caps document count for bulk `insert_many()` and
`reembed()`. `max_batch_tokens` (default **8192**) also caps
`batch × padded sequence length`, which is what drives inference memory.
MooFile plans longest-first batches and honors both limits: short texts retain
wide batches, while long texts cannot make a batch exceed the memory budget.
The default budget holds voyage-4-nano inference to roughly 2.5 GiB.

**On insert/update/replace:** if a document has a source text field, MooFile automatically generates the embedding and stores it in the target field:

```python
db.insert({"content": "Machine learning is fascinating"})
# doc is now: {"content": "Machine learning...", "embedding": [0.01, -0.53, ...]}
```

**Semantic search — `.semantic()`:**

```python
results = db.find({"year": {"$gte": 2024}}).semantic("content", "deep learning", 5).to_list()
# Returns [(doc, score), ...] — same format as vector_search
```

The query text is automatically prefixed with `query_prefix` and embedded using the configured model.

**Hybrid search with autoembedding — pass `None` for query_vector:**

```python
results = db.find({}).hybrid_search("content", "embedding", "deep learning", None, 10).to_list()
# The vector leg auto-embeds "deep learning" from query_text
```

**Multiple auto-embed sources:**

```python
db = Collection("docs.bson",
    vector_indexes={"embedding": 2048, "title_vec": 256},
    auto_embed={
        "abstract": {
            "target": "embedding",
            "precision": "int8",
        },
        "title": {
            "target": "title_vec",
            "dims": 256,           # MRL truncation
            "precision": "binary", # 256 bytes per embedding
        },
    })
```

**Precision (`f32` | `int8` | `uint8` | `binary`):**

`precision` quantizes each stored value to the given width and stores the
dequantized result, so what is persisted is bit-for-bit what a query is later
compared against (the query embedding goes through the same round-trip). It
trades a little fidelity for exact search consistency — it does **not** change
the on-disk representation, which is always 8-byte doubles.

voyage-4-nano is quantization-aware trained (QAT), so 8-bit and binary
precisions lose very little retrieval quality.

**Error handling:**

| Situation | Exception | Message |
|---|---|---|
| Semantic search on a field with no `auto_embed` entry | `MooFileError` | `no autoembed configured for source field '<field>'` |
| Local model dir missing files | `MooFileError` | `local model directory '<dir>' has no 'model_quantized.onnx'` |
| Unknown `model` id | `MooFileError` | `unknown embedding model '<id>'. Only 'voyage-4-nano' is supported...` |
| Unknown config key, or unknown `precision` | `ValueError` | names the offending key or value |
| Config value is not a dict | `TypeError` | `auto_embed['<field>']: config must be a dict` |
| Running on the pure-Python fallback | `NotImplementedError` | points at installing a native wheel |
| Library built with `--no-default-features` | `MooFileError` | `autoembedding is not available: this build of moofile was compiled without the 'embed' feature` |

> `model_cache_dir` is honoured: it is passed to the HuggingFace downloader, so models
> land under that directory (default `~/.cache/moofile/models/`).

Autoembedding is on by default. Building without it (`--no-default-features`) drops
`v4nano-embed` and the statically linked ONNX Runtime, taking `libmoofile` from ~38 MB
to ~2.8 MB; `auto_embed` and semantic search then fail with the error above and
everything else works unchanged.

---

### Atomic Batch Writes

The `batch()` context manager buffers all write operations and applies them atomically on commit — a single storage append, a single flush/fsync, and all index mutations applied together.

```python
with db.batch() as b:
    db.insert({"name": "alice", "status": "active"})
    db.update_one({"name": "bob"}, set={"status": "active"})
    db.delete_one({"name": "charlie"})
# All three operations committed atomically here.
```

**Properties:**

- **Transactional visibility**: reads within the batch see the pre-batch state. Buffered writes become visible only after commit.
- **Batched I/O**: all records are appended in a single write with one flush/fsync, regardless of durability mode. In `durability="fsync"` mode this reduces N fsyncs to 1.
- **Rollback on exception**: if the `with` block raises, the batch is discarded entirely — no records are appended and no indexes are mutated.
- **Crash semantics**: a crash mid-batch may commit a prefix of the batch (same as per-record semantics — you lose at most the last in-flight record).

Batch operations support the full write API: `insert`, `insert_many`, `update_one`, `update_many`, `replace_one`, `delete_one`, `delete_many`. Validation (duplicate `_id` detection, `DocumentNotFoundError`) happens eagerly at buffer time.

**Example: atomic multi-doc update**

```python
# Transfer credits between two users atomically
with db.batch():
    db.update_one({"_id": "alice"}, inc={"credits": -50})
    db.update_one({"_id": "bob"}, inc={"credits": 50})
    db.insert({"type": "transfer", "from": "alice", "to": "bob", "amount": 50})
# If any operation fails, all three are rolled back.
```

---

### Utility

```python
# Database statistics
s = db.stats()
# → {
#     "documents":       42150,
#     "dead_records":    3201,
#     "file_size_bytes": 8421000,
#     "dead_ratio":      0.07,
# }

# Compact the file (remove dead records)
db.compact()

# Rebuild indexes from scratch (useful after manual file manipulation)
db.reindex()

# Force an fsync of the data file (batched durability)
db.sync()

# Explicit close
db.close()
```

**When to compact:** when `dead_ratio` exceeds ~0.30 (30 %).  Compaction is always explicit — MooFile never compacts automatically.

### Durability

The default `durability="os"` flushes writes to the OS page cache, which survives process crashes but **not** power loss. For power-loss durability, open with `durability="fsync"` (fsync after every write) or `durability="none"` (no flush at all — fastest, lost on crash).

| Mode | Behavior | Survives | Equivalent |
|---|---|---|---|
| `"none"` | No flush — data in userspace buffer | Nothing | SQLite `synchronous=OFF` |
| `"os"` (default) | `flush()` → OS page cache | Process crash | SQLite `synchronous=NORMAL` |
| `"fsync"` | `sync_all()` after every write | Power loss | SQLite `synchronous=FULL` |

For batched durability (best of both worlds), use the default and call `db.sync()` after a batch of writes to force a single fsync:

```python
db = Collection("data.bson", durability="os")
for doc in docs:
    db.insert(doc)
db.sync()  # fsync once — all inserts are now durable
```

Compaction always fsyncs the temporary file and parent directory regardless of the durability setting, because it is a destructive rewrite of the entire file.

---

### Error Handling

```python
from moofile import (
    MooFileError,            # base exception
    DuplicateKeyError,       # _id conflict on insert
    DocumentNotFoundError,   # update_one / replace_one with no match
    ReadOnlyError,           # write attempted on read-only collection
    ConcurrentAccessError,   # retained for compatibility; not raised by current multi-process access
    InvalidIdError,          # non-string _id provided
    InvalidFilterError,      # malformed query filter
)
```

All MooFile exceptions are subclasses of `MooFileError`.

---

## Index Usage

MooFile uses an index automatically when a filter's top-level field is indexed:

```python
db = Collection("data.bson", 
                indexes=["email", "age"],
                vector_indexes={"embedding": 384},
                text_indexes=["content"])

# Regular field indexes — O(log n) lookup
db.find({"email": "alice@example.com"})
db.find({"age": {"$gt": 25}})

# Vector search — O(n) cosine similarity
db.find({}).vector_search("embedding", query_vector)

# Text search — BM25 scoring 
db.find({}).text_search("content", "machine learning")

# Full scan — 'name' is not indexed
db.find({"name": "Alice"})
```

Index rules:
- **Regular indexes**: Only top-level fields (no nested paths in v1)
- **Vector indexes**: Brute-force cosine similarity on all vectors
- **Text indexes**: BM25 scoring with Porter stemming
- `_id` is always available for fast lookup regardless of declared indexes
- All indexes are rebuilt in memory on every open (or restored from the disposable cache when valid)
- Declaring additional indexes is cheap — just reopen the collection

---

## How It Works

The `.bson` file is **append-only**. Every insert, update, and delete appends a new record — nothing is ever modified in place.

```
[4 bytes: payload length] [1 byte: record type] [BSON payload]
```

Record types:
- `0x01` live document
- `0x02` tombstone (delete marker)
- `0x03` replacement (update marker)

On open, MooFile first tries to load a disposable index snapshot from `mydata.bson.cache`. If the cache's fingerprint (data file byte length + modification time + index configuration) matches exactly, the pre-built indexes are loaded directly and the BSON scan is skipped. On any mismatch — or if no cache exists — MooFile scans the file once from start to finish. The last record for any given `_id` wins. In-memory indexes are built from the live document set.

If the file is truncated mid-write (crash during a write), MooFile detects and removes the incomplete trailing record on the next open. You lose at most the last in-flight write; all prior records are safe.

Each write briefly takes an exclusive advisory lock on `mydata.bson.lock`. Handles detect file growth and replay the appended suffix before operations; a shrink or inode replacement (for example after compaction) causes a full reload. This permits the SQLite-style one-writer/many-reader deployment shape, but does not provide cross-process transactions or a stable read snapshot.

---

## Thread Safety & Concurrency

Within one process, the Rust core guards a collection handle; writes are serialized. Across processes, an exclusive advisory lock is taken only for a write, which covers matching, append, and index mutation. Readers reconcile the append-only suffix before operations, so long-lived handles converge on writes from other processes. The intended topology is one writer with many readers; multiple writers are safe but queue. There are no cross-process transactions, snapshot isolation, or stable read views within an operation.

---

## Non-Goals (v1)

- No server or network interface
- No replication or clustering
- No multi-writer scaling — multi-process writes are safe but serialized by a file lock
- No `$lookup` / joins
- No nested field indexes
- No async API

---

## CLI Tools

Four command-line tools are installed with the package.

### moosh — interactive shell

Opens a `.bson` collection and starts a Python REPL with `db` pre-bound to the `Collection` and all aggregation helpers in scope. Good for quick inspection, one-off queries, or data fixes.

```
moosh [--indexes FIELDS] [--readonly] <collection.bson>
```

| Flag | Description |
|---|---|
| `--indexes FIELDS` | Comma-separated fields to index (e.g. `email,age`) |
| `--readonly` | Open the collection read-only |

```bash
moosh users.bson
moosh users.bson --indexes email,age --readonly
```

Inside the shell:

```python
>>> db.find({"age": {"$gt": 25}}).sort("age").to_list()
>>> db.insert({"name": "Dave", "email": "dave@example.com"})
>>> db.find().group("status").agg(count(), mean("age")).to_list()
>>> exit()
```

Available names: `db`, `count`, `sum`, `mean`, `min`, `max`, `collect`, `first`, `last`, and the exception classes (`MooFileError`, `DuplicateKeyError`, `DocumentNotFoundError`, `ReadOnlyError`).

---

### moo2json

Export/import between a `.bson` collection and a JSON file (array format) or NDJSON stream.

```
moo2json [--import] [--indexes FIELDS] [--quiet] <src> <dst>
```

| Flag | Description |
|---|---|
| *(no flag)* | Export: `<collection.bson>` → `<output.json>` (use `-` for stdout) |
| `--import` | Import: `<input.json>` → `<collection.bson>` (use `-` for stdin) |
| `--indexes FIELDS` | Comma-separated fields to index on import (e.g. `email,age`) |
| `--quiet` | Suppress progress output |

```bash
# Export all documents to a JSON file
moo2json users.bson users.json

# Export to stdout (pipe-friendly)
moo2json users.bson -

# Import from a JSON array or NDJSON file
moo2json --import users.json users.bson --indexes email,age

# Import from stdin (e.g. from another process)
cat users.json | moo2json --import - users.bson
```

---

### moo2mongo

Export/import between a `.bson` collection and a MongoDB collection.

```
moo2mongo [--import] --uri <uri> --collection <name> [--drop] [--indexes FIELDS] [--quiet] <collection.bson>
```

| Flag | Description |
|---|---|
| *(no flag)* | Export: MooFile → MongoDB |
| `--import` | Import: MongoDB → MooFile |
| `--uri` | MongoDB connection URI (must include database name, e.g. `mongodb://localhost/mydb`) |
| `--collection` | MongoDB collection name |
| `--drop` | Drop target MongoDB collection before exporting |
| `--indexes FIELDS` | Comma-separated fields to index on import (MooFile side) |
| `--quiet` | Suppress progress output |

```bash
# Export to MongoDB
moo2mongo users.bson --uri mongodb://localhost/mydb --collection users

# Export with drop (replace existing data)
moo2mongo users.bson --uri mongodb://localhost/mydb --collection users --drop

# Import from MongoDB
moo2mongo --import users.bson --uri mongodb://localhost/mydb --collection users --indexes email
```

---

### moo2sqlite

Export/import between a `.bson` collection and a SQLite database table.

Nested documents and arrays are flattened to JSON strings in SQLite; they are restored automatically on import.

```
moo2sqlite [--import] [--table <name>] [--drop] [--indexes FIELDS] [--quiet] <src> <dst>
```

| Flag | Description |
|---|---|
| *(no flag)* | Export: `<collection.bson>` → `<database.sqlite>` |
| `--import` | Import: `<database.sqlite>` → `<collection.bson>` |
| `--table` | SQLite table name (default: derived from `.bson` filename stem) |
| `--drop` | Drop existing table before export |
| `--indexes FIELDS` | Comma-separated fields to index on import (MooFile side) |
| `--quiet` | Suppress progress output |

```bash
# Export to SQLite (table name: "users", derived from "users.bson")
moo2sqlite users.bson users.db

# Export to a named table, replacing existing data
moo2sqlite users.bson users.db --table people --drop

# Import from SQLite
moo2sqlite --import users.db users.bson --table people --indexes email,age
```

All columns are stored as `TEXT`. The `_id` field becomes the `TEXT PRIMARY KEY`.

---

## Language Bindings

MooFile's core is written in Rust. In addition to Python (via PyO3), the full API is
exposed through a **C shared library** (`libmoofile.so` / `.dylib` / `.dll`) that
all other languages consume via FFI. Every binding passes documents as **JSON strings**
across the boundary.

| Language | Approach | Directory | Tests | Example |
|----------|----------|-----------|:-----:|:-------:|
| **Python** | PyO3 native (or pure-Python) | `bindings/python/` | 307 | `examples/` |
| **C** | `extern "C"` from Rust | `bindings/c/` | 73 | `example.c` |
| **C++** | RAII wrapper over C API | `bindings/c/include/moofile.hpp` | 43 | (inline) |
| **Node.js** | `koffi` FFI (pure JS) | `bindings/node/` | 22 | `example.js` |
| **Go** | cgo + C header | `bindings/go/` | 23 | `example/main.go` |
| **Java** | Foreign Function & Memory API (JDK 22+) | `bindings/java/` | 31 | `Example.java` |
| **C#** | P/Invoke | `bindings/csharp/` | 32 | `Moofile.Example/` |

### Autoembedding across languages

The autoembedding feature (local voyage-4-nano via ONNX Runtime) works
**in every binding**, Python included. Model loading and inference happen entirely
inside the Rust core, so the `auto_embed` config is identical across all of them
(the pure-Python fallback is the one exception — it cannot run a model):

```json
{
  "vector_indexes": {"embedding": 2048},
  "auto_embed": {
    "content": {
      "target": "embedding",
      "dims": 2048,
      "precision": "int8"
    }
  }
}
```

See [`bindings/README.md`](../bindings/README.md) for build instructions,
usage examples, and test results for each language.

---

## Examples

See the [`examples/`](../examples/) directory:

| File | Description |
|---|---|
| `basic_crud.py` | Insert, find, update, delete — the complete CRUD tour |
| `contacts_app.py` | A realistic contacts manager with filtering and updates |
| `analytics.py` | Sales analytics with `group().agg()` pipeline |
| `event_log.py` | Structured event log with time-based purging and compaction |
| `import_export.py` | CLI tools in action: JSON, SQLite, and MongoDB round-trips |

### End-to-End Examples

#### 1. Filter + Vector Search

```python
from moofile import Collection
import numpy as np

with Collection("docs.bson", vector_indexes={"embedding": 384}) as db:
    # Pre-filter by category, then find similar documents by embedding
    query_vector = np.random.randn(384).tolist()
    
    results = (
        db.find({"category": "AI", "published": True})
        .vector_search("embedding", query_vector, limit=5)
        .to_list()
    )
    
    # Unpack tuples: each result is (document, similarity_score)
    for doc, similarity in results:
        print(f"{doc['title']}: {similarity:.3f}")
```

#### 2. Full Analytics Pipeline  

```python
from moofile import Collection, count, mean, sum, max

with Collection("sales.bson", indexes=["region", "date"]) as db:
    # Complex analytics: filter → group → aggregate → sort → limit
    monthly_stats = (
        db.find({
            "date": {"$gte": "2024-01-01"}, 
            "status": "completed"
        })
        .group("region")
        .agg(
            count(),                  # Total transactions
            sum("amount"),           # Revenue per region
            mean("amount"),          # Average order value  
            max("date")              # Latest transaction
        )
        .sort("sum_amount", descending=True)
        .limit(10)
        .to_list()
    )
    
    for row in monthly_stats:
        print(f"Region: {row['region']}")
        print(f"  Revenue: ${row['sum_amount']:,.2f}")
        print(f"  Transactions: {row['count']}")
        print(f"  Avg Order: ${row['mean_amount']:.2f}")
```

#### 3. Data Lifecycle Management

```python
from moofile import Collection, DocumentNotFoundError

with Collection("users.bson", indexes=["email", "last_login"]) as db:
    # Insert new user
    user = db.insert({
        "email": "alice@example.com",
        "name": "Alice Smith", 
        "credits": 100,
        "last_login": "2024-01-15"
    })
    user_id = user["_id"]  # Capture the auto-generated ID
    
    # Update user activity  
    try:
        db.update_one(
            {"_id": user_id}, 
            set={"last_login": "2024-01-20"},
            inc={"credits": -25}
        )
        print("User updated successfully")
    except DocumentNotFoundError:
        print("User not found!")
    
    # Find updated user
    updated_user = db.find_one({"email": "alice@example.com"})
    if updated_user:
        print(f"Credits remaining: {updated_user['credits']}")
        
    # Archive inactive users
    archived_count = db.update_many(
        {"last_login": {"$lt": "2024-01-01"}},
        set={"status": "archived"}
    )
    print(f"Archived {archived_count} inactive users")
```
