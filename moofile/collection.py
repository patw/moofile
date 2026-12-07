"""Main Collection class — the primary public interface to MooFile."""

import binascii
import json
import os
import pickle
import struct
import time

import bson
from datetime import datetime, timezone

from .errors import (
    CorruptRecordError,
    DocumentNotFoundError,
    DuplicateKeyError,
    InvalidUpdateError,
    ReadOnlyError,
)
from .index import IndexManager
from .operators import values_equal
from .query import Query, copy_doc, matches, validate_filter
from .query import _element_matches_query
from .storage import (
    RECORD_LIVE,
    RECORD_REPLACEMENT,
    RECORD_TOMBSTONE,
    RepairGap,
    RepairReport,
    StorageEngine,
    compact,
    repair_file,
    scan_file,
    scan_from,
)


#: Pickle cache layout version.  Bumped when the in-memory index structures
#: change shape, so stale caches are rejected instead of misread.
#:   1 -> 2: posting lists changed from list to insertion-ordered dict
#:   2 -> 3: the fingerprint gained the data file's (dev, ino)
#:   3 -> 4: array values in indexed fields now contribute one index entry
#:           per element (MongoDB semantics); an older cache would be
#:           structurally valid but silently miss array-element matches.
_CACHE_VERSION = 4


def _generate_id() -> str:
    """Generate a random 12-byte hex string for use as _id."""
    return binascii.hexlify(os.urandom(12)).decode()


def _normalize(doc: dict) -> dict:
    """Round-trip a document through BSON.

    Documents used to be stored in the index exactly as the caller passed them,
    so a read returned the original Python objects (``Binary``, tz-aware
    ``datetime``) while a read after a cold reopen returned whatever BSON
    decoding produced (``bytes``, naive ``datetime``).  The answer therefore
    depended on whether the pickle cache happened to be valid, and differed
    from the Rust engine, which always stores the decoded form.

    Normalising on the way in makes a read equal what is on disk in every case.
    The round-trip also deep-copies, so it subsumes copy_doc on write paths.
    """
    return bson.decode(bson.encode(doc))


def _prepare_filter(filter_dict: dict) -> dict:
    """Validate a filter and normalise its values through BSON.

    Stored documents are BSON-normalised (see _normalize), so filter values
    must be too: a tz-aware datetime in a query would otherwise never match the
    naive-UTC datetime on disk.  The Rust backend gets this for free because
    filters cross the FFI boundary through the same encoder.

    Once per query, not once per document.
    """
    validate_filter(filter_dict)
    return _normalize(filter_dict) if filter_dict else filter_dict


def _check_id(_id) -> None:
    """Reject a non-string _id.

    The Rust engine skips records whose _id is not a BSON string when it
    replays the file, so accepting one here would write a document to disk
    that silently disappears the next time the collection is opened by the
    native backend.  Both implementations reject it up front instead.
    """
    if not isinstance(_id, str):
        from .errors import InvalidIdError
        raise InvalidIdError(f"_id must be a string, got {type(_id).__name__}")


class Collection:
    """
    An embedded, single-file document store.

    Usage::

        db = Collection("mydata.bson", indexes=["email", "age"])
        doc = db.insert({"name": "alice", "email": "alice@example.com"})
        results = db.find({"age": {"$gt": 25}}).sort("age").to_list()

    Use as a context manager for automatic close::

        with Collection("mydata.bson") as db:
            db.insert({"name": "bob"})
    """

    def __init__(
        self,
        path: str,
        indexes=None,
        vector_indexes=None,
        text_indexes=None,
        readonly: bool = False,
        schema=None,
        durability: str = "os",
        auto_embed=None,
        model_cache_dir=None,
        repair: bool = False,
    ) -> None:
        # Accepted so that both backends have the same constructor signature —
        # a TypeError here would make a portable `auto_embed` block look like a
        # typo rather than a missing capability.  Running an embedding model is
        # the one thing this implementation cannot do; see semantic() below.
        if auto_embed:
            raise NotImplementedError(
                "auto_embed requires the Rust backend — the pure-Python "
                "implementation cannot run embedding models. Install a native "
                "wheel (pip install moofile) or build the extension with "
                "`maturin develop --release`. Embed text yourself and pass the "
                "vectors to vector_search() if you need to stay on pure Python."
            )

        self._path = path
        self._readonly = readonly
        self._schema = schema  # informational only in v1; not enforced
        self._meta_path = path + ".meta"
        self._cache_path = path + ".cache"
        self._lock_path = path + ".lock"
        self._total_records: int = 0
        self._storage: StorageEngine | None = None
        self._loaded_from_cache: bool = False
        self._dirty: bool = False
        self._lock_fd = None
        # Byte offset / mtime of the data file that the in-memory index has
        # replayed up to.  Another process may append at any time; the format
        # is append-only, so their records are always a suffix and _catch_up
        # replays just that.  The cache must be stamped with THIS basis, not
        # the file's current size, or it will claim to describe records this
        # handle never saw.
        self._known_len = 0
        self._known_mtime_ns = 0
        # Identity of the file our storage fd refers to.  compact() renames a
        # fresh file over the path, so any other handle keeps writing into the
        # now-unlinked old inode and loses everything it appends.  Detecting
        # the swap forces a reload *and* a storage reopen.
        self._known_ino = None
        self._batch: "BatchContext | None" = None

        declared = list(indexes or [])
        vector_fields = dict(vector_indexes or {})
        text_fields = list(text_indexes or [])

        # Acquire advisory lock to prevent silent corruption from
        # multi-process access.
        self._acquire_lock()

        if not readonly:
            # Create the data file if it does not exist
            if not os.path.exists(path):
                open(path, "wb").close()
            self._save_meta(declared, vector_fields, text_fields)

        loaded_indexes, loaded_vector_indexes, loaded_text_indexes = self._load_meta(
            declared, vector_fields, text_fields
        )
        self._storage = StorageEngine(path, readonly=readonly, durability=durability)
        self._index_manager = IndexManager(
            loaded_indexes, loaded_vector_indexes, loaded_text_indexes
        )
        try:
            self._load_from_file()
        except CorruptRecordError:
            # A damaged record mid-file is unrecoverable by the scanner alone.
            # With repair=True the caller has said they would rather lose the
            # damaged span than not start; salvage the file and replay it once
            # more.  Without it, the error stands.
            if not repair or readonly:
                raise
            self._storage.close()
            repair_file(path)
            self._storage.reopen()
            self._delete_cache()
            self._index_manager = IndexManager(
                loaded_indexes, loaded_vector_indexes, loaded_text_indexes
            )
            self._load_from_file()

    @staticmethod
    def repair(path: str) -> RepairReport:
        """
        Salvage a damaged data file, without needing to open it first.

        Keeps every record that decodes and drops the byte spans that do not,
        resynchronising past damage where an intact record follows it and
        truncating where none does.  Surviving records are copied verbatim and
        in order, so the repaired log replays to exactly the state its intact
        part describes.

        This is a static method rather than an instance one because the case
        it exists for is a file that the constructor refuses — at which point
        there is no Collection to call a method on.  Nothing else in the public
        API can reach the file.

        The rewrite is staged through a temp file and renamed into place, under
        the same exclusive lock writes take, so it is safe against other
        processes holding the file open: they see the inode change and reload.
        A file with nothing wrong is left untouched and reported as such.

        Returns a RepairReport describing what was kept and what was dropped.
        """
        if not os.path.exists(path):
            return RepairReport()

        # Take the lock writes take: a repair rewrites the file wholesale, so
        # interleaving it with another process's append would drop that append.
        # Best-effort, like every other lock acquisition here.
        lock_fd = None
        try:
            lock_fd = os.open(path + ".lock", os.O_RDWR | os.O_CREAT, 0o644)
            try:
                import fcntl
                fcntl.flock(lock_fd, fcntl.LOCK_EX)
            except (ImportError, OSError):
                pass
        except OSError:
            lock_fd = None

        try:
            report = repair_file(path)
        finally:
            if lock_fd is not None:
                try:
                    import fcntl
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                except (ImportError, OSError):
                    pass
                os.close(lock_fd)

        # The cache describes the pre-repair file; it is wrong now, and its
        # (length, mtime) stamp would not catch that on its own.
        if report.rewritten:
            try:
                os.remove(path + ".cache")
            except OSError:
                pass

        return report

    # -----------------------------------------------------------------------
    # Insert
    # -----------------------------------------------------------------------

    def insert(self, doc: dict) -> dict:
        """
        Insert a single document.

        If _id is absent it is generated automatically.
        Returns the document with _id populated.
        Raises DuplicateKeyError if _id already exists.
        """
        self._require_write()
        if self._batch is not None:
            return self._batch.insert(doc)
        doc = copy_doc(doc)
        if "_id" not in doc:
            doc["_id"] = _generate_id()
        _check_id(doc["_id"])
        doc = _normalize(doc)
        # The duplicate check must happen under the same lock hold as the
        # append, and after _catch_up, or a concurrent writer's record for this
        # _id is invisible and we write a second one for the same key.
        with self._with_write_lock():
            if self._index_manager.get(doc["_id"]) is not None:
                raise DuplicateKeyError(f"Duplicate _id: {doc['_id']!r}")
            self._storage.append(RECORD_LIVE, doc)
            self._index_manager.add(doc)
            self._total_records += 1
        self._dirty = True
        return doc

    def insert_many(self, docs: list) -> list:
        """Insert multiple documents. Returns a list of inserted documents.

        Holds the file lock once for the whole batch: going through insert()
        per document meant one flock/unflock pair and one reconciliation each,
        which dominated bulk loads.
        """
        self._require_write()
        if self._batch is not None:
            # With a batch open the per-document path buffers instead of
            # writing, so keep using it.
            return [self.insert(doc) for doc in docs]

        prepared = []
        for doc in docs:
            doc = copy_doc(doc)
            if "_id" not in doc:
                doc["_id"] = _generate_id()
            _check_id(doc["_id"])
            prepared.append(_normalize(doc))

        with self._with_write_lock():
            # All-or-nothing: a duplicate -- already present, or twice in
            # this call -- fails before anything is written.
            seen = set()
            for doc in prepared:
                _id = doc["_id"]
                if _id in seen or self._index_manager.get(_id) is not None:
                    raise DuplicateKeyError(f"Duplicate _id: {_id!r}")
                seen.add(_id)
            self._storage.append_batch([(RECORD_LIVE, doc) for doc in prepared])
            for doc in prepared:
                self._index_manager.add(doc)
            self._total_records += len(prepared)
        self._dirty = True
        return prepared

    # -----------------------------------------------------------------------
    # Update
    # -----------------------------------------------------------------------

    def update_one(
        self,
        where: dict,
        set: dict = None,
        unset: list = None,
        inc: dict = None,
        push: dict = None,
        add_to_set: dict = None,
        pull: dict = None,
        upsert: bool = False,
    ) -> bool:
        """
        Update the first document matching *where*.

        Operators:
            set         – dict of field→value to set
            unset       – list of field names to remove
            inc         – dict of field→delta to increment
            push        – dict of field→value to append as one array element
            add_to_set  – dict of field→value to append only if not present
            pull        – dict of field→operand; removes every array element
                          matching the operand (scalar by equality, document
                          as a per-element condition)

        With *upsert*, a filter that matches nothing inserts a document
        seeded from the filter's equality conditions plus the operators —
        one atomic call instead of find-then-insert-else-update.

        Returns True if a document was updated (or inserted by upsert).
        Raises DocumentNotFoundError if no document matches and upsert is
        not set.  Raises InvalidUpdateError if an array operator is applied
        to an existing non-array field, as in MongoDB.
        """
        self._require_write()
        where = _prepare_filter(where)
        if self._batch is not None:
            return self._batch.update_one(where, set, unset, inc, push, add_to_set, pull, upsert)
        # Match and write under a single lock hold, so the document we picked
        # is still the one we update.
        with self._with_write_lock():
            docs = self._get_docs(where)
            if not docs:
                if not upsert:
                    raise DocumentNotFoundError(f"No document matches: {where!r}")
                new_doc = _apply_update(_seed_doc(where), set, unset, inc, push, add_to_set, pull)
                if self._index_manager.get(new_doc["_id"]) is not None:
                    raise DuplicateKeyError(f"Duplicate _id: {new_doc['_id']!r}")
                self._storage.append(RECORD_LIVE, new_doc)
                self._index_manager.add(new_doc)
                self._total_records += 1
                self._dirty = True
                return True
            old_doc = docs[0]
            new_doc = _apply_update(old_doc, set, unset, inc, push, add_to_set, pull)
            self._storage.append(RECORD_REPLACEMENT, new_doc)
            self._index_manager.remove(old_doc["_id"])
            self._index_manager.add(new_doc)
            self._total_records += 1
        self._dirty = True
        return True

    def update_many(
        self,
        where: dict,
        set: dict = None,
        unset: list = None,
        inc: dict = None,
        push: dict = None,
        add_to_set: dict = None,
        pull: dict = None,
        upsert: bool = False,
    ) -> int:
        """
        Update all documents matching *where*.

        With *upsert* and no matches, inserts exactly one document (as
        MongoDB's update_many upsert does) and returns 1.  See update_one
        for the operator dictionary.

        Returns the count of updated documents.
        """
        self._require_write()
        where = _prepare_filter(where)
        if self._batch is not None:
            return self._batch.update_many(where, set, unset, inc, push, add_to_set, pull, upsert)
        count = 0
        with self._with_write_lock():
            docs = self._get_docs(where)
            if not docs and upsert:
                new_doc = _apply_update(_seed_doc(where), set, unset, inc, push, add_to_set, pull)
                if self._index_manager.get(new_doc["_id"]) is not None:
                    raise DuplicateKeyError(f"Duplicate _id: {new_doc['_id']!r}")
                self._storage.append(RECORD_LIVE, new_doc)
                self._index_manager.add(new_doc)
                self._total_records += 1
                count = 1
            for old_doc in docs:
                new_doc = _apply_update(old_doc, set, unset, inc, push, add_to_set, pull)
                self._storage.append(RECORD_REPLACEMENT, new_doc)
                self._index_manager.remove(old_doc["_id"])
                self._index_manager.add(new_doc)
                self._total_records += 1
                count += 1
        if count > 0:
            self._dirty = True
        return count

    def replace_one(self, where: dict, new_doc: dict) -> bool:
        """
        Replace the entire document matching *where* with *new_doc*.

        The original _id is preserved.
        Raises DocumentNotFoundError if no document matches.
        """
        self._require_write()
        where = _prepare_filter(where)
        if self._batch is not None:
            return self._batch.replace_one(where, new_doc)
        with self._with_write_lock():
            docs = self._get_docs(where)
            if not docs:
                raise DocumentNotFoundError(f"No document matches: {where!r}")
            old_doc = docs[0]
            replacement = _normalize(copy_doc(new_doc))
            replacement["_id"] = old_doc["_id"]
            self._storage.append(RECORD_REPLACEMENT, replacement)
            self._index_manager.remove(old_doc["_id"])
            self._index_manager.add(replacement)
            self._total_records += 1
        self._dirty = True
        return True

    # -----------------------------------------------------------------------
    # Delete
    # -----------------------------------------------------------------------

    def delete_one(self, where: dict) -> bool:
        """
        Delete the first document matching *where*.

        Returns True if a document was deleted, False if nothing matched.
        """
        self._require_write()
        where = _prepare_filter(where)
        if self._batch is not None:
            return self._batch.delete_one(where)
        with self._with_write_lock():
            docs = self._get_docs(where)
            if not docs:
                return False
            doc = docs[0]
            self._storage.append(RECORD_TOMBSTONE, {"_id": doc["_id"]})
            self._index_manager.remove(doc["_id"])
            self._total_records += 1
        self._dirty = True
        return True

    def delete_many(self, where: dict) -> int:
        """
        Delete all documents matching *where*.

        Returns the count of deleted documents.
        """
        self._require_write()
        where = _prepare_filter(where)
        if self._batch is not None:
            return self._batch.delete_many(where)
        count = 0
        with self._with_write_lock():
            docs = self._get_docs(where)
            for doc in docs:
                self._storage.append(RECORD_TOMBSTONE, {"_id": doc["_id"]})
                self._index_manager.remove(doc["_id"])
                self._total_records += 1
                count += 1
        if count > 0:
            self._dirty = True
        return count

    # -----------------------------------------------------------------------
    # Query
    # -----------------------------------------------------------------------

    def find(self, filter_dict: dict = None) -> Query:
        """Return a lazy Query object. No work is done until a terminal method is called."""
        filter_dict = _prepare_filter(filter_dict or {})
        return Query(self, filter_dict)

    def find_one(self, filter_dict: dict = None):
        """Return the first matching document, or None."""
        return self.find(filter_dict or {}).first()

    def count(self, filter_dict: dict = None) -> int:
        """Count documents matching *filter_dict* (all documents if omitted)."""
        return self._count_docs(_prepare_filter(filter_dict or {}))

    def exists(self, filter_dict: dict) -> bool:
        """Return True if at least one document matches *filter_dict*."""
        return self.find_one(filter_dict) is not None

    # -----------------------------------------------------------------------
    # Utility
    # -----------------------------------------------------------------------

    def stats(self) -> dict:
        """
        Return database statistics::

            {
                "documents":       42150,
                "dead_records":    3201,
                "file_size_bytes": 8421000,
                "dead_ratio":      0.07,
            }
        """
        live = len(self._index_manager._documents)
        dead = self._total_records - live
        file_size = os.path.getsize(self._path) if os.path.exists(self._path) else 0
        ratio = dead / self._total_records if self._total_records > 0 else 0.0
        return {
            "documents": live,
            "dead_records": dead,
            "file_size_bytes": file_size,
            "dead_ratio": ratio,
        }

    def compact(self) -> None:
        """
        Rewrite the data file keeping only the latest live version of each document.

        Safe to interrupt — if it fails the original file is untouched.
        """
        self._require_write()
        self._storage.close()
        try:
            # The live set must be computed *after* _catch_up (which
            # _with_write_lock runs under the exclusive lock), or compaction
            # rewrites the file from a stale snapshot and permanently destroys
            # another process's records.
            with self._with_write_lock():
                live_docs = self._index_manager.all_docs()
                compact(self._path, live_docs)
                self._total_records = len(live_docs)
        finally:
            self._storage.reopen()
        # The BSON file was rewritten — cache is definitely stale.
        self._delete_cache()
        self._dirty = True

    def sync(self) -> None:
        """
        Flush and fsync the data file, ensuring all buffered writes are
        durable on disk.

        With durability='os' (default) or durability='none', writes are
        only flushed to the OS page cache.  This method forces an fsync,
        making all prior writes durable across power loss.

        Useful for batched durability: insert many documents with the fast
        default durability, then call sync() once.
        """
        if self._storage is not None:
            self._storage.sync()

    def batch(self) -> "BatchContext":
        """
        Return a context manager for atomic batch writes.

        All write operations (insert, update, delete) performed within
        the ``with`` block are buffered and applied atomically on
        commit — a single storage append, a single flush/fsync, and
        all index mutations applied together.

        If an exception occurs within the ``with`` block, the batch is
        rolled back entirely: no records are appended and no indexes
        are mutated.

        Usage::

            with db.batch() as b:
                db.insert({"name": "alice"})
                db.update_one({"name": "bob"}, set={"status": "active"})
                db.delete_one({"name": "charlie"})
            # All three operations committed atomically here.

        Properties:
            - **Transactional visibility**: reads within the batch see
              the pre-batch state.  Buffered writes become visible only
              after commit.
            - **Batched I/O**: all records are appended in a single write
              with one flush/fsync.
            - **Rollback on exception**: if the ``with`` block raises,
              the batch is discarded.
            - **Crash semantics**: a crash mid-batch may commit a prefix
              of the batch (same as per-record semantics).
        """
        self._require_write()
        return BatchContext(self)

    def reembed(self, source_field: str) -> int:
        """
        Not available on the pure-Python backend.

        Present so that both backends expose the same surface: `auto_embed` is
        already refused in the constructor, so there is nothing here to
        re-embed, and a missing attribute would look like a version mismatch
        rather than a missing capability.
        """
        raise NotImplementedError(
            "reembed requires the Rust backend — the pure-Python "
            "implementation cannot run embedding models."
        )

    def reindex(self) -> None:
        """Rebuild all in-memory indexes by re-scanning the data file."""
        self._loaded_from_cache = False
        self._dirty = True
        self._load_from_file()

    def close(self) -> None:
        """Close the collection, saving the cache if needed (Option B).

        - Loaded from cache, no writes → skip (cache still valid).
        - Rebuilt from scan, or writes occurred → write a fresh cache.
        """
        if self._storage is not None:
            # Close the storage handle FIRST so the data file's mtime
            # is settled before we capture it for the cache fingerprint.
            self._storage.close()
            self._storage = None

        if not self._loaded_from_cache or self._dirty:
            self._save_cache()

        self._release_lock()

    # --- Context manager protocol ---

    def __enter__(self) -> "Collection":
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def __del__(self) -> None:
        # A constructor that raised before its attributes were assigned still
        # leaves an object for the collector to finalise.  Without this guard
        # the AttributeError from close() is reported as an unraisable
        # exception during GC, which buries the real construction error.
        if getattr(self, "_storage", None) is None and not hasattr(self, "_lock_fd"):
            return
        self.close()

    # -----------------------------------------------------------------------
    # Internal helpers (used by Query)
    # -----------------------------------------------------------------------

    def _get_docs(self, filter_dict: dict) -> list:
        """Return all documents matching filter_dict, using indexes when possible."""
        # Another process may have appended since we last looked; without this
        # a long-lived reader never observes a writer's records.  Costs one
        # stat when nothing changed.
        self._catch_up()
        if not filter_dict:
            return self._index_manager.all_docs()

        candidates = self._try_index(filter_dict)
        if candidates is not None:
            return [doc for doc in candidates if matches(doc, filter_dict)]

        # Full scan
        return [
            doc
            for doc in self._index_manager.all_docs()
            if matches(doc, filter_dict)
        ]

    def _count_docs(self, filter_dict: dict) -> int:
        self._catch_up()
        if not filter_dict:
            return len(self._index_manager._documents)
        return len(self._get_docs(filter_dict))

    def _try_index(self, filter_dict: dict) -> list | None:
        """
        Attempt to use an index for the filter.

        Returns a (possibly over-broad) candidate list, or None if no index
        can be applied and a full scan is needed.
        """
        # Logical operators at the top level — can't use a single index
        for key in filter_dict:
            if key.startswith("$"):
                return None

        # `_id` needs no declared index: `_documents` is keyed by it.  Without
        # this, find/update/delete by `_id` was a full scan.
        if "_id" in filter_dict:
            ids = self._id_candidates(filter_dict["_id"])
            if ids is not None:
                docs = self._index_manager._documents
                return [docs[i] for i in ids if i in docs]

        # Look for the first top-level field that is indexed
        for field, condition in filter_dict.items():
            if field not in self._index_manager._indexes:
                continue

            if not isinstance(condition, dict):
                # Implicit $eq — exact lookup
                return self._index_manager.get_by_field_exact(field, condition)

            op_keys = set(condition.keys())

            if "$eq" in op_keys:
                return self._index_manager.get_by_field_exact(field, condition["$eq"])

            range_ops = op_keys & {"$gt", "$gte", "$lt", "$lte"}
            if range_ops and not (op_keys - range_ops):
                # Only range operators present — use range scan
                min_val = max_val = None
                min_inc = max_inc = True
                for op, val in condition.items():
                    if op == "$gt":
                        min_val, min_inc = val, False
                    elif op == "$gte":
                        min_val, min_inc = val, True
                    elif op == "$lt":
                        max_val, max_inc = val, False
                    elif op == "$lte":
                        max_val, max_inc = val, True
                return self._index_manager.get_by_field_range(
                    field, min_val, max_val, min_inc, max_inc
                )

        return None  # no usable index found

    @staticmethod
    def _id_candidates(condition) -> list | None:
        """The `_id`s an `_id` condition can match, or None to scan.

        Only string operands are planned: `_id` is always a string, so
        anything else is left to the scan, which is slow but cannot be wrong.
        """
        if isinstance(condition, str):
            return [condition]
        if not isinstance(condition, dict):
            return None
        if "$eq" in condition:
            value = condition["$eq"]
            return [value] if isinstance(value, str) else None
        values = condition.get("$in")
        if isinstance(values, list) and all(isinstance(v, str) for v in values):
            return list(dict.fromkeys(values))
        return None

    # -----------------------------------------------------------------------
    # File management helpers
    # -----------------------------------------------------------------------

    def _acquire_lock(self) -> None:
        """Open the lock file handle for later use during writes.

        No lock is held during normal operation — this allows multiple
        processes to open the same file simultaneously (e.g. a web UI
        and multiple bot readers).  An exclusive lock is acquired only
        briefly inside ``_with_write_lock`` to serialize concurrent
        multi-process appends.
        """
        try:
            import fcntl  # noqa: F401 — check availability
        except ImportError:
            self._lock_fd = None  # Windows — no file locking available
            return

        try:
            self._lock_fd = open(self._lock_path, "a+")
        except (OSError, IOError):
            self._lock_fd = None  # best-effort — writes won't be serialized

    def _with_write_lock(self):
        """Context manager: acquire an exclusive lock for the duration of
        a write operation, then release it.

        Uses blocking mode (no ``LOCK_NB``) so the write waits for any
        other process that is currently writing.  Since no process holds
        a lock during normal operation, this only blocks briefly during
        concurrent writes.
        """
        from contextlib import contextmanager
        import fcntl

        @contextmanager
        def _cm():
            if self._lock_fd is None:
                self._catch_up()
                yield
                self._mark_synced()
                return
            fcntl.flock(self._lock_fd.fileno(), fcntl.LOCK_EX)
            try:
                # Pick up anyone else's writes before appending our own, so the
                # index (and the cache derived from it) covers the whole file.
                self._catch_up()
                yield
                self._mark_synced()
            finally:
                fcntl.flock(self._lock_fd.fileno(), fcntl.LOCK_UN)

        return _cm()

    def _release_lock(self) -> None:
        """Release the advisory lock."""
        if self._lock_fd is not None:
            try:
                self._lock_fd.close()
            except OSError:
                pass
            self._lock_fd = None

    def _apply_record(self, record_type: int, doc: dict) -> None:
        """Apply one scanned record to the index (last write wins per _id)."""
        _id = doc.get("_id")
        if _id is None:
            return
        if record_type in (RECORD_LIVE, RECORD_REPLACEMENT):
            if self._index_manager.get(_id) is not None:
                self._index_manager.remove(_id)
            self._index_manager.add(doc)
        elif record_type == RECORD_TOMBSTONE:
            self._index_manager.remove(_id)

    def _catch_up(self) -> None:
        """Reconcile the in-memory index with the data file.

        Three cases: unchanged (one stat, no work), grew (replay just the new
        suffix), or shrank (someone compacted — full reload).

        A partial record at the tail is NOT truncated here: with multiple
        processes it most likely means another writer is mid-append, and
        truncating would destroy their record.  We stop before it and pick it
        up next time.
        """
        if self._batch is not None or self._storage is None:
            # Mid-batch the index deliberately reflects pre-batch state.
            return
        ident = self._file_identity()
        if ident is None:
            return
        length, mtime_ns, ino = ident
        # A different inode means the file was replaced (compaction) — our
        # storage fd points at a dead inode and must be reopened.
        if ino != self._known_ino or length < self._known_len:
            self._full_reload()
            return
        if length == self._known_len and mtime_ns == self._known_mtime_ns:
            return

        records, truncate_to = scan_from(self._path, self._known_len)
        for _offset, record_type, doc in records:
            self._apply_record(record_type, doc)
        self._total_records += len(records)
        self._known_len = truncate_to if truncate_to is not None else length
        self._known_mtime_ns = mtime_ns
        self._known_ino = ino

    def _full_reload(self) -> None:
        """Rebuild the whole index from the file (used when it was rewritten)."""
        # Repoint the storage handle at the current file: after a compaction
        # our fd refers to the unlinked old inode, so appends would be lost.
        if self._storage is not None:
            self._storage.reopen()
        self._index_manager.clear()
        records, truncate_to = scan_file(self._path)
        for _offset, record_type, doc in records:
            self._apply_record(record_type, doc)
        self._index_manager.rebuild_vector_indexes()
        self._total_records = len(records)
        ident = self._file_identity() or (0, 0, None)
        self._known_len = truncate_to if truncate_to is not None else ident[0]
        self._known_mtime_ns = ident[1]
        self._known_ino = ident[2]
        self._loaded_from_cache = False

    def _mark_synced(self) -> None:
        """Record that this handle is in sync with the file as it stands now.
        Called after our own writes, which are already applied in memory."""
        ident = self._file_identity()
        if ident is not None:
            self._known_len, self._known_mtime_ns, self._known_ino = ident

    def _load_from_file(self) -> None:
        """Scan the BSON file and build in-memory indexes from scratch,
        or load from cache if valid."""
        self._index_manager.clear()
        self._total_records = 0

        if not os.path.exists(self._path):
            return

        # --- Try the disposable cache first ---
        if self._try_load_cache():
            self._loaded_from_cache = True
            self._mark_synced()
            return
        self._loaded_from_cache = False

        # --- Cache miss: rebuild from BSON scan ---
        records, truncate_to = scan_file(self._path)

        # Truncate partial trailing write if needed
        if truncate_to is not None and not self._readonly:
            self._storage.close()
            with open(self._path, "r+b") as f:
                f.truncate(truncate_to)
            self._storage.reopen()

        self._total_records = len(records)

        # Replay records; the last record for any _id wins
        for _offset, record_type, doc in records:
            _id = doc.get("_id")
            if _id is None:
                continue
            if record_type in (RECORD_LIVE, RECORD_REPLACEMENT):
                # Remove any previous version from the index
                if self._index_manager.get(_id) is not None:
                    self._index_manager.remove(_id)
                self._index_manager.add(doc)
            elif record_type == RECORD_TOMBSTONE:
                self._index_manager.remove(_id)

        # Rebuild vector indexes after loading all documents
        self._index_manager.rebuild_vector_indexes()
        self._mark_synced()

    # ------------------------------------------------------------------
    # Cache management
    # ------------------------------------------------------------------

    def _file_identity(self):
        """Return (size, mtime_ns, (dev, ino)) for the data file, or None.

        The identity is part of this because size and mtime alone cannot see a
        compact(): it renames a freshly written file over the path, and
        rewriting the same live set reproduces the same size — not by
        coincidence but by construction, since that is exactly what compaction
        does when there is nothing dead to drop.  (dev, ino) is the only part
        that always changes when the file is replaced.

        Platform note: os.stat populates st_ino on Windows too (the file
        index), so this check is live there, where the Rust backend's is not —
        it has no stable API for the file index and stamps 0.  The asymmetry
        only ever costs the stricter side a rebuild; see _try_load_cache.
        """
        try:
            st = os.stat(self._path)
            return (st.st_size, st.st_mtime_ns, (st.st_dev, st.st_ino))
        except OSError:
            return None

    def _try_load_cache(self) -> bool:
        """Try to load the index cache.  Returns True on hit, False on miss."""
        if not os.path.exists(self._cache_path):
            return False

        # Current data file fingerprint
        fp = self._file_identity()
        if fp is None:
            return False
        actual_len, actual_mtime_ns, actual_ident = fp

        try:
            with open(self._cache_path, "rb") as f:
                cache = pickle.load(f)
        except Exception:
            return False  # corrupt or wrong format

        # Validate magic + version
        if cache.get("_magic") != b"MOOF" or cache.get("_version") != _CACHE_VERSION:
            return False

        # Validate data file fingerprint (length + mtime + identity).
        #
        # A mismatch in any of the three is a miss, which only ever costs a
        # rebuild — so an identity that one platform can supply and another
        # cannot (or a cache file carried between them) errs the safe way.
        if cache.get("_data_file_length") != actual_len:
            return False
        if cache.get("_data_file_mtime_ns") != actual_mtime_ns:
            return False
        if cache.get("_data_file_ident") != actual_ident:
            return False

        # Validate index configuration matches
        expected_regular = set(self._index_manager._fields)
        expected_vector = set(self._index_manager._vector_fields.items())
        expected_text = set(self._index_manager._text_fields)

        if set(cache.get("_regular_fields", [])) != expected_regular:
            return False
        if set(cache.get("_vector_fields", {}).items()) != expected_vector:
            return False
        if set(cache.get("_text_fields", [])) != expected_text:
            return False

        # --- Cache hit: reconstruct the IndexManager ---
        self._index_manager._documents = cache["_documents"]
        self._index_manager._indexes = cache["_indexes"]
        self._index_manager._vector_indexes = cache["_vector_indexes"]
        self._index_manager._text_indexes = cache["_text_indexes"]
        self._index_manager._vectors_dirty = False
        self._total_records = cache["_total_records"]
        return True

    def _save_cache(self) -> None:
        """Save the current index state to a cache file (best-effort)."""
        if self._readonly:
            return

        # Stamp the file state the index actually describes.  With multiple
        # processes that differs from the current state: another writer may
        # have appended, or compacted, since.  Stamping the current state would
        # produce a cache that passes validation while silently omitting their
        # records.
        data_len, data_mtime_ns = self._known_len, self._known_mtime_ns

        cache = {
            "_magic": b"MOOF",
            "_version": _CACHE_VERSION,
            "_data_file_length": data_len,
            "_data_file_mtime_ns": data_mtime_ns,
            "_data_file_ident": self._known_ino,
            "_total_records": self._total_records,
            "_regular_fields": list(self._index_manager._fields),
            "_vector_fields": dict(self._index_manager._vector_fields),
            "_text_fields": list(self._index_manager._text_fields),
            "_documents": self._index_manager._documents,
            "_indexes": self._index_manager._indexes,
            "_vector_indexes": self._index_manager._vector_indexes,
            "_text_indexes": self._index_manager._text_indexes,
        }

        tmp_path = self._cache_path + ".tmp"
        try:
            with open(tmp_path, "wb") as f:
                pickle.dump(cache, f, protocol=pickle.HIGHEST_PROTOCOL)
            os.replace(tmp_path, self._cache_path)
        except Exception:
            # Cache is disposable — never fail on write error.
            try:
                os.remove(tmp_path)
            except OSError:
                pass

    def _delete_cache(self) -> None:
        """Delete the cache file if it exists."""
        try:
            os.remove(self._cache_path)
        except OSError:
            pass

    def _save_meta(self, indexes: list, vector_indexes: dict = None, text_indexes: list = None) -> None:
        """Persist (or update) the .meta file with the given index configurations."""
        existing: dict = {}
        if os.path.exists(self._meta_path):
            try:
                with open(self._meta_path) as f:
                    existing = json.load(f)
            except (json.JSONDecodeError, OSError):
                pass

        existing_indexes = existing.get("indexes", [])
        existing_vector_indexes = existing.get("vector_indexes", {})
        existing_text_indexes = existing.get("text_indexes", [])
        
        # Merge regular indexes, preserving order and removing duplicates
        merged_indexes = list(dict.fromkeys(existing_indexes + indexes))
        
        # Merge vector indexes
        merged_vector_indexes = {**existing_vector_indexes, **(vector_indexes or {})}
        
        # Merge text indexes
        merged_text_indexes = list(dict.fromkeys(existing_text_indexes + (text_indexes or [])))

        meta = {
            "version": 1,
            "indexes": merged_indexes,
            "vector_indexes": merged_vector_indexes,
            "text_indexes": merged_text_indexes,
            "created_at": existing.get(
                "created_at",
                datetime.now(timezone.utc).isoformat(),
            ),
        }
        with open(self._meta_path, "w") as f:
            json.dump(meta, f, indent=2)

    def _load_meta(self, declared: list, vector_indexes: dict, text_indexes: list) -> tuple:
        """Load persisted indexes from .meta and merge with declared indexes."""
        if os.path.exists(self._meta_path):
            try:
                with open(self._meta_path) as f:
                    meta = json.load(f)
                
                # Merge regular indexes
                persisted_indexes = meta.get("indexes", [])
                merged_indexes = list(dict.fromkeys(persisted_indexes + declared))
                
                # Merge vector indexes
                persisted_vector = meta.get("vector_indexes", {})
                merged_vector = {**persisted_vector, **vector_indexes}
                
                # Merge text indexes  
                persisted_text = meta.get("text_indexes", [])
                merged_text = list(dict.fromkeys(persisted_text + text_indexes))
                
                return merged_indexes, merged_vector, merged_text
                
            except (json.JSONDecodeError, OSError):
                pass
        return declared, vector_indexes, text_indexes

    def _require_write(self) -> None:
        if self._readonly:
            raise ReadOnlyError("Collection is open in read-only mode")


# ---------------------------------------------------------------------------
# Batch writes
# ---------------------------------------------------------------------------

class BatchContext:
    """
    Context manager for atomic batch writes.

    Created via ``db.batch()``.  See :meth:`Collection.batch` for usage.
    """

    def __init__(self, collection: "Collection") -> None:
        self._collection = collection
        # Buffered storage appends: [(record_type, doc), ...]
        self._records: list[tuple[int, dict]] = []
        # Buffered index mutations: [("add", doc) | ("remove", _id), ...]
        self._index_ops: list[tuple[str, ...]] = []
        # Working state overlay for validation: _id -> doc | None(deleted)
        self._overlay: dict = {}
        self._count: int = 0

    def __enter__(self) -> "BatchContext":
        self._collection._batch = self
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self._collection._batch = None
        if exc_type is not None:
            self.rollback()
        else:
            self.commit()
        return False  # don't suppress exceptions

    # --- Validation helpers ---

    def _get(self, _id):
        """Get a doc from the batch overlay or the live index."""
        if _id in self._overlay:
            return self._overlay[_id]  # None means deleted in this batch
        return self._collection._index_manager.get(_id)

    def _get_docs(self, filter_dict: dict) -> list:
        """Get docs matching filter from current view (pre-batch + batch changes)."""
        # Committed docs go through the planner; the overlay is always a
        # candidate, since a buffered write may have moved a document into
        # the filter's range and the index only describes committed state.
        candidates = self._collection._try_index(filter_dict) if filter_dict else None
        if candidates is None:
            candidates = self._collection._index_manager.all_docs()
        docs = {}
        for doc in candidates:
            docs[doc["_id"]] = doc
        # Apply overlay
        for _id, doc in self._overlay.items():
            if doc is None:
                docs.pop(_id, None)
            else:
                docs[_id] = doc
        if not filter_dict:
            return list(docs.values())
        from .query import matches
        return [doc for doc in docs.values() if matches(doc, filter_dict)]

    # --- Buffered write operations ---

    def insert(self, doc: dict) -> dict:
        doc = copy_doc(doc)
        if "_id" not in doc:
            doc["_id"] = _generate_id()
        _check_id(doc["_id"])
        doc = _normalize(doc)
        if self._get(doc["_id"]) is not None:
            raise DuplicateKeyError(f"Duplicate _id: {doc['_id']!r}")
        self._records.append((RECORD_LIVE, doc))
        self._index_ops.append(("add", doc))
        self._overlay[doc["_id"]] = doc
        self._count += 1
        return doc

    def insert_many(self, docs: list) -> list:
        return [self.insert(doc) for doc in docs]

    def update_one(
        self,
        where: dict,
        set: dict = None,
        unset: list = None,
        inc: dict = None,
        push: dict = None,
        add_to_set: dict = None,
        pull: dict = None,
        upsert: bool = False,
    ) -> bool:
        docs = self._get_docs(where)
        if not docs:
            if not upsert:
                raise DocumentNotFoundError(f"No document matches: {where!r}")
            new_doc = _apply_update(_seed_doc(where), set, unset, inc, push, add_to_set, pull)
            self._records.append((RECORD_LIVE, new_doc))
            self._index_ops.append(("add", new_doc))
            self._overlay[new_doc["_id"]] = new_doc
            self._count += 1
            return True
        old_doc = docs[0]
        new_doc = _apply_update(old_doc, set, unset, inc, push, add_to_set, pull)
        self._records.append((RECORD_REPLACEMENT, new_doc))
        self._index_ops.append(("remove", old_doc["_id"]))
        self._index_ops.append(("add", new_doc))
        self._overlay[old_doc["_id"]] = new_doc
        self._count += 1
        return True

    def update_many(
        self,
        where: dict,
        set: dict = None,
        unset: list = None,
        inc: dict = None,
        push: dict = None,
        add_to_set: dict = None,
        pull: dict = None,
        upsert: bool = False,
    ) -> int:
        docs = self._get_docs(where)
        count = 0
        if not docs and upsert:
            new_doc = _apply_update(_seed_doc(where), set, unset, inc, push, add_to_set, pull)
            self._records.append((RECORD_LIVE, new_doc))
            self._index_ops.append(("add", new_doc))
            self._overlay[new_doc["_id"]] = new_doc
            self._count += 1
            count += 1
        for old_doc in docs:
            new_doc = _apply_update(old_doc, set, unset, inc, push, add_to_set, pull)
            self._records.append((RECORD_REPLACEMENT, new_doc))
            self._index_ops.append(("remove", old_doc["_id"]))
            self._index_ops.append(("add", new_doc))
            self._overlay[old_doc["_id"]] = new_doc
            self._count += 1
            count += 1
        return count

    def replace_one(self, where: dict, new_doc: dict) -> bool:
        docs = self._get_docs(where)
        if not docs:
            raise DocumentNotFoundError(f"No document matches: {where!r}")
        old_doc = docs[0]
        replacement = _normalize(copy_doc(new_doc))
        replacement["_id"] = old_doc["_id"]
        self._records.append((RECORD_REPLACEMENT, replacement))
        self._index_ops.append(("remove", old_doc["_id"]))
        self._index_ops.append(("add", replacement))
        self._overlay[old_doc["_id"]] = replacement
        self._count += 1
        return True

    def delete_one(self, where: dict) -> bool:
        docs = self._get_docs(where)
        if not docs:
            return False
        doc = docs[0]
        self._records.append((RECORD_TOMBSTONE, {"_id": doc["_id"]}))
        self._index_ops.append(("remove", doc["_id"]))
        self._overlay[doc["_id"]] = None
        self._count += 1
        return True

    def delete_many(self, where: dict) -> int:
        docs = self._get_docs(where)
        count = 0
        for doc in docs:
            self._records.append((RECORD_TOMBSTONE, {"_id": doc["_id"]}))
            self._index_ops.append(("remove", doc["_id"]))
            self._overlay[doc["_id"]] = None
            self._count += 1
            count += 1
        return count

    # --- Commit / Rollback ---

    def commit(self) -> None:
        """Apply all buffered operations atomically."""
        if not self._records:
            return
        # Append all records in a single write with one flush
        with self._collection._with_write_lock():
            self._collection._storage.append_batch(self._records)
        # Apply all index mutations in order
        for op in self._index_ops:
            if op[0] == "add":
                self._collection._index_manager.add(op[1])
            elif op[0] == "remove":
                self._collection._index_manager.remove(op[1])
        self._collection._total_records += self._count
        self._collection._dirty = True
        self._records.clear()
        self._index_ops.clear()
        self._overlay.clear()
        self._count = 0

    def rollback(self) -> None:
        """Discard all buffered operations."""
        self._records.clear()
        self._index_ops.clear()
        self._overlay.clear()
        self._count = 0


# ---------------------------------------------------------------------------
# Module-level helper
# ---------------------------------------------------------------------------

def _apply_update(
    doc: dict,
    set_dict: dict | None,
    unset_list: list | None,
    inc_dict: dict | None,
    push: dict | None = None,
    add_to_set: dict | None = None,
    pull: dict | None = None,
) -> dict:
    """Apply $set / $unset / $inc / $push / $addToSet / $pull to a copy of *doc*.

    Mirrors ``apply_update`` in core/src/lib.rs: array operators create a
    missing field as an array, append one element per value, and raise
    InvalidUpdateError on an existing non-array field; $addToSet skips
    values already present; $pull removes every element matching its
    operand (scalar by equality, document as a per-element condition).
    """
    new_doc = copy_doc(doc)
    if set_dict:
        new_doc.update(set_dict)
    if unset_list:
        for field in unset_list:
            new_doc.pop(field, None)
    if inc_dict:
        for field, delta in inc_dict.items():
            new_doc[field] = new_doc.get(field, 0) + delta
    if push:
        for field, value in push.items():
            _push_value(new_doc, field, value, add_to_set=False, op_name="push")
    if add_to_set:
        for field, value in add_to_set.items():
            _push_value(new_doc, field, value, add_to_set=True, op_name="addToSet")
    if pull:
        for field, operand in pull.items():
            _pull_value(new_doc, field, operand)
    return _normalize(new_doc)


def _push_value(doc: dict, field: str, value, add_to_set: bool, op_name: str) -> None:
    current = doc.get(field)
    if current is None and field not in doc:
        doc[field] = [value]
        return
    if isinstance(current, list):
        if add_to_set and any(values_equal(e, value) for e in current):
            return
        current.append(value)
        return
    raise InvalidUpdateError(
        f"cannot apply ${op_name} to field '{field}': not an array"
    )


def _pull_value(doc: dict, field: str, operand) -> None:
    if field not in doc:
        return
    current = doc.get(field)
    if not isinstance(current, list):
        raise InvalidUpdateError(
            f"cannot apply $pull to field '{field}': not an array"
        )
    current[:] = [e for e in current if not _element_matches_query(e, operand)]


def _seed_doc(where: dict) -> dict:
    """Build the document an upsert inserts: seeded from the filter's
    equality conditions (bare values and ``$eq``; ``$and``/``$or`` and
    range/``$in`` conditions seed nothing, as in MongoDB), an ``_id`` from
    the filter when it carries a string one, otherwise generated.

    Mirrors ``seed_and_apply`` in core/src/lib.rs."""
    seed: dict = {}
    for k, v in where.items():
        if k.startswith("$"):
            continue
        if isinstance(v, dict) and any(kk.startswith("$") for kk in v):
            if "$eq" in v:
                seed[k] = v["$eq"]
        else:
            seed[k] = v
    if "_id" not in seed:
        seed["_id"] = _generate_id()
    _check_id(seed["_id"])
    return seed
