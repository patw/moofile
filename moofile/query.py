"""Query builder and filter evaluation."""

from .operators import apply_op, eq_matches, in_matches, values_equal

# Field-level operators understood by matches().  Kept in sync with
# FIELD_OPERATORS in core/src/query.rs.
_FIELD_OPERATORS = frozenset({
    "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$all", "$exists", "$elemMatch",
})


def copy_doc(value):
    """Return a deep copy of a BSON-shaped value.

    The in-memory index stores documents by reference.  Handing those objects
    straight back to callers meant a caller mutating a query result silently
    mutated the index itself — and, because ``close()`` pickles the index into
    the ``.cache`` file, that corruption survived a reopen and then vanished
    again whenever the cache was invalidated.  The Rust engine clones on read,
    so every public read path here copies too.

    Only dicts and lists are rebuilt; every other BSON value (str, int, float,
    bool, None, bytes, datetime, ObjectId, Binary) is immutable and safe to
    share.  That makes this ~2.4x faster than copy.deepcopy.
    """
    if isinstance(value, dict):
        return {k: copy_doc(v) for k, v in value.items()}
    if isinstance(value, list):
        return [copy_doc(v) for v in value]
    return value


def sort_key(value):
    """Key giving the total order used by sort() and the min/max aggregations.

    Mirrors ``sort_cmp`` in core/src/query.rs, which is the system of record:
    MongoDB's cross-type order (null/missing < numbers < strings < objects <
    arrays < binary < ObjectId < bool < date < timestamp < regex), numbers by
    value whatever their type, NaN below every other number.  Python's own
    comparison raised on a column mixing types, and the ``(is None, value)``
    key this replaced put nulls last ascending where the Rust core puts them
    first.
    """
    if value is None:
        return (1,)
    if isinstance(value, bool):
        return (8, value)
    if isinstance(value, (int, float)):
        if value != value:  # NaN
            return (2, 0)
        return (2, 1, value)
    if isinstance(value, str):
        return (3, value)
    if isinstance(value, dict):
        return (4, tuple((k, sort_key(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return (5, tuple(sort_key(v) for v in value))
    if isinstance(value, (bytes, bytearray)):
        return (6, bytes(value))
    return _bson_sort_key(value)


def _bson_sort_key(value):
    import datetime
    import re

    from bson import Decimal128, MaxKey, MinKey, ObjectId, Regex, Timestamp
    from bson.datetime_ms import DatetimeMS

    if isinstance(value, Decimal128):
        return (2, 2, value.bid)
    if isinstance(value, ObjectId):
        return (7, value.binary)
    if isinstance(value, datetime.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        delta = value - datetime.datetime(1970, 1, 1)
        return (9, delta // datetime.timedelta(milliseconds=1))
    if isinstance(value, DatetimeMS):
        return (9, int(value))
    if isinstance(value, Timestamp):
        return (10, value.time, value.inc)
    if isinstance(value, (Regex, re.Pattern)):
        return (11, value.pattern, str(value.flags))
    if isinstance(value, MinKey):
        return (0,)
    if isinstance(value, MaxKey):
        return (13,)
    return (12,)


def group_key(value):
    """Hashable key deciding which group a value falls in.

    Mirrors the Rust core, which groups on each value's display form: numbers
    group by value (``1`` and ``1.0`` together), but ``True`` is not ``1``,
    and lists and documents group by content rather than raising.
    """
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, dict):
        return ("doc", tuple((k, group_key(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return ("list", tuple(group_key(v) for v in value))
    try:
        hash(value)
    except TypeError:
        return ("repr", repr(value))
    return value


class _GroupAll:
    """Sentinel for "every document in one group" — ``$group: {_id: null}``.

    A sentinel rather than ``None``: ``None`` is already the *not grouped*
    sentinel in the builder and on every fast path (``count()`` and the
    adapter's native/non-native split), so reusing it would make a totals
    query return every document instead of one aggregated row.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "GROUP_ALL"


GROUP_ALL = _GroupAll()


def normalize_group_spec(field, fallbacks=None):
    """Normalise a ``group()`` spec into keys, or ``GROUP_ALL``.

    Accepted shapes, mirroring ``normalize_sort_keys``:

    * ``None`` — every document in one group (lifetime totals).
    * ``"date"`` — one key.
    * ``"model_display", fallbacks=["model_name"]`` — one coalesce key: the
      value is the first field of the chain that is present and not null, the
      same rule ``sort()`` uses.
    * ``["date", "event"]`` — a compound group; rows carry each field
      separately.
    * ``[("date",), ("model_display", ["model_name"])]`` — mixed compound.

    Field names must be unique across the spec (a repeated name would
    overwrite its own row column), and a field cannot be its own fallback.
    """
    if field is None and fallbacks is None:
        return GROUP_ALL

    if fallbacks is not None:
        if not isinstance(field, str):
            raise TypeError("group fallbacks are only valid with a single field name")
        keys = ((field, _fallback_tuple(fallbacks)),)
    elif isinstance(field, str):
        keys = ((field, ()),)
    elif isinstance(field, (tuple, list)):
        if not field:
            return GROUP_ALL
        if _looks_like_one_key(field):
            keys = (_one_group_key(field),)
        else:
            keys = tuple(_one_group_key(k) for k in field)
    else:
        raise TypeError(f"invalid group spec: {field!r}")

    seen = set()
    for name, chain in keys:
        if name in chain:
            raise ValueError(f"group field {name!r} cannot fall back to itself")
        if name in seen:
            raise ValueError(f"group field {name!r} appears twice in the spec")
        seen.add(name)
    return keys


def _fallback_tuple(fallbacks):
    if isinstance(fallbacks, str):
        raise TypeError("group fallbacks must be a list of field names, not a string")
    out = tuple(fallbacks)
    for f in out:
        if not isinstance(f, str):
            raise TypeError(f"invalid group fallback: {f!r}")
    return out


def _looks_like_one_key(spec):
    """Is *spec* one ``(field, fallbacks)`` key rather than a list of keys?"""
    return (len(spec) == 1 and isinstance(spec[0], str)) or (
        len(spec) == 2
        and isinstance(spec[0], str)
        and isinstance(spec[1], (list, tuple))
    )


def _one_group_key(item):
    if isinstance(item, str):
        return (item, ())
    if isinstance(item, (tuple, list)):
        if len(item) == 1 and isinstance(item[0], str):
            return (item[0], ())
        if len(item) == 2 and isinstance(item[0], str):
            return (item[0], _fallback_tuple(item[1]))
    raise TypeError(f"invalid group key: {item!r}")


def validate_filter(filter_dict: dict) -> None:
    """Raise InvalidFilterError if *filter_dict* is structurally malformed.

    Mirrors ``validate_filter`` in core/src/query.rs so both backends reject
    the same filters with the same message.
    """
    from .errors import InvalidFilterError

    for key, value in filter_dict.items():
        if key in ("$and", "$or"):
            if not isinstance(value, (list, tuple)):
                raise InvalidFilterError(
                    f"invalid filter: '{key}' requires an array, got {value!r}"
                )
            for sub in value:
                if not isinstance(sub, dict):
                    raise InvalidFilterError(
                        f"invalid filter: '{key}' elements must be documents, got {sub!r}"
                    )
                validate_filter(sub)
        elif key == "$not":
            if not isinstance(value, dict):
                raise InvalidFilterError(
                    f"invalid filter: '$not' requires a document, got {value!r}"
                )
            validate_filter(value)
        elif key.startswith("$"):
            raise InvalidFilterError(
                f"invalid filter: unknown top-level operator '{key}'"
            )
        elif isinstance(value, dict) and any(k.startswith("$") for k in value):
            for op in value:
                if op not in _FIELD_OPERATORS:
                    raise InvalidFilterError(
                        f"invalid filter: unknown operator '{op}' on field '{key}'"
                    )


# ---------------------------------------------------------------------------
# Filter evaluation
# ---------------------------------------------------------------------------

def matches(doc: dict, filter_dict: dict) -> bool:
    """Return True if the document satisfies every condition in filter_dict."""
    for key, value in filter_dict.items():

        # --- Logical operators (top-level) ---
        if key == "$and":
            if not all(matches(doc, sub) for sub in value):
                return False
            continue
        if key == "$or":
            if not any(matches(doc, sub) for sub in value):
                return False
            continue
        if key == "$not":
            if matches(doc, value):
                return False
            continue

        # --- Field-level conditions ---
        field_value = doc.get(key)

        if isinstance(value, dict) and any(k.startswith("$") for k in value):
            # Operator expression: {"field": {"$gt": 5, ...}}
            # `present` distinguishes a missing field from an explicit None,
            # which $in/$nin need (a missing field never matches $in), as in
            # the Rust core.
            present = key in doc
            for op, op_val in value.items():

                if op == "$exists":
                    if bool(op_val) != (key in doc):
                        return False

                elif op == "$elemMatch":
                    if not isinstance(field_value, (list, tuple)):
                        return False
                    if not any(_elem_matches(elem, op_val) for elem in field_value):
                        return False

                elif op == "$all":
                    if not isinstance(op_val, (list, tuple)):
                        return False
                    if not isinstance(field_value, (list, tuple)):
                        return False
                    for q in op_val:
                        if not any(_element_matches_query(e, q) for e in field_value):
                            return False

                elif op == "$in":
                    if not in_matches(present, field_value, op_val):
                        return False

                elif op == "$nin":
                    if in_matches(present, field_value, op_val):
                        return False

                else:
                    if not apply_op(op, field_value, op_val):
                        return False
        else:
            # Implicit $eq
            if not _bare_condition_matches(field_value, value):
                return False

    return True


def _is_operator_doc(value) -> bool:
    return isinstance(value, dict) and any(k.startswith("$") for k in value)


def _bare_condition_matches(field_value, condition) -> bool:
    """MongoDB's array semantics for a bare (non-operator) condition: an
    array field matches when the array itself equals the condition, or when
    any element matches — scalar elements by equality, document elements by
    sub-filter."""
    if isinstance(field_value, (list, tuple)):
        if values_equal(field_value, condition):
            return True
        return any(_element_satisfies(e, condition) for e in field_value)
    return eq_matches(field_value, condition)


def _element_satisfies(elem, condition) -> bool:
    """Does a single array element satisfy a bare condition?"""
    if isinstance(condition, dict) and not _is_operator_doc(condition):
        if isinstance(elem, dict):
            return matches(elem, condition)
        return False
    return values_equal(elem, condition)


def _element_matches_query(elem, q) -> bool:
    """Does a single array element satisfy a `$all`/`$pull` operand?
    Operands may be scalars, sub-filter documents, or operator expressions."""
    if isinstance(q, dict) and _is_operator_doc(q):
        return _ops_match_value(elem, q)
    return _element_satisfies(elem, q)


def _ops_match_value(value, ops) -> bool:
    """Evaluate an operator document against a single value (array element).

    Mirrors the field-operator branch of matches() for one value; used for
    `$all` operands and (via the Rust core's shared grammar) `$pull`.
    """
    for op, op_val in ops.items():
        if op == "$exists":
            if bool(op_val) != (value is not None):
                return False
        elif op == "$elemMatch":
            if not isinstance(value, (list, tuple)):
                return False
            if not any(_elem_matches(e, op_val) for e in value):
                return False
        elif op == "$all":
            if not isinstance(op_val, (list, tuple)) or not isinstance(value, (list, tuple)):
                return False
            for q in op_val:
                if not any(_element_matches_query(e, q) for e in value):
                    return False
        elif op == "$in":
            if not in_matches(True, value, op_val):
                return False
        elif op == "$nin":
            if in_matches(True, value, op_val):
                return False
        else:
            if not apply_op(op, value, op_val):
                return False
    return True


def _elem_matches(elem, filter_dict: dict) -> bool:
    """Match a single array element against a filter (supports dicts and scalars)."""
    if isinstance(elem, dict):
        return matches(elem, filter_dict)
    # Scalar element: treat operator conditions as applying directly to the value
    for op, op_val in filter_dict.items():
        if op.startswith("$"):
            if not apply_op(op, elem, op_val):
                return False
        else:
            # key-based match doesn't apply to scalars
            return False
    return True


# ---------------------------------------------------------------------------
# Query builder
# ---------------------------------------------------------------------------

class Query:
    """
    Lazy query builder.  Results are not materialised until a terminal
    method (.to_list(), .first(), .count(), .to_df()) is called.
    """

    def __init__(self, collection, filter_dict: dict) -> None:
        self._collection = collection
        self._filter = filter_dict
        self._sort_keys: list = []
        self._skip_n: int = 0
        self._limit_n: int | None = None
        self._group_spec = None
        self._agg_funcs: list | None = None

    # --- Builder methods (each returns a new Query) ---

    def sort(self, field, descending: bool = False) -> "Query":
        """Sort results.

        *field* may be a field name (single key, *descending* gives the
        direction), a ``(field, descending)`` pair, a
        ``(field, descending, fallbacks)`` triple, or a list of any of
        those (most-significant key first).  A key's *fallbacks* are tried
        in order when the field is missing or null — the sort value is the
        first present, non-null field of the chain, so "order by modified,
        falling back to created" stays store-side and skip/limit remain a
        true top-N.  A chain that is entirely missing sorts as null
        (MongoDB's type rank: first ascending, last descending).
        """
        q = self._clone()
        q._sort_keys = normalize_sort_keys(field, descending)
        return q

    def skip(self, n: int) -> "Query":
        """Skip the first n results."""
        q = self._clone()
        q._skip_n = n
        return q

    def limit(self, n: int) -> "Query":
        """Return at most n results."""
        q = self._clone()
        q._limit_n = n
        return q

    def group(self, field=None, fallbacks=None) -> "Query":
        """Group results by a field, a key chain, or several keys.

        *field* may be a field name, ``None`` (one group over every matching
        document — ``$group: {_id: null}``, i.e. lifetime totals), or a list of
        field names for a compound group. A single key may carry *fallbacks*,
        tried in order when the field is missing or null — the same coalesce
        rule ``sort()`` uses::

            q.group("model_display", fallbacks=["model_name"])
            q.group(["date", "event"])
            q.group(None)                     # totals() is the same thing

        Rows carry each key's value under its own field name, never a nested
        ``_id`` document, so they sort and pivot like any other row. A key
        holding an array groups by each element (MongoDB's auto-``$unwind``);
        with several keys the elements combine as a cartesian product.
        """
        q = self._clone()
        q._group_spec = normalize_group_spec(field, fallbacks)
        return q

    def totals(self, *funcs) -> "Query":
        """Aggregate over every matching document as a single row.

        Exactly ``group(None).agg(*funcs)`` — the row carries only the
        aggregate outputs (``$group: {_id: null}``).
        """
        return self.group(None).agg(*funcs)

    def agg(self, *funcs) -> "Query":
        """Apply aggregation functions to each group."""
        q = self._clone()
        q._agg_funcs = list(funcs)
        return q
    
    def vector_search(self, field: str, query_vector, limit: int = 10) -> "VectorQuery":
        """
        Perform vector similarity search on a field.
        Returns a VectorQuery that yields (doc, score) tuples.
        """
        return VectorQuery(self._collection, field, query_vector, limit, self._filter)
    
    def text_search(self, field: str, query: str, limit: int = 10) -> "TextQuery":
        """
        Perform BM25 text search on a field.
        Returns a TextQuery that yields (doc, score) tuples.
        """
        return TextQuery(self._collection, field, query, limit, self._filter)

    def hybrid_search(
        self,
        text_field: str,
        vector_field: str,
        query_text: str,
        query_vector,
        limit: int = 10,
    ) -> "HybridQuery":
        """
        Perform hybrid search combining BM25 text search and vector
        similarity using Reciprocal Rank Fusion (RRF).

        Returns a HybridQuery that yields (doc, rrf_score) tuples.
        """
        return HybridQuery(
            self._collection,
            text_field,
            vector_field,
            query_text,
            query_vector,
            limit,
            self._filter,
        )

    def semantic(self, source_field: str, query_text: str, limit: int = 10):
        """
        Semantic search — auto-embeds *query_text* and runs a vector search.

        Only available on the Rust backend: autoembedding runs voyage-4-nano
        through the Rust core, which the pure-Python implementation has no
        counterpart for.  Raising here rather than omitting the method keeps
        the two backends' API surfaces identical and makes the reason for the
        failure obvious.
        """
        raise NotImplementedError(
            "semantic() requires the Rust backend — the pure-Python "
            "implementation cannot run embedding models. Install a native "
            "wheel (pip install moofile) or build the extension with "
            "`maturin develop --release`. Use vector_search() with a "
            "pre-computed embedding if you need to stay on pure Python."
        )

    # --- Terminal methods ---

    def to_list(self) -> list:
        """Materialise results as a list of dicts."""
        return self._execute()

    def first(self):
        """Return the first matching document, or None."""
        results = self._execute()
        return results[0] if results else None

    def count(self) -> int:
        """Return the number of matching documents."""
        # Fast path: skip execution pipeline when no transformations
        if (
            self._group_spec is None
            and not self._sort_keys
            and self._skip_n == 0
            and self._limit_n is None
        ):
            return self._collection._count_docs(self._filter)
        return len(self._execute())

    def to_df(self):
        """Return results as a pandas DataFrame (pandas must be installed)."""
        try:
            import pandas as pd
        except ImportError as exc:
            raise ImportError(
                "pandas is required for .to_df().  Install it with: pip install pandas"
            ) from exc
        return pd.DataFrame(self._execute())

    # --- Internal helpers ---

    def _clone(self) -> "Query":
        q = Query(self._collection, self._filter)
        q._sort_keys = list(self._sort_keys)
        q._skip_n = self._skip_n
        q._limit_n = self._limit_n
        q._group_spec = self._group_spec
        q._agg_funcs = self._agg_funcs
        return q

    def _execute(self) -> list:
        """Run the full query pipeline and return results."""
        # 1. Filter
        docs = self._collection._get_docs(self._filter)

        # 2. Group + aggregate
        if self._group_spec is not None:
            docs = self._apply_group_agg(docs)

        # 3. Sort — one stable pass per key, least-significant first, so
        # mixed directions and per-key fallback chains work with C-level
        # comparisons (a stability guarantee Python's sort makes).
        for field, desc, fallbacks in reversed(self._sort_keys):
            docs = sorted(
                docs,
                key=lambda d, f=field, fb=fallbacks: sort_key(_sort_value(d, f, fb)),
                reverse=desc,
            )

        # 4. Skip
        if self._skip_n:
            docs = docs[self._skip_n :]

        # 5. Limit
        if self._limit_n is not None:
            docs = docs[: self._limit_n]

        # 6. Copy out.  Done last so only the returned page is copied.
        return [copy_doc(d) for d in docs]

    def _apply_group_agg(self, docs: list) -> list:
        return apply_group_agg(docs, self._group_spec, self._agg_funcs)


def normalize_sort_keys(field, descending: bool = False) -> list:
    """Normalise a sort spec into a list of ``(field, desc, fallbacks)``.

    Accepted shapes: a field name (``"ts"``), a pair
    (``("ts", True)``), a triple with fallbacks
    (``("modified_at", True, ["updated_at", "created_at"])``), or a list of
    any of those.  Mirrors the adapter's normalisation so both backends see
    the same key list.
    """
    def one(k):
        if isinstance(k, str):
            return (k, bool(descending), [])
        if isinstance(k, (tuple, list)):
            if len(k) == 2:
                f, d = k
                return (f, bool(d), [])
            if len(k) == 3:
                f, d, fb = k
                return (f, bool(d), list(fb))
        raise TypeError(f"invalid sort key: {k!r}")

    if isinstance(field, str):
        return [one(field)]
    if isinstance(field, (tuple, list)):
        # A single (field, desc[, fallbacks]) pair, or a list of keys.
        if (
            len(field) >= 2
            and isinstance(field[0], str)
            and (len(field) == 2 or isinstance(field[1], bool))
        ):
            return [one(field)]
        return [one(k) for k in field]
    raise TypeError(f"invalid sort spec: {field!r}")


def _sort_value(doc: dict, field: str, fallbacks=None):
    """The coalesce value of one document: the first field of the chain that
    is present and not None.  ``None`` (whole chain missing) sorts as null and
    groups under ``None``, as a missing field always did.  Sort keys and group
    keys share this walk, so the two cannot disagree about which field wins."""
    for f in (field, *(fallbacks or ())):
        if f in doc and doc[f] is not None:
            return doc[f]
    return None


def _cross_product(lists: list) -> list:
    """Every combination picking one element from each list, in first-seen
    order.  A single empty input list yields nothing (the document drops out,
    as ``$unwind`` drops it); no input lists yields one empty combination —
    the constant group ``$group: {_id: null}`` produces."""
    out = [()]
    for values in lists:
        out = [prefix + (v,) for prefix in out for v in values]
    return out


def apply_group_agg(docs: list, group_spec, agg_funcs) -> list:
    """Group *docs* on *group_spec* and compute *agg_funcs* per group.

    *group_spec* is the output of :func:`normalize_group_spec`: ``GROUP_ALL``
    (one group, no key columns) or a tuple of ``(field, fallbacks)`` keys.
    Groups come out in first-seen order, each row carrying every key's value
    under its own field name.

    A key holding an array groups by each element — a deliberate deviation
    from MongoDB, where ``$group`` keys on the whole array and counting per
    element needs an ``$unwind`` stage moofile does not have — so a
    tag-frequency count is ``group("tags")`` instead of a loop over every
    whole document.  An empty array contributes no groups (as $unwind would
    drop the document); an element repeated within one document
    contributes once per occurrence, matching what a caller's own loop would
    count.  With several keys the element choices combine as a cartesian
    product, so ``group(["date", "tags"])`` yields one row per (date, tag).
    A key with fallbacks resolves the chain before unwinding, and a chain that
    is entirely missing groups under ``None``.
    """
    keys = () if group_spec is GROUP_ALL else group_spec
    groups: dict = {}
    for doc in docs:
        per_key = []
        for field, fallbacks in keys:
            value = _sort_value(doc, field, fallbacks)
            if isinstance(value, (list, tuple)):
                per_key.append(list(value))
            else:
                per_key.append([value])
        for combo in _cross_product(per_key):
            key = tuple(group_key(v) for v in combo)
            entry = groups.get(key)
            if entry is None:
                groups[key] = (combo, [doc])
            else:
                entry[1].append(doc)

    result = []
    for values, group_docs in groups.values():
        row = {}
        for (field, _), value in zip(keys, values):
            row[field] = value
        for func in agg_funcs or ():
            row[func.output_name] = func.compute(group_docs)
        result.append(row)
    return result


class VectorQuery:
    """
    Query results from vector similarity search.
    Returns (document, similarity_score) tuples.
    """
    
    def __init__(self, collection, field: str, query_vector, limit: int, pre_filter: dict):
        self._collection = collection
        self._field = field
        self._query_vector = query_vector
        self._limit = limit
        self._pre_filter = pre_filter
    
    def to_list(self) -> list:
        """Return list of (doc, score) tuples sorted by similarity descending."""
        # Apply pre-filter if any (non-empty filter dict)
        if self._pre_filter and self._pre_filter != {}:
            # Get documents that match the filter first, then score only those
            # (item #4: avoids scoring all docs then filtering)
            filtered_docs = self._collection._get_docs(self._pre_filter)
            allowed_ids = {doc["_id"] for doc in filtered_docs}
            results = self._collection._index_manager.vector_search_filtered(
                self._field, self._query_vector, self._limit, allowed_ids
            )
        else:
            results = self._collection._index_manager.vector_search(
                self._field, self._query_vector, self._limit
            )
        return [(copy_doc(doc), score) for doc, score in results]
    
    def first(self):
        """Return the best match as (doc, score) tuple or None."""
        results = self.to_list()
        return results[0] if results else None


class TextQuery:
    """
    Query results from BM25 text search.
    Returns (document, relevance_score) tuples.
    """
    
    def __init__(self, collection, field: str, query: str, limit: int, pre_filter: dict):
        self._collection = collection
        self._field = field
        self._query = query
        self._limit = limit
        self._pre_filter = pre_filter
    
    def to_list(self) -> list:
        """Return list of (doc, score) tuples sorted by relevance descending."""
        # Apply pre-filter if any (non-empty filter dict)
        if self._pre_filter and self._pre_filter != {}:
            # Get documents that match the filter first
            filtered_docs = self._collection._get_docs(self._pre_filter)
            # Get text search results
            all_results = self._collection._index_manager.text_search(
                self._field, self._query, limit=None
            )
            # Filter results to only include pre-filtered docs
            filtered_doc_ids = {doc["_id"] for doc in filtered_docs}
            results = [(doc, score) for doc, score in all_results 
                      if doc["_id"] in filtered_doc_ids]
            results = results[:self._limit]
        else:
            results = self._collection._index_manager.text_search(
                self._field, self._query, self._limit
            )
        return [(copy_doc(doc), score) for doc, score in results]
    
    def first(self):
        """Return the best match as (doc, score) tuple or None."""
        results = self.to_list()
        return results[0] if results else None


class HybridQuery:
    """
    Hybrid search results using Reciprocal Rank Fusion (RRF).

    Combines BM25 text search and vector cosine similarity by fusing
    their rank positions rather than their raw scores.  RRF is
    score-scale-agnostic — it works even though BM25 scores are
    unbounded (and can be negative) while cosine similarity is in
    [-1, 1].

    Returns (document, rrf_score) tuples sorted by fused rank descending.
    """

    #: RRF constant — the standard value from the original literature.
    #: Smaller values weight top ranks more heavily; 60 is the
    #: canonical default.
    _RRF_K = 60

    def __init__(
        self,
        collection,
        text_field: str,
        vector_field: str,
        query_text: str,
        query_vector,
        limit: int,
        pre_filter: dict,
    ):
        self._collection = collection
        self._text_field = text_field
        self._vector_field = vector_field
        self._query_text = query_text
        self._query_vector = query_vector
        self._limit = limit
        self._pre_filter = pre_filter

    def to_list(self) -> list:
        """Return list of (doc, rrf_score) tuples sorted by fused rank descending."""
        # Pull a wider candidate pool from each ranker so RRF has
        # enough overlap to fuse meaningfully.
        pool = max(self._limit * 5, 50)

        text_results = TextQuery(
            self._collection, self._text_field, self._query_text, pool, self._pre_filter
        ).to_list()
        vec_results = VectorQuery(
            self._collection, self._vector_field, self._query_vector, pool, self._pre_filter
        ).to_list()

        # RRF fusion: score(d) = Σ 1/(k + rank + 1)
        k = self._RRF_K
        scores: dict = {}
        docs: dict = {}

        for rank, (doc, _) in enumerate(text_results):
            did = doc["_id"]
            scores[did] = scores.get(did, 0.0) + 1.0 / (k + rank + 1)
            docs[did] = doc

        for rank, (doc, _) in enumerate(vec_results):
            did = doc["_id"]
            scores[did] = scores.get(did, 0.0) + 1.0 / (k + rank + 1)
            if did not in docs:
                docs[did] = doc

        ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)
        if self._limit is not None:
            ranked = ranked[: self._limit]

        return [(docs[did], score) for did, score in ranked]

    def first(self):
        """Return the top result as (doc, rrf_score) tuple or None."""
        results = self.to_list()
        return results[0] if results else None
