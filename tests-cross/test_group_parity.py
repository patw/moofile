"""Tier-2 grouping parity: constant, coalesce, and compound group keys.

The Rust core defines these semantics; the Python mirror must agree exactly.
Documents are inserted in `_id` order so first-seen group order is the same
under the Python backend's insertion order and the Rust backend's `_id` order.

Shapes under test (see `GroupSpec` in core/src/query.rs):

* ``group(None)`` / ``group([])`` / ``totals()`` — one group over everything
  (``$group: {_id: null}``); the row carries only aggregate outputs.
* ``group("display", fallbacks=["name"])`` — a coalesce key: first present,
  non-null field of the chain.
* ``group(["date", "event"])`` — a compound key: rows carry each field
  separately (never a nested ``_id`` document).
* a key holding an array unwinds per element, and several keys combine as a
  cartesian product.

Also covered here: post-group sort must apply *every* sort key with its
fallback chain.  The native backend used to apply only the first key and no
fallbacks, which ordered tied group rows differently from the Python backend.
"""

import pytest

from moofile import count, sum


@pytest.fixture
def usage(make_collection):
    """One row per (day, model) — the openai-proxy shape, plus fallbacks."""
    db = make_collection()
    db.insert_many([
        {"_id": "u0", "date": "2026-12-01", "event": "search", "v": 1, "model_display": "D1"},
        {"_id": "u1", "date": "2026-12-01", "event": "search", "v": 2},
        {"_id": "u2", "date": "2026-12-01", "event": "access", "v": 3,
         "model_display": None, "model_name": "N3"},
        {"_id": "u3", "date": "2026-12-02", "event": "access", "v": 4, "model_name": "N4"},
        {"_id": "u4", "date": "2026-12-02", "event": "search", "v": 5, "model_display": "D1"},
    ])
    yield db
    db.close()


# ---------------------------------------------------------------------------
# Constant grouping (lifetime totals)
# ---------------------------------------------------------------------------

def test_totals_is_one_row_with_no_key_column(usage):
    rows = usage.find({}).group(None).agg(sum("v"), count()).to_list()
    assert rows == [{"sum_v": 15, "count": 5}]


def test_totals_spellings_agree_and_stay_ints(usage):
    a = usage.find({}).group(None).agg(sum("v")).to_list()
    b = usage.find({}).totals(sum("v")).to_list()
    c = usage.find({}).group([]).agg(sum("v")).to_list()
    assert a == b == c == [{"sum_v": 15}]
    assert isinstance(a[0]["sum_v"], int)


def test_totals_respects_the_filter(usage):
    rows = usage.find({"date": "2026-12-01"}).totals(sum("v"), count()).to_list()
    assert rows == [{"sum_v": 6, "count": 3}]


def test_totals_over_no_matches_is_no_row(usage):
    """`$group` over an empty stream produces nothing, not a zero row."""
    assert usage.find({"date": "1999-01-01"}).totals(sum("v")).to_list() == []


def test_totals_count_is_one_not_the_document_count(usage):
    assert usage.find({}).totals(count()).count() == 1


def test_totals_after_sort_skip_limit(usage):
    """Grouping is a stage: totals then limit(1) still yields the one row."""
    assert usage.find({}).totals(sum("v")).limit(1).to_list() == [{"sum_v": 15}]


# ---------------------------------------------------------------------------
# Coalesce keys
# ---------------------------------------------------------------------------

def test_coalesce_group_falls_back_to_the_secondary_field(usage):
    rows = (
        usage.find()
        .group("model_display", fallbacks=["model_name"])
        .agg(count())
        .sort("model_display")
        .to_list()
    )
    # u0/u4 -> D1, u1 -> neither field -> None, u2 -> display null so N3,
    # u3 -> N4.  The row is keyed under the *primary* field name.
    assert rows == [
        {"model_display": None, "count": 1},
        {"model_display": "D1", "count": 2},
        {"model_display": "N3", "count": 1},
        {"model_display": "N4", "count": 1},
    ]


def test_coalesce_chain_of_three(make_collection):
    db = make_collection()
    db.insert_many([
        {"_id": "c0", "a": "A"},
        {"_id": "c1", "b": "B"},
        {"_id": "c2", "c": "C"},
        {"_id": "c3", "a": None, "b": "B"},
        {"_id": "c4"},
    ])
    try:
        rows = (
            db.find({}).group("a", fallbacks=["b", "c"]).agg(count()).sort("a").to_list()
        )
        assert rows == [
            {"a": None, "count": 1},
            {"a": "A", "count": 1},
            {"a": "B", "count": 2},
            {"a": "C", "count": 1},
        ]
    finally:
        db.close()


def test_coalesce_key_with_array_value_unwinds_the_resolved_array(make_collection):
    """The chain resolves first, then the chosen value unwinds if it is an array."""
    db = make_collection()
    db.insert_many([
        {"_id": "t0", "label": "L", "tags": ["ignored"]},
        {"_id": "t1", "tags": ["a", "b"]},
        {"_id": "t2", "tags": []},
    ])
    try:
        rows = db.find({}).group("label", fallbacks=["tags"]).agg(count()).sort("label").to_list()
        # t2 resolves to [] and contributes no group, as $unwind drops it.
        assert rows == [
            {"label": "L", "count": 1},
            {"label": "a", "count": 1},
            {"label": "b", "count": 1},
        ]
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Compound keys
# ---------------------------------------------------------------------------

def test_compound_group_carries_each_field_separately(usage):
    rows = (
        usage.find()
        .group(["date", "event"])
        .agg(count(), sum("v"))
        .sort([("date", False), ("event", False)])
        .to_list()
    )
    assert rows == [
        {"date": "2026-12-01", "event": "access", "count": 1, "sum_v": 3},
        {"date": "2026-12-01", "event": "search", "count": 2, "sum_v": 3},
        {"date": "2026-12-02", "event": "access", "count": 1, "sum_v": 4},
        {"date": "2026-12-02", "event": "search", "count": 1, "sum_v": 5},
    ]
    # No nested `_id` document — a compound row is an ordinary flat row.
    assert all("_id" not in r for r in rows)


def test_compound_key_may_mix_plain_and_coalescing_keys(usage):
    rows = (
        usage.find({"date": "2026-12-01"})
        .group([("date",), ("model_display", ["model_name"])])
        .agg(count())
        .sort([("date", False), ("model_display", False)])
        .to_list()
    )
    assert rows == [
        {"date": "2026-12-01", "model_display": None, "count": 1},
        {"date": "2026-12-01", "model_display": "D1", "count": 1},
        {"date": "2026-12-01", "model_display": "N3", "count": 1},
    ]


def test_compound_group_preserves_first_seen_order(usage):
    rows = usage.find({}).group(["event", "date"]).agg(count()).to_list()
    assert [(r["event"], r["date"]) for r in rows] == [
        ("search", "2026-12-01"),
        ("access", "2026-12-01"),
        ("access", "2026-12-02"),
        ("search", "2026-12-02"),
    ]


def test_compound_with_an_array_key_is_a_cartesian_product(make_collection):
    db = make_collection()
    db.insert_many([
        {"_id": "p0", "day": "d1", "tags": ["a", "b"]},
        {"_id": "p1", "day": "d1", "tags": ["a"]},
        {"_id": "p2", "day": "d2", "tags": ["b", "c"]},
        {"_id": "p3", "day": "d3", "tags": []},
    ])
    try:
        rows = db.find({}).group(["day", "tags"]).agg(count()).to_list()
        assert [(r["day"], r["tags"]) for r in rows] == [
            ("d1", "a"), ("d1", "b"), ("d2", "b"), ("d2", "c"),
        ]
        counts = {(r["day"], r["tags"]): r["count"] for r in rows}
        assert counts[("d1", "a")] == 2
    finally:
        db.close()


def test_two_array_keys_multiply(make_collection):
    db = make_collection()
    db.insert_many([{"_id": "m0", "a": [1, 2], "b": ["x", "y"]}])
    try:
        rows = db.find({}).group(["a", "b"]).agg(count()).to_list()
        assert [(r["a"], r["b"]) for r in rows] == [
            (1, "x"), (1, "y"), (2, "x"), (2, "y"),
        ]
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Ordering after grouping
# ---------------------------------------------------------------------------

def test_post_group_sort_applies_every_key(make_collection):
    """Regression: the native backend applied only the first sort key, so ties
    fell back to scan order instead of the caller's tie-break."""
    db = make_collection()
    db.insert_many([
        {"_id": "g0", "g": "b", "v": 1},
        {"_id": "g1", "g": "a", "v": 1},
        {"_id": "g2", "g": "c", "v": 1},
        {"_id": "g3", "g": "a", "v": 5},
        {"_id": "g4", "g": "b", "v": 5},
        {"_id": "g5", "g": "c", "v": 5},
    ])
    try:
        rows = (
            db.find({})
            .group("g")
            .agg(sum("v"))
            .sort([("sum_v", True), ("g", False)])
            .to_list()
        )
        # All sums tie at 6, so the tie-break decides: a, b, c.
        assert [r["g"] for r in rows] == ["a", "b", "c"]
        desc_tie = (
            db.find({}).group("g").agg(sum("v")).sort([("sum_v", True), ("g", True)]).to_list()
        )
        assert [r["g"] for r in desc_tie] == ["c", "b", "a"]
    finally:
        db.close()


def test_post_group_sort_fallback_chain_uses_row_fields(make_collection):
    """A post-group sort can coalesce across fields the grouped row carries."""
    db = make_collection()
    db.insert_many([
        {"_id": "f0", "event": "search", "day": "d1"},
        {"_id": "f1", "event": "access", "day": "d1"},
        {"_id": "f2", "event": "access", "day": "d2"},
    ])
    try:
        rows = (
            db.find({})
            .group(["day", "event"])
            .agg(count())
            .sort([("absent", False, ["event"])])
            .to_list()
        )
        # absent is not a row field, so the chain resolves to event.
        assert [(r["day"], r["event"]) for r in rows] == [
            ("d1", "access"), ("d2", "access"), ("d1", "search"),
        ]
    finally:
        db.close()


def test_post_group_sort_on_a_dropped_field_is_stable(make_collection):
    """Grouping drops non-key fields (as group-by does), so sorting on one of
    them resolves to null for every row and keeps first-seen order."""
    db = make_collection()
    db.insert_many([
        {"_id": "f0", "g": "x", "stamp": "2026-12-02"},
        {"_id": "f1", "g": "y", "stamp": "2026-12-01"},
    ])
    try:
        rows = db.find({}).group("g").agg(count()).sort([("stamp", False, ["updated"])]).to_list()
        assert [r["g"] for r in rows] == ["x", "y"]
    finally:
        db.close()


def test_group_then_skip_limit_keeps_first_seen_order(usage):
    rows = usage.find({}).group("event").agg(sum("v")).sort([("sum_v", True)]).limit(1).to_list()
    # search = 1+2+5 = 8, access = 3+4 = 7.
    assert rows == [{"event": "search", "sum_v": 8}]


# ---------------------------------------------------------------------------
# Rejected specs
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("kwargs, exc", [
    ({"field": ["a", "a"]}, ValueError),
    ({"field": "a", "fallbacks": ["a"]}, ValueError),
    ({"field": "a", "fallbacks": "b"}, TypeError),
    ({"field": 3}, TypeError),
    ({"field": [("a", "b", "c")]}, TypeError),
])
def test_invalid_group_specs_are_rejected(usage, kwargs, exc):
    with pytest.raises(exc):
        usage.find({}).group(**kwargs)
