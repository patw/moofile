"""Tier-1 parity work (2026-12-06): array-aware filters, multi-key sort with
fallback chains, upsert, and $push/$addToSet/$pull.

Both backends must agree on every result below — the Rust core defines the
semantics (MongoDB's array rules), the pure-Python backend mirrors them.
"""

import pytest

from moofile import aggregation
from moofile.errors import DocumentNotFoundError, DuplicateKeyError, InvalidUpdateError


# ---------------------------------------------------------------------------
# Array-aware filters
# ---------------------------------------------------------------------------

@pytest.fixture
def tagged(make_collection):
    db = make_collection(indexes=["tags"])
    db.insert_many([
        {"_id": "1", "tags": ["a", "b"], "ts": 10},
        {"_id": "2", "tags": "a", "ts": 5},
        {"_id": "3", "tags": ["c"], "ts": 20},
        {"_id": "4", "tags": [], "ts": 30},
        {"_id": "5", "ts": 1},
    ])
    yield db
    db.close()


def ids_of(docs):
    return sorted(d["_id"] for d in docs)


def test_bare_eq_matches_array_elements(tagged):
    got = ids_of(tagged.find({"tags": "a"}).to_list())
    assert got == ["1", "2"]


def test_bare_eq_whole_array_still_matches(tagged):
    got = ids_of(tagged.find({"tags": ["a", "b"]}).to_list())
    assert got == ["1"]


def test_in_matches_array_elements(tagged):
    got = ids_of(tagged.find({"tags": {"$in": ["b", "c"]}}).to_list())
    assert got == ["1", "3"]


def test_nin_negates_element_matching(tagged):
    # Doc 5 lacks the field: $nin matches missing fields (a missing field
    # never matches $in), as in MongoDB.
    got = ids_of(tagged.find({"tags": {"$nin": ["a"]}}).to_list())
    assert got == ["3", "4", "5"]


def test_ne_negates_element_matching(tagged):
    got = ids_of(tagged.find({"tags": {"$ne": "a"}}).to_list())
    assert got == ["3", "4", "5"]


def test_all_requires_every_value(tagged):
    assert ids_of(tagged.find({"tags": {"$all": ["a", "b"]}}).to_list()) == ["1"]
    assert ids_of(tagged.find({"tags": {"$all": ["a", "z"]}}).to_list()) == []


def test_all_with_operator_operands(tagged):
    # $all requires an array field — doc 2's scalar tags:"a" does not match,
    # as in MongoDB.
    got = ids_of(tagged.find({"tags": {"$all": [{"$eq": "a"}, {"$ne": "z"}]}}).to_list())
    assert got == ["1"]


def test_range_matches_any_element(make_collection):
    db = make_collection()
    db.insert_many([
        {"_id": "s1", "scores": [1, 10, 20]},
        {"_id": "s2", "scores": [100]},
        {"_id": "s3", "scores": 5},
    ])
    got = ids_of(db.find({"scores": {"$gte": 10}}).to_list())
    assert got == ["s1", "s2"]
    db.close()


def test_missing_field_never_matches_in_but_matches_nin(tagged):
    assert ids_of(tagged.find({"tags": {"$in": ["a"]}}).to_list()) == ["1", "2"]
    # doc 5 lacks the field: $in excludes it, $nin includes it.
    got = ids_of(tagged.find({"tags": {"$nin": ["a"]}}).to_list())
    assert got == ["3", "4", "5"]


def test_document_elements_subfilter(make_collection):
    db = make_collection()
    db.insert({"_id": "d", "items": [
        {"sku": "x", "q": 1},
        {"sku": "y", "q": 5},
    ]})
    assert ids_of(db.find({"items": {"sku": "y"}}).to_list()) == ["d"]
    assert ids_of(db.find({"items": {"q": {"$gte": 5}}}).to_list()) == ["d"]
    assert db.find({"items": {"sku": "z"}}).to_list() == []
    db.close()


def test_array_elements_are_indexed_for_eq(make_collection):
    # The field is indexed, so this goes through the index path — element
    # entries must make it agree with the scan path.
    db = make_collection(indexes=["tags"])
    db.insert_many([
        {"_id": "1", "tags": ["a", "b"]},
        {"_id": "2", "tags": "a"},
        {"_id": "3", "tags": ["c"]},
    ])
    got = ids_of(db.find({"tags": "a"}).to_list())
    assert got == ["1", "2"]
    got = ids_of(db.find({"tags": {"$eq": "b"}}).to_list())
    assert got == ["1"]
    db.close()


def test_array_in_indexed_field_does_not_crash_insert(make_collection):
    # The pure-Python backend used to raise TypeError on insert when an
    # indexed field held a list.
    db = make_collection(indexes=["tags"])
    db.insert({"_id": "x", "tags": ["a", {"unhashable": "elem"}]})
    got = ids_of(db.find({"tags": "a"}).to_list())
    assert got == ["x"]
    db.close()


# ---------------------------------------------------------------------------
# Multi-key sort with fallback chains
# ---------------------------------------------------------------------------

@pytest.fixture
def activity(make_collection):
    db = make_collection()
    db.insert_many([
        {"_id": "a", "created": 1, "modified": 100},
        {"_id": "b", "created": 50},
        {"_id": "c", "created": 10, "modified": 100},
        {"_id": "d", "created": 200},
    ])
    yield db
    db.close()


def test_multi_key_sort_with_fallback(activity):
    got = [
        d["_id"]
        for d in activity.find()
        .sort([("modified", True, ["created"]), ("created", True)])
        .to_list()
    ]
    # d falls back to created=200 (highest); a,c resolve to modified=100
    # (tie broken by created desc: c(10) before a(1)); b to created=50.
    assert got == ["d", "c", "a", "b"]


def test_multi_key_sort_mixed_directions(make_collection):
    db = make_collection()
    db.insert_many([
        {"_id": "1", "a": 1, "b": 10},
        {"_id": "2", "a": 1, "b": 5},
        {"_id": "3", "a": 2, "b": 1},
    ])
    got = [
        d["_id"]
        for d in db.find().sort([("a", False), ("b", True)]).to_list()
    ]
    # a ascending: {1,2} before 3; within a=1, b descending: 1 before 2.
    assert got == ["1", "2", "3"]
    db.close()


def test_sort_pair_and_triple_forms(make_collection):
    db = make_collection()
    db.insert_many([{"_id": "1", "v": 2}, {"_id": "2", "v": 9}, {"_id": "3", "v": 5}])
    assert [d["_id"] for d in db.find().sort(("v", True)).to_list()] == ["2", "3", "1"]
    assert [d["_id"] for d in db.find().sort([("v", True)]).to_list()] == ["2", "3", "1"]
    db.close()


def test_sort_with_fallback_to_second_key(make_collection):
    db = make_collection()
    db.insert_many([
        {"_id": "1", "x": 5},
        {"_id": "2", "y": 50},   # x missing -> falls back to y
        {"_id": "3", "x": 50},
    ])
    got = [
        d["_id"]
        for d in db.find().sort([("x", True, ["y"])]).to_list()
    ]
    # 3 and 2 tie at 50 and keep scan order (stable sort); 1 is last.
    assert got == ["2", "3", "1"]
    db.close()


# ---------------------------------------------------------------------------
# Upsert
# ---------------------------------------------------------------------------

def test_upsert_by_id(make_collection):
    db = make_collection()
    db.update_one({"_id": "u1"}, set={"n": 1}, upsert=True)
    assert db.find_one({"_id": "u1"}) == {"_id": "u1", "n": 1}
    db.update_one({"_id": "u1"}, inc={"n": 2}, upsert=True)
    assert db.find_one({"_id": "u1"})["n"] == 3
    assert db.count() == 1
    db.close()


def test_upsert_seeds_from_filter_equality(make_collection):
    db = make_collection()
    db.update_one({"kind": "k", "status": {"$eq": "new"}}, set={"v": 2}, upsert=True)
    doc = db.find_one({"kind": "k"})
    assert doc["status"] == "new"
    assert doc["v"] == 2
    db.close()


def test_upsert_false_raises_and_writes_nothing(make_collection):
    db = make_collection()
    with pytest.raises(DocumentNotFoundError):
        db.update_one({"kind": "absent"}, set={"x": 1})
    assert db.count() == 0
    db.close()


def test_upsert_existing_id_nonmatching_filter_is_duplicate(make_collection):
    db = make_collection()
    db.insert({"_id": "x", "status": "a"})
    with pytest.raises(DuplicateKeyError):
        db.update_one({"_id": "x", "status": "b"}, set={"v": 1}, upsert=True)
    db.close()


def test_update_many_upsert_inserts_one(make_collection):
    db = make_collection()
    n = db.update_many({"kind": "k"}, set={"v": 1}, upsert=True)
    assert n == 1
    assert db.count() == 1
    db.close()


def test_upsert_in_batch(make_collection):
    db = make_collection()
    with db.batch():
        db.update_one({"_id": "b1"}, set={"v": 1}, upsert=True)
    assert db.find_one({"_id": "b1"})["v"] == 1
    db.close()


# ---------------------------------------------------------------------------
# $push / $addToSet / $pull
# ---------------------------------------------------------------------------

def test_push_add_to_set_pull(make_collection):
    db = make_collection()
    db.insert({"_id": "d", "log": ["e1"], "n": 5})
    db.update_one({"_id": "d"}, push={"log": "e2"})
    db.update_one({"_id": "d"}, add_to_set={"log": "e2"})   # no-op
    db.update_one({"_id": "d"}, add_to_set={"log": "e3"})
    db.update_one({"_id": "d"}, pull={"log": "e1"})
    assert db.find_one({"_id": "d"})["log"] == ["e2", "e3"]
    db.close()


def test_push_array_operand_appends_one_element(make_collection):
    # MongoDB $push semantics without $each: an array operand is appended
    # as a single element.
    db = make_collection()
    db.insert({"_id": "d"})
    db.update_one({"_id": "d"}, push={"log": ["e1", "e2"]})
    assert db.find_one({"_id": "d"})["log"] == [["e1", "e2"]]
    db.close()


def test_push_creates_missing_field_as_array(make_collection):
    db = make_collection()
    db.insert({"_id": "d"})
    db.update_one({"_id": "d"}, push={"fresh": 1})
    assert db.find_one({"_id": "d"})["fresh"] == [1]
    db.close()


def test_push_on_non_array_raises(make_collection):
    db = make_collection()
    db.insert({"_id": "d", "n": 5})
    with pytest.raises(InvalidUpdateError):
        db.update_one({"_id": "d"}, push={"n": 1})
    with pytest.raises(InvalidUpdateError):
        db.update_one({"_id": "d"}, pull={"n": 1})
    db.close()


def test_pull_with_condition_operand(make_collection):
    db = make_collection()
    db.insert({"_id": "d", "items": [
        {"sku": "x", "q": 1},
        {"sku": "y", "q": 5},
    ]})
    db.update_one({"_id": "d"}, pull={"items": {"q": {"$lt": 3}}})
    items = db.find_one({"_id": "d"})["items"]
    assert items == [{"sku": "y", "q": 5}]
    db.close()


def test_array_operators_in_batch(make_collection):
    db = make_collection()
    db.insert({"_id": "d", "log": []})
    with db.batch():
        db.update_one({"_id": "d"}, push={"log": "e1"})
        db.update_one({"_id": "d"}, push={"log": "e2"})
    assert db.find_one({"_id": "d"})["log"] == ["e1", "e2"]
    db.close()


# ---------------------------------------------------------------------------
# Group by array elements (deliberate deviation from $group, which keys on
# the whole array; moofile has no $unwind stage)
# ---------------------------------------------------------------------------

def test_group_by_array_elements(make_collection):
    db = make_collection()
    db.insert_many([
        {"_id": "1", "tags": ["a", "b"]},
        {"_id": "2", "tags": ["a"]},
        {"_id": "3", "tags": []},
        {"_id": "4"},
    ])
    rows = db.find().group("tags").agg(aggregation.count()).to_list()
    counts = {r["tags"]: r["count"] for r in rows}
    assert counts["a"] == 2
    assert counts["b"] == 1
    # The empty-array doc contributes nothing; the missing-field doc groups
    # under None (as before).
    assert counts.get(None) == 1
    assert len(rows) == 3
    db.close()


def test_group_by_array_with_sum(make_collection):
    db = make_collection()
    db.insert_many([
        {"_id": "1", "tags": ["a"], "v": 3},
        {"_id": "2", "tags": ["a", "b"], "v": 4},
    ])
    rows = db.find().group("tags").agg(aggregation.sum("v"), aggregation.count()).to_list()
    by_tag = {r["tags"]: r for r in rows}
    assert by_tag["a"]["sum_v"] == 7
    assert by_tag["a"]["count"] == 2
    assert by_tag["b"]["sum_v"] == 4
    db.close()