"""Tier-1 parity work (2026-12-06): upsert, $push/$addToSet/$pull,
multi-key sort with fallback chains, and MongoDB array filter semantics.

Runs against the active backend; tests-cross/test_tier1_parity.py verifies
the same semantics on BOTH backends.
"""

import pytest

from moofile import Collection, aggregation
from moofile.errors import DocumentNotFoundError, DuplicateKeyError, InvalidUpdateError


@pytest.fixture
def col(tmp_path):
    with Collection(str(tmp_path / "t.bson"), indexes=["tags"]) as db:
        yield db


class TestUpsert:
    def test_inserts_when_no_match(self, col):
        col.update_one({"_id": "u1"}, set={"n": 1}, upsert=True)
        assert col.find_one({"_id": "u1"}) == {"_id": "u1", "n": 1}

    def test_updates_when_match_exists(self, col):
        col.insert({"_id": "u1", "n": 1})
        col.update_one({"_id": "u1"}, inc={"n": 2}, upsert=True)
        assert col.find_one({"_id": "u1"})["n"] == 3
        assert col.count() == 1

    def test_seeds_from_filter_equality(self, col):
        col.update_one({"kind": "k", "status": {"$eq": "new"}}, set={"v": 2}, upsert=True)
        doc = col.find_one({"kind": "k"})
        assert doc["status"] == "new" and doc["v"] == 2

    def test_without_upsert_raises(self, col):
        with pytest.raises(DocumentNotFoundError):
            col.update_one({"kind": "absent"}, set={"x": 1})
        assert col.count() == 0

    def test_existing_id_nonmatching_filter_is_duplicate(self, col):
        col.insert({"_id": "x", "status": "a"})
        with pytest.raises(DuplicateKeyError):
            col.update_one({"_id": "x", "status": "b"}, set={"v": 1}, upsert=True)

    def test_update_many_upsert_inserts_one(self, col):
        assert col.update_many({"kind": "k"}, set={"v": 1}, upsert=True) == 1
        assert col.count() == 1


class TestArrayUpdateOps:
    def test_push_add_to_set_pull(self, col):
        col.insert({"_id": "d", "log": ["e1"]})
        col.update_one({"_id": "d"}, push={"log": "e2"})
        col.update_one({"_id": "d"}, add_to_set={"log": "e2"})  # no-op
        col.update_one({"_id": "d"}, add_to_set={"log": "e3"})
        col.update_one({"_id": "d"}, pull={"log": "e1"})
        assert col.find_one({"_id": "d"})["log"] == ["e2", "e3"]

    def test_push_array_operand_is_one_element(self, col):
        col.insert({"_id": "d"})
        col.update_one({"_id": "d"}, push={"log": ["e1", "e2"]})
        assert col.find_one({"_id": "d"})["log"] == [["e1", "e2"]]

    def test_push_creates_missing_field(self, col):
        col.insert({"_id": "d"})
        col.update_one({"_id": "d"}, push={"fresh": 1})
        assert col.find_one({"_id": "d"})["fresh"] == [1]

    def test_non_array_field_raises(self, col):
        col.insert({"_id": "d", "n": 5})
        with pytest.raises(InvalidUpdateError):
            col.update_one({"_id": "d"}, push={"n": 1})
        with pytest.raises(InvalidUpdateError):
            col.update_one({"_id": "d"}, pull={"n": 1})

    def test_pull_with_condition(self, col):
        col.insert({"_id": "d", "items": [{"q": 1}, {"q": 5}]})
        col.update_one({"_id": "d"}, pull={"items": {"q": {"$lt": 3}}})
        assert col.find_one({"_id": "d"})["items"] == [{"q": 5}]


class TestMultiKeySort:
    def test_fallback_chain_and_tiebreak(self, col):
        col.insert_many([
            {"_id": "a", "created": 1, "modified": 100},
            {"_id": "b", "created": 50},
            {"_id": "c", "created": 10, "modified": 100},
            {"_id": "d", "created": 200},
        ])
        got = [
            d["_id"]
            for d in col.find()
            .sort([("modified", True, ["created"]), ("created", True)])
            .to_list()
        ]
        assert got == ["d", "c", "a", "b"]

    def test_mixed_directions(self, col):
        col.insert_many([
            {"_id": "1", "a": 1, "b": 10},
            {"_id": "2", "a": 1, "b": 5},
            {"_id": "3", "a": 2, "b": 1},
        ])
        got = [d["_id"] for d in col.find().sort([("a", False), ("b", True)]).to_list()]
        assert got == ["1", "2", "3"]

    def test_single_field_form_unchanged(self, col):
        col.insert_many([{"_id": "1", "v": 2}, {"_id": "2", "v": 9}])
        assert [d["_id"] for d in col.find().sort("v", descending=True).to_list()] == ["2", "1"]


class TestArrayFilters:
    def test_bare_eq_matches_elements(self, col):
        col.insert_many([
            {"_id": "1", "tags": ["a", "b"]},
            {"_id": "2", "tags": "a"},
        ])
        assert sorted(d["_id"] for d in col.find({"tags": "a"}).to_list()) == ["1", "2"]

    def test_in_all_nin(self, col):
        col.insert_many([
            {"_id": "1", "tags": ["a", "b"]},
            {"_id": "2", "tags": ["c"]},
        ])
        assert [d["_id"] for d in col.find({"tags": {"$in": ["b", "c"]}}).to_list()] == ["1", "2"]
        assert [d["_id"] for d in col.find({"tags": {"$all": ["a", "b"]}}).to_list()] == ["1"]
        assert [d["_id"] for d in col.find({"tags": {"$nin": ["a"]}}).to_list()] == ["2"]

    def test_range_matches_any_element(self, col):
        col.insert_many([
            {"_id": "s1", "scores": [1, 10, 20]},
            {"_id": "s2", "scores": 5},
        ])
        assert [d["_id"] for d in col.find({"scores": {"$gte": 10}}).to_list()] == ["s1"]

    def test_indexed_eq_finds_array_elements(self, col):
        col.insert_many([
            {"_id": "1", "tags": ["a", "b"]},
            {"_id": "2", "tags": "a"},
        ])
        assert sorted(d["_id"] for d in col.find({"tags": "a"}).to_list()) == ["1", "2"]


class TestGroupByArrayElements:
    def test_tag_frequency(self, col):
        col.insert_many([
            {"_id": "1", "tags": ["a", "b"]},
            {"_id": "2", "tags": ["a"]},
        ])
        rows = col.find().group("tags").agg(aggregation.count()).to_list()
        counts = {r["tags"]: r["count"] for r in rows}
        assert counts == {"a": 2, "b": 1}