"""Tests for group/agg pipeline."""

import pytest
from moofile import Collection, count, sum, mean, min, max, collect, first, last


@pytest.fixture
def col(tmp_path):
    path = str(tmp_path / "agg.bson")
    with Collection(path) as db:
        db.insert_many([
            {"_id": "1", "city": "NYC",  "age": 30, "revenue": 100},
            {"_id": "2", "city": "NYC",  "age": 25, "revenue": 200},
            {"_id": "3", "city": "LA",   "age": 40, "revenue": 150},
            {"_id": "4", "city": "LA",   "age": 35, "revenue": 50},
            {"_id": "5", "city": "NYC",  "age": 20, "revenue": 300},
        ])
        yield db


class TestGroup:
    def test_group_count(self, col):
        result = col.find().group("city").agg(count()).to_list()
        by_city = {r["city"]: r["count"] for r in result}
        assert by_city["NYC"] == 3
        assert by_city["LA"] == 2

    def test_group_sum(self, col):
        result = col.find().group("city").agg(sum("revenue")).to_list()
        by_city = {r["city"]: r["sum_revenue"] for r in result}
        assert by_city["NYC"] == 600
        assert by_city["LA"] == 200

    def test_group_mean(self, col):
        result = col.find().group("city").agg(mean("age")).to_list()
        by_city = {r["city"]: r["mean_age"] for r in result}
        assert by_city["NYC"] == pytest.approx(25.0)
        assert by_city["LA"] == pytest.approx(37.5)

    def test_group_min(self, col):
        result = col.find().group("city").agg(min("age")).to_list()
        by_city = {r["city"]: r["min_age"] for r in result}
        assert by_city["NYC"] == 20
        assert by_city["LA"] == 35

    def test_group_max(self, col):
        result = col.find().group("city").agg(max("revenue")).to_list()
        by_city = {r["city"]: r["max_revenue"] for r in result}
        assert by_city["NYC"] == 300
        assert by_city["LA"] == 150

    def test_group_collect(self, col):
        result = col.find().group("city").agg(collect("age")).to_list()
        by_city = {r["city"]: sorted(r["collect_age"]) for r in result}
        assert by_city["NYC"] == [20, 25, 30]
        assert by_city["LA"] == [35, 40]

    def test_group_first(self, col):
        result = col.find().group("city").agg(first("age")).to_list()
        # first value encountered per group — just verify it's present
        for r in result:
            assert "first_age" in r
            assert isinstance(r["first_age"], int)

    def test_group_last(self, col):
        result = col.find().group("city").agg(last("revenue")).to_list()
        for r in result:
            assert "last_revenue" in r

    def test_multiple_agg_funcs(self, col):
        result = (
            col.find()
            .group("city")
            .agg(count(), sum("revenue"), mean("age"))
            .to_list()
        )
        for r in result:
            assert "count" in r
            assert "sum_revenue" in r
            assert "mean_age" in r

    def test_agg_with_sort(self, col):
        result = (
            col.find()
            .group("city")
            .agg(count())
            .sort("count", descending=True)
            .to_list()
        )
        counts = [r["count"] for r in result]
        assert counts == sorted(counts, reverse=True)

    def test_agg_with_limit(self, col):
        result = (
            col.find()
            .group("city")
            .agg(count())
            .sort("count", descending=True)
            .limit(1)
            .to_list()
        )
        assert len(result) == 1
        assert result[0]["city"] == "NYC"

    def test_group_with_filter(self, col):
        # Only NYC documents have age > 22
        result = (
            col.find({"age": {"$gt": 22}})
            .group("city")
            .agg(count())
            .to_list()
        )
        by_city = {r["city"]: r["count"] for r in result}
        assert by_city["NYC"] == 2   # ages 30 and 25
        assert by_city["LA"] == 2    # ages 40 and 35

    def test_group_preserves_key(self, col):
        result = col.find().group("city").agg(count()).to_list()
        for r in result:
            assert "city" in r
            assert r["city"] in ("NYC", "LA")

    def test_mean_with_missing_field(self, tmp_path):
        path = str(tmp_path / "mean_miss.bson")
        with Collection(path) as db:
            db.insert_many([
                {"_id": "x1", "grp": "a", "val": 10},
                {"_id": "x2", "grp": "a"},           # missing "val"
                {"_id": "x3", "grp": "a", "val": 20},
            ])
            result = db.find().group("grp").agg(mean("val")).first()
            # mean of [10, 20] = 15
            assert result["mean_val"] == pytest.approx(15.0)


class TestTotals:
    """Constant grouping: $group over the whole match with no group key."""

    def test_totals_is_one_row_of_aggregates(self, col):
        assert col.find().group(None).agg(count(), sum("revenue")).to_list() == [
            {"count": 5, "sum_revenue": 800}
        ]

    def test_totals_alias_matches_group_none(self, col):
        assert (
            col.find().totals(sum("revenue")).to_list()
            == col.find().group(None).agg(sum("revenue")).to_list()
        )

    def test_totals_over_empty_matches_is_no_row(self, col):
        assert col.find({"city": "NOWHERE"}).totals(count()).to_list() == []

    def test_totals_count_is_not_the_document_count(self, col):
        """Regression guard: None is also the *not grouped* sentinel, so a
        totals query must not take the ungrouped count fast path."""
        assert col.find().totals(count()).count() == 1
        assert col.find().count() == 5


class TestCoalesceAndCompoundKeys:
    def test_coalesce_key(self, tmp_path):
        path = str(tmp_path / "coal.bson")
        with Collection(path) as db:
            db.insert_many([
                {"_id": "c1", "display": "D"},
                {"_id": "c2"},
                {"_id": "c3", "display": None, "name": "N"},
            ])
            rows = db.find().group("display", fallbacks=["name"]).agg(count()).sort("display").to_list()
            assert rows == [
                {"display": None, "count": 1},
                {"display": "D", "count": 1},
                {"display": "N", "count": 1},
            ]

    def test_compound_key(self, col):
        rows = (
            col.find()
            .group(["city", "age"])
            .agg(count())
            .sort([("city", False), ("age", False)])
            .to_list()
        )
        assert rows[0] == {"city": "LA", "age": 35, "count": 1}
        assert all(set(r) == {"city", "age", "count"} for r in rows)

    def test_tuple_spec_is_one_key_not_two(self, col):
        """A (field, fallbacks) pair is one coalesce key — not a compound of
        "the field" and "the fallbacks list"."""
        rows = (
            col.find()
            .group(("city", ["absent"]))
            .agg(count())
            .sort("city")
            .to_list()
        )
        assert [(r["city"], r["count"]) for r in rows] == [("LA", 2), ("NYC", 3)]


class TestGroupSpecValidation:
    def test_none_and_empty_list_are_totals(self):
        from moofile.query import GROUP_ALL, normalize_group_spec

        assert normalize_group_spec(None) is GROUP_ALL
        assert normalize_group_spec([]) is GROUP_ALL

    def test_normalisation(self):
        from moofile.query import normalize_group_spec

        assert normalize_group_spec("a") == (("a", ()),)
        assert normalize_group_spec("a", ["b", "c"]) == (("a", ("b", "c")),)
        assert normalize_group_spec(["a", "b"]) == (("a", ()), ("b", ()))
        assert normalize_group_spec([("a",), ("b", ["c"])]) == (
            ("a", ()),
            ("b", ("c",)),
        )

    @pytest.mark.parametrize("kwargs, exc", [
        ({"field": ["a", "a"]}, ValueError),
        ({"field": "a", "fallbacks": ["a"]}, ValueError),
        ({"field": "a", "fallbacks": "b"}, TypeError),
        ({"field": 3}, TypeError),
        ({"field": [("a", "b", "c")]}, TypeError),
        ({"field": [("a", [1])]}, TypeError),
    ])
    def test_rejects_malformed_specs(self, kwargs, exc):
        from moofile.query import normalize_group_spec

        with pytest.raises(exc):
            normalize_group_spec(**kwargs)
