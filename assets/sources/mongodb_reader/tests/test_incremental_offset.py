"""Committed tests for MongodbReaderComponent's offset_field incremental-read retrofit.

Real dg.materialize() end to end (same convention as test_resource_key.py); only the
external pymongo client is faked. The persisted-high-water-mark behavior is exercised by
reusing one DagsterInstance.ephemeral() across two consecutive materialize() calls, so the
second call's context.instance.get_latest_materialization_event() genuinely sees the first
call's stored metadata -- not a re-implementation of that lookup.
"""
import dagster as dg
import pytest

from .conftest import install_fake_pymongo, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fake(monkeypatch):
    monkeypatch.setenv("MONGODB_URI", "mongodb://inline.example:27017")
    return install_fake_pymongo(monkeypatch)


def _component(mod, **kw):
    return mod.MongodbReaderComponent(
        asset_name="from_mongo", database="shop", collection="orders", **kw
    )


def test_offset_field_unset_keeps_original_behavior_unchanged(mod, fake):
    """No offset_field: single query, no instance lookup, no new_offset metadata key."""
    fake.preseed = {("shop", "orders"): [{"id": 1, "updated_at": 5}, {"id": 2, "updated_at": 10}]}
    source = _component(mod).build_defs(None).assets[0]
    result = dg.materialize([source])
    assert result.success
    mats = result.asset_materializations_for_node("from_mongo")
    assert mats[0].metadata["dagster/row_count"].value == 2
    assert "dagster_community_components/last_offset" not in mats[0].metadata


def test_offset_field_paginates_and_stores_high_water_mark(mod, fake):
    """page_size=2 over 5 docs: multiple pages in one run, final offset = max seen."""
    docs = [{"id": i, "updated_at": i} for i in range(1, 6)]  # updated_at 1..5
    fake.preseed = {("shop", "orders"): docs}
    source = _component(
        mod, offset_field="updated_at", initial_offset="0", page_size=2
    ).build_defs(None).assets[0]

    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize([source], instance=instance)
    assert result.success
    mats = result.asset_materializations_for_node("from_mongo")
    assert mats[0].metadata["dagster/row_count"].value == 5
    assert mats[0].metadata["dagster_community_components/last_offset"].value == "5"


def test_offset_field_resumes_from_stored_offset_on_next_run(mod, fake):
    """Second materialize() against the same instance only picks up rows newer than
    what the first run already stored as the high-water-mark."""
    source = _component(
        mod, offset_field="updated_at", initial_offset="0", page_size=10
    ).build_defs(None).assets[0]
    instance = dg.DagsterInstance.ephemeral()

    fake.preseed = {("shop", "orders"): [{"id": 1, "updated_at": 1}, {"id": 2, "updated_at": 2}]}
    result1 = dg.materialize([source], instance=instance)
    assert result1.success
    mats1 = result1.asset_materializations_for_node("from_mongo")
    assert mats1[0].metadata["dagster/row_count"].value == 2
    assert mats1[0].metadata["dagster_community_components/last_offset"].value == "2"

    # Simulate new rows having arrived in the real collection since the first run: the
    # component reconnects (constructs a fresh MongoClient) on every run just like a
    # real app would, so update the preseed the NEXT client will read from rather than
    # mutating the first client's now-discarded in-memory copy.
    fake.preseed = {
        ("shop", "orders"): [
            {"id": 1, "updated_at": 1},
            {"id": 2, "updated_at": 2},
            {"id": 3, "updated_at": 3},
        ]
    }

    result2 = dg.materialize([source], instance=instance)
    assert result2.success
    mats2 = result2.asset_materializations_for_node("from_mongo")
    assert mats2[0].metadata["dagster/row_count"].value == 1  # only the new row
    assert mats2[0].metadata["dagster_community_components/last_offset"].value == "3"


def test_offset_field_with_no_new_rows_reemits_same_offset(mod, fake):
    fake.preseed = {("shop", "orders"): [{"id": 1, "updated_at": 1}]}
    source = _component(
        mod, offset_field="updated_at", initial_offset="0", page_size=10
    ).build_defs(None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result1 = dg.materialize([source], instance=instance)
    assert result1.success

    result2 = dg.materialize([source], instance=instance)
    assert result2.success
    mats2 = result2.asset_materializations_for_node("from_mongo")
    assert mats2[0].metadata["dagster/row_count"].value == 0
    assert mats2[0].metadata["dagster_community_components/last_offset"].value == "1"


def test_offset_field_and_partition_type_mutually_exclusive(mod, fake):
    comp = _component(
        mod,
        offset_field="updated_at",
        partition_type="daily",
        partition_start="2024-01-01",
    )
    with pytest.raises(ValueError, match="mutually exclusive"):
        comp.build_defs(None)


def test_numeric_initial_offset_from_yaml_is_accepted(mod, fake):
    """YAML reads `initial_offset: 0` as an int; it used to fail validation."""
    docs = [{"id": i, "updated_at": i} for i in range(1, 4)]
    fake.preseed = {("shop", "orders"): docs}
    c = _component(mod, offset_field="updated_at", initial_offset=1)
    assert c.initial_offset == "1"
    result = dg.materialize([c.build_defs(None).assets[0]])
    assert result.asset_materializations_for_node("from_mongo")[0].metadata["dagster/row_count"].value == 2


def test_offset_type_date_compares_bson_dates_and_resumes(mod, fake):
    import datetime as dt
    d = lambda day: dt.datetime(2026, 1, day, tzinfo=dt.timezone.utc)
    fake.preseed = {("shop", "orders"): [{"id": i, "ts": d(i)} for i in range(1, 6)]}
    src = _component(mod, offset_field="ts", offset_type="date", initial_offset="2026-01-02T00:00:00Z", page_size=2).build_defs(None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    m = dg.materialize([src], instance=instance).asset_materializations_for_node("from_mongo")[0].metadata
    assert m["dagster/row_count"].value == 3  # days 3, 4, 5
    assert m["dagster_community_components/last_offset"].value == "2026-01-05T00:00:00+00:00"
    fake.preseed[("shop", "orders")].append({"id": 6, "ts": d(6)})
    m2 = dg.materialize([src], instance=instance).asset_materializations_for_node("from_mongo")[0].metadata
    assert m2["dagster/row_count"].value == 1


def test_offset_type_objectid(mod, fake):
    bson = pytest.importorskip("bson")
    ids = [bson.ObjectId("65a00000000000000000000%d" % i) for i in range(1, 5)]
    fake.preseed = {("shop", "orders"): [{"_id": oid, "n": i} for i, oid in enumerate(ids)]}
    src = _component(mod, offset_field="_id", offset_type="objectid", initial_offset=str(ids[1])).build_defs(None).assets[0]
    m = dg.materialize([src]).asset_materializations_for_node("from_mongo")[0].metadata
    assert m["dagster/row_count"].value == 2
    assert m["dagster_community_components/last_offset"].value == str(ids[3])


def test_offset_type_number_rejects_text(mod):
    with pytest.raises(ValueError, match="not a number"):
        mod._typed_offset("abc", "number")
    assert mod._typed_offset(" 7", "number") == 7 and mod._typed_offset("7", "string") == "7"


def test_offset_type_objectid_from_iso_date(mod, fake):
    bson = pytest.importorskip("bson")
    import datetime as dt
    t = lambda d: dt.datetime(2026, 1, d, tzinfo=dt.timezone.utc)  # noqa: E731
    ids = [bson.ObjectId.from_datetime(t(d)) for d in (1, 2, 3, 4)]
    assert mod._typed_offset("2026-01-03T00:00:00Z", "objectid") == bson.ObjectId.from_datetime(t(3))
    assert mod._typed_offset("2026-01-03", "objectid") == bson.ObjectId.from_datetime(t(3))  # naive = UTC
    with pytest.raises(ValueError, match="ISO date"):
        mod._typed_offset("nope", "objectid")
    # from_datetime gives zero counter bytes; real ids made later that day sort after it.
    later = [bson.ObjectId(str(i)[:8] + "0000000000000001") for i in ids]
    fake.preseed = {("shop", "orders"): [{"_id": oid, "n": i} for i, oid in enumerate(later)]}
    src = _component(mod, offset_field="_id", offset_type="objectid",
                     initial_offset="2026-01-03T00:00:00Z").build_defs(None).assets[0]
    m = dg.materialize([src]).asset_materializations_for_node("from_mongo")[0].metadata
    assert m["dagster/row_count"].value == 2  # the docs of Jan 3 and Jan 4


@pytest.mark.parametrize("raw,want", [
    ("0", "0"),                                                  # unquoted YAML number
    ("1.5", "1.5"),
    ('"5e0123450000000000000000"', "5e0123450000000000000000"),  # ObjectId hex: a float literal to Jinja
    ('"0012"', "0012"),
    ("'2026-01-01T00:00:00Z'", "2026-01-01T00:00:00Z"),
])
def test_initial_offset_loads_from_yaml_as_written(mod, raw, want):
    c = mod.MongodbReaderComponent.resolve_from_yaml(
        f"asset_name: a\ndatabase: d\ncollection: c\noffset_field: f\ninitial_offset: {raw}\n")
    assert c.initial_offset == want


def test_initial_offset_template_still_renders(mod, monkeypatch):
    monkeypatch.setenv("START_AT", "42")
    c = mod.MongodbReaderComponent.resolve_from_yaml(
        "asset_name: a\ndatabase: d\ncollection: c\noffset_field: f\ninitial_offset: \"{{ env.START_AT }}\"\n")
    assert c.initial_offset == "42"


def test_auto_offset_keeps_an_objectid_hex_as_text(mod):
    assert mod._typed_offset("5e0123450000000000000000", "auto") == "5e0123450000000000000000"
    assert mod._typed_offset("7", "auto") == 7
