"""Committed tests for ElasticsearchReaderComponent.

No tests/ directory existed for this component before this retrofit, so this file
covers both the baseline single-query path (query/search_text + n_results, unchanged)
and the new offset_field incremental-read retrofit. Real dg.materialize() end to end;
only the external `elasticsearch` client is faked (see conftest.py).
"""
import dagster as dg
import pytest

from .conftest import install_fake_elasticsearch, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fake_env(monkeypatch):
    monkeypatch.setenv("ELASTICSEARCH_URL", "http://localhost:9200")


def _component(mod, **kw):
    return mod.ElasticsearchReaderComponent(asset_name="from_es", index_name="products", **kw)


def test_baseline_match_all_unchanged(mod, fake_env, monkeypatch):
    install_fake_elasticsearch(
        monkeypatch,
        hits=[
            {"_id": "1", "_source": {"title": "wireless headphones"}},
            {"_id": "2", "_source": {"title": "wired headphones"}},
        ],
    )
    source = _component(mod).build_defs(None).assets[0]
    result = dg.materialize([source])
    assert result.success
    mats = result.asset_materializations_for_node("from_es")
    assert mats[0].metadata["dagster/row_count"].value == 2
    assert "dagster_community_components/last_offset" not in mats[0].metadata


def test_baseline_search_text_unchanged(mod, fake_env, monkeypatch):
    install_fake_elasticsearch(
        monkeypatch,
        hits=[
            {"_id": "1", "_source": {"title": "wireless headphones"}},
            {"_id": "2", "_source": {"title": "wired mouse"}},
        ],
    )
    source = _component(mod, search_text="headphones", search_fields=["title"]).build_defs(None).assets[0]
    result = dg.materialize([source])
    assert result.success
    mats = result.asset_materializations_for_node("from_es")
    assert mats[0].metadata["dagster/row_count"].value == 1


def test_offset_field_paginates_and_stores_high_water_mark(mod, fake_env, monkeypatch):
    fake = install_fake_elasticsearch(
        monkeypatch,
        hits=[{"_id": str(i), "_source": {"updated_at": i}} for i in range(1, 6)],
    )
    source = _component(
        mod, offset_field="updated_at", initial_offset="0", page_size=2
    ).build_defs(None).assets[0]

    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize([source], instance=instance)
    assert result.success
    mats = result.asset_materializations_for_node("from_es")
    assert mats[0].metadata["dagster/row_count"].value == 5
    assert mats[0].metadata["dagster_community_components/last_offset"].value == "5"
    # page_size=2 over 5 docs: 2 full pages + 1 short page to detect exhaustion
    assert len(fake.instances[0].search_calls) == 3
    assert all(c["size"] == 2 for c in fake.instances[0].search_calls)


def test_offset_field_resumes_from_stored_offset_on_next_run(mod, fake_env, monkeypatch):
    fake = install_fake_elasticsearch(
        monkeypatch,
        hits=[
            {"_id": "1", "_source": {"updated_at": 1}},
            {"_id": "2", "_source": {"updated_at": 2}},
        ],
    )
    source = _component(
        mod, offset_field="updated_at", initial_offset="0", page_size=10
    ).build_defs(None).assets[0]
    instance = dg.DagsterInstance.ephemeral()

    result1 = dg.materialize([source], instance=instance)
    assert result1.success
    mats1 = result1.asset_materializations_for_node("from_es")
    assert mats1[0].metadata["dagster/row_count"].value == 2
    assert mats1[0].metadata["dagster_community_components/last_offset"].value == "2"

    # Simulate a new document having been indexed since the first run: the component
    # reconnects on every run, so update what the NEXT client will be preseeded with.
    fake.preseed = [
        {"_id": "1", "_source": {"updated_at": 1}},
        {"_id": "2", "_source": {"updated_at": 2}},
        {"_id": "3", "_source": {"updated_at": 3}},
    ]

    result2 = dg.materialize([source], instance=instance)
    assert result2.success
    mats2 = result2.asset_materializations_for_node("from_es")
    assert mats2[0].metadata["dagster/row_count"].value == 1
    assert mats2[0].metadata["dagster_community_components/last_offset"].value == "3"


def test_offset_field_with_no_new_rows_reemits_same_offset(mod, fake_env, monkeypatch):
    install_fake_elasticsearch(monkeypatch, hits=[{"_id": "1", "_source": {"updated_at": 1}}])
    source = _component(
        mod, offset_field="updated_at", initial_offset="0", page_size=10
    ).build_defs(None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result1 = dg.materialize([source], instance=instance)
    assert result1.success

    result2 = dg.materialize([source], instance=instance)
    assert result2.success
    mats2 = result2.asset_materializations_for_node("from_es")
    assert mats2[0].metadata["dagster/row_count"].value == 0
    assert mats2[0].metadata["dagster_community_components/last_offset"].value == "1"


def test_offset_field_and_partition_type_mutually_exclusive(mod, fake_env, monkeypatch):
    install_fake_elasticsearch(monkeypatch, hits=[])
    comp = _component(
        mod,
        offset_field="updated_at",
        partition_type="daily",
        partition_start="2024-01-01",
    )
    with pytest.raises(ValueError, match="mutually exclusive"):
        comp.build_defs(None)


def test_numeric_initial_offset_from_yaml_is_accepted(mod):
    """YAML reads `initial_offset: 0` as a number; it is stored as the field's text instead of failing."""
    c = _component(mod, offset_field="seq", initial_offset=0)
    assert c.initial_offset == "0"
    assert _component(mod, offset_field="seq", initial_offset=1.5).initial_offset == "1.5"


DOCS = [{"_id": str(i), "_source": {"ts": f"2026-01-0{i}", "n": i}} for i in range(1, 5)]


def test_basic_auth_env_vars(mod, fake_env, monkeypatch):
    fake = install_fake_elasticsearch(monkeypatch, hits=DOCS)
    monkeypatch.setenv("ES_USER", "elastic")
    monkeypatch.setenv("ES_PW", "s3cret")
    src = _component(mod, username_env_var="ES_USER", password_env_var="ES_PW").build_defs(None).assets[0]
    assert dg.materialize([src]).success
    assert fake.instances[0].kwargs["basic_auth"] == ("elastic", "s3cret")
    with pytest.raises(ValueError, match="together"):
        _component(mod, username_env_var="ES_USER").build_defs(None)


def test_query_mode_substitute_replaces_offset_and_adds_no_filter(mod, fake_env, monkeypatch):
    fake = install_fake_elasticsearch(monkeypatch, hits=DOCS)
    q = {"query": {"range": {"n": {"gt": "${OFFSET}"}}}}
    src = _component(mod, offset_field="n", query=q, query_mode="substitute", initial_offset="2").build_defs(None).assets[0]
    m = dg.materialize([src]).asset_materializations_for_node("from_es")[0].metadata
    assert m["dagster/row_count"].value == 2
    assert m["dagster_community_components/last_offset"].value == "4"
    body = fake.instances[0].search_calls[0]["body"]
    assert body["query"] == {"range": {"n": {"gt": 2}}}  # typed number, no bool wrapper
    assert mod._substitute_offset({"q": "since ${OFFSET}!"}, "2026-01-01") == {"q": "since 2026-01-01!"}
    with pytest.raises(ValueError, match="substitute"):
        _component(mod, offset_field="n", query_mode="substitute", query=q).build_defs(None)


def test_offset_type_date_keeps_text_and_passes_format(mod, fake_env, monkeypatch):
    fake = install_fake_elasticsearch(monkeypatch, hits=DOCS)
    src = _component(mod, offset_field="ts", offset_type="date", offset_date_format="strict_date",
                     initial_offset="2026-01-02").build_defs(None).assets[0]
    m = dg.materialize([src]).asset_materializations_for_node("from_es")[0].metadata
    assert m["dagster/row_count"].value == 2
    rng = fake.instances[0].search_calls[0]["body"]["query"]["bool"]["filter"][0]["range"]["ts"]
    assert rng == {"gt": "2026-01-02", "format": "strict_date"}
    assert mod._es_typed_offset("20260102", "date") == "20260102"  # not coerced to a number
    assert mod._es_typed_offset("20260102", "auto") == 20260102


@pytest.mark.parametrize("raw,want", [
    ("0", "0"),
    ('"5e0123450000000000000000"', "5e0123450000000000000000"),
    ('"0012"', "0012"),
])
def test_initial_offset_loads_from_yaml_as_written(mod, raw, want):
    c = mod.ElasticsearchReaderComponent.resolve_from_yaml(
        f"asset_name: a\nindex_name: i\noffset_field: f\ninitial_offset: {raw}\n")
    assert c.initial_offset == want


def test_auto_offset_keeps_float_overflow_text(mod):
    assert mod._es_typed_offset("5e0123450000000000000000", "auto") == "5e0123450000000000000000"
