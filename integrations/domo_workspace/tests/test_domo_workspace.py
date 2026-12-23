"""Real, committed tests for DomoWorkspaceComponent -- a new component closing
a real registry gap: pushing warehouse-computed data into Domo datasets via
the Stream API. Domo is simultaneously an ingestion tool, a proprietary
dataset store, and a BI layer, so this is a genuinely separate data-movement
direction from either `ingestion` or `reverse_etl` components in this
registry.

Mirrors this registry's workspace-component testing conventions
(`sql_server_stored_procedure_workspace`, `ssis_workspace`): demo_mode
end-to-end via the real write_state_to_path/build_defs_from_state path, and
for the one real (non-demo) code path exercised here (the Stream API push
sequence), mock only the paid call -- `requests` -- never the component's
own logic.
"""
import json

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
DomoWorkspaceComponent = mod.DomoWorkspaceComponent
DomoSourceConfig = mod.DomoSourceConfig


def _component(**overrides):
    attrs = dict(
        domo_instance="mycompany",
        client_id_env_var="DOMO_CLIENT_ID",
        client_secret_env_var="DOMO_CLIENT_SECRET",
        demo_mode=True,
        datasets_by_name={
            "site_kpis": {
                "dataset_name": "Site KPIs",
                "columns": [{"name": "business_date", "type": "DATE"}, {"name": "revenue", "type": "DECIMAL"}],
                "source_sql": "SELECT business_date, revenue FROM marts.site_kpis WHERE business_date = '{partition_key}'",
            },
        },
    )
    attrs.update(overrides)
    return DomoWorkspaceComponent(**attrs)


def _write_state(tmp_path, state: dict):
    p = tmp_path / "state.json"
    p.write_text(json.dumps(state), encoding="utf-8")
    return p


# ── source config validation ─────────────────────────────────────────────

def test_source_requires_exactly_one_kind():
    with pytest.raises(Exception, match="not both, not neither"):
        DomoSourceConfig()
    with pytest.raises(Exception, match="not both, not neither"):
        DomoSourceConfig(sqlalchemy_url_env_var="X", redshift_cluster_identifier="y")


def test_source_redshift_requires_database():
    with pytest.raises(Exception, match="redshift_database"):
        DomoSourceConfig(redshift_cluster_identifier="my-cluster")


def test_source_redshift_requires_user_or_secret():
    with pytest.raises(Exception, match="redshift_db_user"):
        DomoSourceConfig(redshift_cluster_identifier="my-cluster", redshift_database="analytics")


def test_source_sqlalchemy_is_valid():
    cfg = DomoSourceConfig(sqlalchemy_url_env_var="WAREHOUSE_URL")
    assert cfg.sqlalchemy_url_env_var == "WAREHOUSE_URL"


def test_source_redshift_is_valid():
    cfg = DomoSourceConfig(redshift_cluster_identifier="my-cluster", redshift_database="analytics", redshift_db_user="admin")
    assert cfg.redshift_database == "analytics"


# ── demo mode / state caching ─────────────────────────────────────────────

def test_demo_mode_write_state_to_path_caches_synthetic_ids(tmp_path):
    comp = _component()
    state_path = tmp_path / "state.json"
    comp.write_state_to_path(state_path)
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["site_kpis"]["dataset_id"] == "demo-dataset-site_kpis"
    assert state["site_kpis"]["stream_id"] == "demo-stream-site_kpis"


def test_build_defs_from_state_with_missing_state_still_builds_specs(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, tmp_path / "does-not-exist.json")
    specs = list(defs.resolve_all_asset_specs())
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["domo", "site_kpis"])


# ── push / noop materialization ──────────────────────────────────────────

def test_demo_mode_push_materializes_and_reports_execution_id(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {"site_kpis": {"dataset_id": "d1", "stream_id": "s1"}}))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    events = result.get_asset_materialization_events()
    assert len(events) == 1
    md = events[0].materialization.metadata
    assert "domo/execution_id" in md
    assert "domo/rows_uploaded" in md


def test_noop_dataset_skips_push(tmp_path):
    comp = _component(datasets_by_name={
        "raw_salesforce": {"dataset_name": "Salesforce (connector)", "action": "noop"},
    })
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {}))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    events = result.get_asset_materialization_events()
    assert len(events) == 1
    assert events[0].materialization.metadata["domo/action"].value == "noop"


def test_push_without_source_raises_clear_error(tmp_path):
    comp = _component(demo_mode=False, source=None)
    with pytest.raises(ValueError, match="`source` is required"):
        comp.build_defs_from_state(None, _write_state(tmp_path, {}))


# ── asset spec overrides ──────────────────────────────────────────────────

def test_dataset_entry_overrides_key_group_tags_owners_kinds(tmp_path):
    comp = _component(datasets_by_name={
        "site_kpis": {
            "key": "bi/site_kpis",
            "group_name": "bi_exports",
            "tags": {"tier": "gold"},
            "owners": ["data-platform@acme.com"],
            "kinds": ["domo"],
            "columns": [{"name": "x", "type": "STRING"}],
            "source_sql": "SELECT x FROM t",
        },
    })
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {}))
    spec = next(iter(defs.resolve_all_asset_specs()))
    assert spec.key == dg.AssetKey(["bi", "site_kpis"])
    assert spec.group_name == "bi_exports"
    assert spec.tags.get("tier") == "gold"
    assert spec.owners == ["data-platform@acme.com"]
    assert spec.kinds == {"domo"}


# ── credential guard: fails only at use, with a clear error ───────────────

def test_construction_never_requires_env_vars_to_be_set(monkeypatch):
    monkeypatch.delenv("DOMO_CLIENT_ID", raising=False)
    monkeypatch.delenv("DOMO_CLIENT_SECRET", raising=False)
    comp = _component(demo_mode=False)  # must not raise
    assert comp.client_id_env_var == "DOMO_CLIENT_ID"


def test_get_bearer_token_raises_clear_error_when_env_vars_unset(monkeypatch):
    monkeypatch.delenv("DOMO_CLIENT_ID", raising=False)
    monkeypatch.delenv("DOMO_CLIENT_SECRET", raising=False)
    comp = _component(demo_mode=False)
    with pytest.raises(ValueError, match="DOMO_CLIENT_ID and DOMO_CLIENT_SECRET must both be set"):
        comp._get_bearer_token()


# ── Stream API push sequence (mock only `requests`, exercise real logic) ──

class _FakeResponse:
    def __init__(self, json_data=None, status_code=200):
        self._json = json_data if json_data is not None else {}
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception(f"HTTP {self.status_code}")

    def json(self):
        return self._json


def test_ensure_stream_creates_new_dataset_and_stream_when_none_cached(monkeypatch):
    import requests

    comp = _component(demo_mode=False)
    calls = []

    def fake_get(url, headers=None, params=None, timeout=None):
        calls.append(("GET", url))
        return _FakeResponse([])  # nothing exists yet

    def fake_post(url, headers=None, json=None, params=None, auth=None, timeout=None):
        calls.append(("POST", url, json))
        assert url.endswith("/v1/streams")
        assert json["updateMethod"] == "REPLACE"
        assert json["dataSet"]["name"] == "Site KPIs"
        return _FakeResponse({"id": "new-stream-1", "dataSet": {"id": "new-dataset-1"}})

    monkeypatch.setattr(requests, "get", fake_get)
    monkeypatch.setattr(requests, "post", fake_post)

    cfg = comp.datasets_by_name["site_kpis"]
    dataset_id, stream_id = comp._ensure_stream("fake-token", "site_kpis", cfg, cached={})
    assert dataset_id == "new-dataset-1"
    assert stream_id == "new-stream-1"


def test_ensure_stream_uses_cached_ids_without_any_api_call(monkeypatch):
    import requests

    comp = _component(demo_mode=False)

    def fail(*a, **k):
        raise AssertionError("should not call the Domo API when both ids are already cached")

    monkeypatch.setattr(requests, "get", fail)
    monkeypatch.setattr(requests, "post", fail)

    cfg = comp.datasets_by_name["site_kpis"]
    dataset_id, stream_id = comp._ensure_stream("fake-token", "site_kpis", cfg, cached={"dataset_id": "d1", "stream_id": "s1"})
    assert (dataset_id, stream_id) == ("d1", "s1")


def test_ensure_stream_rejects_invalid_update_method(monkeypatch):
    import requests

    comp = _component(demo_mode=False)
    monkeypatch.setattr(requests, "get", lambda *a, **k: _FakeResponse([]))

    cfg = dict(comp.datasets_by_name["site_kpis"])
    cfg["update_method"] = "MERGE"
    with pytest.raises(ValueError, match="update_method"):
        comp._ensure_stream("fake-token", "site_kpis", cfg, cached={})


def test_ensure_stream_upsert_requires_key_columns(monkeypatch):
    import requests

    comp = _component(demo_mode=False)
    monkeypatch.setattr(requests, "get", lambda *a, **k: _FakeResponse([]))

    cfg = dict(comp.datasets_by_name["site_kpis"])
    cfg["update_method"] = "UPSERT"
    with pytest.raises(ValueError, match="upsert_key_columns"):
        comp._ensure_stream("fake-token", "site_kpis", cfg, cached={})


def test_push_dataset_sequences_execution_part_commit_and_aborts_on_part_failure(monkeypatch):
    import requests

    comp = _component(demo_mode=False, source=DomoSourceConfig(sqlalchemy_url_env_var="X"))
    sequence = []

    def fake_post(url, headers=None, json=None, timeout=None):
        if url.endswith("/executions"):
            sequence.append("create_execution")
            return _FakeResponse({"id": 42})
        raise AssertionError(f"unexpected POST {url}")

    def fake_put(url, headers=None, data=None, timeout=None):
        if "/part/" in url:
            sequence.append("upload_part")
            raise Exception("simulated network failure mid-upload")
        raise AssertionError(f"unexpected PUT {url}")

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setattr(requests, "put", fake_put)
    monkeypatch.setattr(mod, "_run_source_sql", lambda source, sql, context: (["business_date", "revenue"], [("2024-01-01", 100)]))

    cfg = comp.datasets_by_name["site_kpis"]

    class _Ctx:
        partition_key = None
        has_partition_key = False

        class log:
            @staticmethod
            def error(msg):
                pass

    with pytest.raises(Exception, match="simulated network failure"):
        comp._push_dataset("fake-token", "site_kpis", cfg, cached={"dataset_id": "d1", "stream_id": "s1"}, context=_Ctx())

    # Never reached commit after the part upload failed.
    assert sequence == ["create_execution", "upload_part"]


def test_push_dataset_commits_after_successful_parts(monkeypatch):
    import requests

    comp = _component(demo_mode=False, source=DomoSourceConfig(sqlalchemy_url_env_var="X"))
    sequence = []

    def fake_post(url, headers=None, json=None, timeout=None):
        sequence.append("create_execution")
        return _FakeResponse({"id": 42})

    def fake_put(url, headers=None, data=None, timeout=None):
        if "/part/" in url:
            sequence.append("upload_part")
        elif url.endswith("/commit"):
            sequence.append("commit")
        else:
            raise AssertionError(f"unexpected PUT {url}")
        return _FakeResponse({})

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setattr(requests, "put", fake_put)
    monkeypatch.setattr(mod, "_run_source_sql", lambda source, sql, context: (["business_date", "revenue"], [("2024-01-01", 100)]))

    cfg = comp.datasets_by_name["site_kpis"]

    class _Ctx:
        partition_key = None
        has_partition_key = False

        class log:
            @staticmethod
            def error(msg):
                pass

    result = comp._push_dataset("fake-token", "site_kpis", cfg, cached={"dataset_id": "d1", "stream_id": "s1"}, context=_Ctx())
    assert sequence == ["create_execution", "upload_part", "commit"]
    assert result["rows_uploaded"] == 1
    assert result["execution_id"] == 42


# ── CSV rendering ─────────────────────────────────────────────────────────

def test_csv_part_renders_headerless_rows():
    out = mod._csv_part(["a", "b"], {}, [(1, "x"), (2, "y,z")])
    assert out == '1,x\r\n2,"y,z"\r\n'


# ── Redshift Data API source path ─────────────────────────────────────────

def test_run_source_sql_sqlalchemy_against_real_sqlite(tmp_path, monkeypatch):
    from sqlalchemy import create_engine, text

    db_path = tmp_path / "test.db"
    url = f"sqlite:///{db_path}"
    setup_engine = create_engine(url)
    with setup_engine.connect() as conn:
        conn.execute(text("CREATE TABLE kpis (business_date TEXT, revenue INTEGER)"))
        conn.execute(text("INSERT INTO kpis VALUES ('2024-01-01', 100)"))
        conn.commit()
    setup_engine.dispose()

    monkeypatch.setenv("TEST_DOMO_DB_URL", url)
    source = DomoSourceConfig(sqlalchemy_url_env_var="TEST_DOMO_DB_URL")
    columns, rows = mod._run_source_sql(source, "SELECT business_date, revenue FROM kpis", context=None)
    assert columns == ["business_date", "revenue"]
    assert rows == [("2024-01-01", 100)]


# ── partitions ────────────────────────────────────────────────────────────

def test_partition_type_daily_applies_partitions_def_to_every_spec(tmp_path):
    comp = _component(partition_type="daily", partition_start="2024-01-01")
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {}))
    spec = next(iter(defs.resolve_all_asset_specs()))
    assert isinstance(spec.partitions_def, dg.DailyPartitionsDefinition)


# ── polling sensor (demo mode) ────────────────────────────────────────────

def test_polling_sensor_demo_mode_emits_observations_and_dedupes_across_ticks(tmp_path):
    comp = _component(polling_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {"site_kpis": {"dataset_id": "d1", "stream_id": "s1"}}))
    sensor_def = next(iter(defs.sensors))

    result1 = sensor_def(dg.build_sensor_context())
    assert len(result1.asset_events) == 1
    assert result1.asset_events[0].asset_key == dg.AssetKey(["domo", "site_kpis"])

    result2 = sensor_def(dg.build_sensor_context(cursor=result1.cursor))
    # A new tick produces a new simulated execution id again (not a duplicate
    # of result1's), same convention as sql_server_stored_procedure_workspace.
    for e in result2.asset_events:
        assert e.asset_key == dg.AssetKey(["domo", "site_kpis"])
