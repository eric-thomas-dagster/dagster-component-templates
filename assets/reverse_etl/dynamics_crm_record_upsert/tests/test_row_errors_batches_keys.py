"""fail_on_row_error, page_batches, composite / looked-up alternate keys, identity mapping,
send_nulls, dry_run and Azure storage options for a csv source. Fake resource (no Dataverse)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import FakeDynamicsCrmResource, load_component_module, make_upstream_asset


@pytest.fixture()
def mod():
    return load_component_module()


class LookupFakeResource(FakeDynamicsCrmResource):
    def get_entity_set_name(self, logical_name):
        self.calls.append({"lookup": "entity_set", "logical_name": logical_name})
        return {"account": "accounts"}[logical_name]

    def get_alternate_key_attributes(self, logical_name, key_name):
        self.calls.append({"lookup": "key", "logical_name": logical_name, "key_name": key_name})
        return ["a", "b"]


def _run(component, df, resource, raise_on_error=True):
    defs = component.build_defs(context=None)
    return dg.materialize(
        [list(defs.assets)[0], make_upstream_asset("up", df)],
        resources={"dynamics_crm": resource}, raise_on_error=raise_on_error,
    )


def _md(result, name="out"):
    raw = result.asset_materializations_for_node(name)[0].metadata
    return {k: (v.value if hasattr(v, "value") else v) for k, v in raw.items()}


def _comp(mod, **kw):
    args = dict(asset_name="out", upstream_asset_key="up", entity_set_name="accounts",
                alternate_key_field="k", fields_map={"id": "k", "name": "name"})
    args.update(kw)
    return mod.DynamicsCrmRecordUpsertComponent(**args)


def test_row_error_fails_run_when_fail_on_row_error(mod):
    df = pd.DataFrame({"id": ["1", "2", "3"], "name": ["a", "b", "c"]})
    resource = FakeDynamicsCrmResource(raise_on={"2"})
    result = _run(_comp(mod, fail_on_row_error=True), df, resource, raise_on_error=False)
    assert not result.success
    assert [c["key_value"] for c in resource.calls] == ["1", "2"]  # row 3 never sent


def test_row_error_skipped_by_default(mod):
    df = pd.DataFrame({"id": ["1", "2", "3"], "name": ["a", "b", "c"]})
    result = _run(_comp(mod), df, FakeDynamicsCrmResource(raise_on={"2"}))
    assert result.success
    assert _md(result)["rows_errored"] == 1


def test_page_batches_sends_every_row_in_pages(mod):
    n = 12_000
    df = pd.DataFrame({"id": [str(i) for i in range(n)], "name": ["x"] * n})
    resource = FakeDynamicsCrmResource()
    result = _run(_comp(mod, batch_size=5000, page_batches=True), df, resource)
    md = _md(result)
    assert md["batches"] == 3
    assert md["rows_upserted"] == n
    assert len(resource.calls) == n


def test_composite_alternate_key_fields(mod):
    df = pd.DataFrame({"a": ["1"], "b": ["2"], "name": ["Acme"]})
    resource = FakeDynamicsCrmResource()
    _run(_comp(mod, alternate_key_field=None, alternate_key_fields=["a", "b"],
               fields_map={"a": "a", "b": "b", "name": "name"}), df, resource)
    call = resource.calls[0]
    assert call["key_name"] == ["a", "b"] and call["key_value"] == ["1", "2"]
    assert call["body"] == {"name": "Acme"}


def test_identity_mapping_and_metadata_lookups(mod):
    df = pd.DataFrame({"a": [1], "b": [2], "name": ["Acme"]})
    resource = LookupFakeResource()
    result = _run(mod.DynamicsCrmRecordUpsertComponent(
        asset_name="out", upstream_asset_key="up", entity_logical_name="account",
        alternate_key_name="cr_ExtKey",
    ), df, resource)
    upserts = [c for c in resource.calls if "lookup" not in c]
    assert upserts[0]["entity_set"] == "accounts"
    assert upserts[0]["key_name"] == ["a", "b"]
    assert upserts[0]["key_value"] == [1, 2] and type(upserts[0]["key_value"][0]) is int  # numpy -> int
    assert upserts[0]["body"] == {"name": "Acme"}
    assert _md(result)["alternate_key_field"] == "a,b"


def test_send_nulls(mod):
    df = pd.DataFrame({"id": ["1"], "name": [None]})
    r1 = FakeDynamicsCrmResource()
    _run(_comp(mod), df, r1)
    assert r1.calls[0]["body"] == {}
    r2 = FakeDynamicsCrmResource()
    _run(_comp(mod, send_nulls=True), df, r2)
    assert r2.calls[0]["body"] == {"name": None}


def test_dry_run_sends_nothing(mod):
    df = pd.DataFrame({"id": ["1", "2"], "name": ["a", "b"]})
    resource = FakeDynamicsCrmResource()
    result = _run(_comp(mod, dry_run=True), df, resource)
    assert resource.calls == []
    md = _md(result)
    assert md["dry_run"] is True and md["rows_would_upsert"] == 2
    assert md["sample_requests"][0] == {"key": {"k": "1"}, "body": {"name": "a"}}


def test_key_spec_validation(mod):
    with pytest.raises(ValueError, match="exactly one of alternate_key_field"):
        _comp(mod, alternate_key_fields=["k"]).build_defs(None)
    with pytest.raises(ValueError, match="requires entity_logical_name"):
        _comp(mod, alternate_key_field=None, alternate_key_name="x").build_defs(None)
    with pytest.raises(ValueError, match="entity_set_name or entity_logical_name"):
        _comp(mod, entity_set_name=None).build_defs(None)
    with pytest.raises(ValueError, match="not in fields_map values"):
        _comp(mod, alternate_key_field=None, alternate_key_fields=["k", "zz"]).build_defs(None)


def test_source_azure_storage_options(mod, monkeypatch):
    monkeypatch.setenv("DYN_SAS", "?sv=1&sig=2")
    monkeypatch.setenv("DYN_ACCT", "acct")
    src = {"kind": "csv", "path": "abfss://c@acct.dfs.core.windows.net/x.csv",
           "azure_account_name_env_var": "DYN_ACCT", "azure_sas_token_env_var": "DYN_SAS"}
    assert mod._source_azure_storage_options(src["path"], src) == {"account_name": "acct", "sas_token": "sv=1&sig=2"}
    assert mod._source_azure_storage_options("/local/x.csv", src) is None


def test_csv_source_passes_storage_options(mod, monkeypatch, tmp_path):
    seen = {}
    real_read_csv = pd.read_csv

    def fake_read_csv(path, **kwargs):
        seen.update(kwargs)
        return real_read_csv(tmp_path / "x.csv")

    (tmp_path / "x.csv").write_text("id,name\n1,a\n", encoding="utf-8")
    monkeypatch.setattr(pd, "read_csv", fake_read_csv)
    monkeypatch.setenv("DYN_KEY", "k")
    comp = mod.DynamicsCrmRecordUpsertComponent(
        asset_name="out", source={"kind": "csv", "path": "abfss://c@a.dfs.core.windows.net/x.csv",
                                  "azure_account_key_env_var": "DYN_KEY"},
        entity_set_name="accounts", alternate_key_field="k", fields_map={"id": "k", "name": "name"},
    )
    resource = FakeDynamicsCrmResource()
    result = dg.materialize(list(comp.build_defs(None).assets), resources={"dynamics_crm": resource})
    assert result.success
    assert seen["storage_options"] == {"account_key": "k"}
    assert resource.calls[0]["key_value"] == 1


def test_dry_run_is_offline_with_lookups_and_no_resource(mod):
    """dry_run never touches Dataverse: no resource bound, no entity-set / alternate-key lookup."""
    df = pd.DataFrame({"a": [1], "b": [2], "name": ["Acme"]})
    comp = mod.DynamicsCrmRecordUpsertComponent(
        asset_name="out", upstream_asset_key="up", entity_logical_name="account",
        alternate_key_name="cr_ExtKey", fields_map={"a": "a", "b": "b", "name": "name"}, dry_run=True,
    )
    defs = comp.build_defs(context=None)
    result = dg.materialize([list(defs.assets)[0], make_upstream_asset("up", df)])  # no dynamics_crm resource
    assert result.success
    md = _md(result)
    assert md["rows_would_upsert"] == 1
    assert md["dry_run_unresolved"] == {"entity_set": "account", "alternate_key_name": "cr_ExtKey"}
    assert "unresolved" in md["dynamics_entity_set"] and "cr_ExtKey" in md["alternate_key_field"]
    assert md["sample_requests"][0]["key"] == {"alternate_key_name": "cr_ExtKey", "resolved": False}


def test_dry_run_resource_never_called(mod):
    df = pd.DataFrame({"a": [1], "b": [2], "name": ["Acme"]})
    resource = LookupFakeResource()
    _run(mod.DynamicsCrmRecordUpsertComponent(
        asset_name="out", upstream_asset_key="up", entity_logical_name="account",
        alternate_key_name="cr_ExtKey", dry_run=True,
    ), df, resource)
    assert resource.calls == []
