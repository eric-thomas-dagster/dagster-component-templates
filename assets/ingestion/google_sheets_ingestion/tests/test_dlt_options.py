"""pool / write_disposition / exclude_columns / hash_columns / max_rows_per_resource /
on_schema_change for GoogleSheetsIngestionComponent, on both paths: the in-memory
DataFrame path (no `destination`) and the dlt path (`destination` set; one dlt
resource per sheet). The dlt path uses real `dlt.resource` objects and swaps only
`dlt.pipeline` for a recorder that drains each resource, so add_map / add_limit /
apply_hints are exercised for real.
"""
import hashlib

import dagster as dg
import pytest

from .conftest import install_fake_google_sheets, load_component_module

SHEETS = {
    "Sheet1": [
        ["id", "email", "ssn"],
        ["1", "a@x.com", "111"],
        ["2", "b@x.com", "222"],
        ["3", "c@x.com", "333"],
    ],
    "Other Tab": [
        ["id", "email"],
        ["9", "z@x.com"],
    ],
}


def _sha(value, salt):
    return hashlib.sha256((value + salt).encode()).hexdigest()


@pytest.fixture()
def mod():
    return load_component_module()


def _make(mod, **overrides):
    kwargs = dict(
        asset_name="test_asset",
        spreadsheet_id="sheet123",
        sheet_names=["Sheet1", "Other Tab"],
        credentials={"type": "service_account", "client_email": "sa@example.com"},
    )
    kwargs.update(overrides)
    return mod.GoogleSheetsIngestionComponent(**kwargs)


def _materialize(component, raise_on_error=True):
    defs = component.build_defs(context=None)
    return dg.materialize(
        list(defs.assets),
        resources={"io_manager": dg.InMemoryIOManager()},
        raise_on_error=raise_on_error,
    )


class _RecordingPipeline:
    def __init__(self, calls):
        self.calls = calls

    def run(self, resources, **kwargs):
        rows = {r.name: list(r) for r in resources}
        contracts = {r.name: r.schema_contract for r in resources}
        self.calls.append({"kwargs": kwargs, "rows": rows, "contracts": contracts})
        return "load-info"


@pytest.fixture()
def dlt_calls(mod, monkeypatch):
    calls = []
    monkeypatch.setattr(mod.dlt, "pipeline", lambda **kw: _RecordingPipeline(calls))
    return calls


# --- pool --------------------------------------------------------------------


def test_pool_reaches_the_single_asset(mod):
    asset_def = _make(mod, pool="sheets_pool").build_defs(context=None).assets[0]
    assert asset_def.op.pool == "sheets_pool"


def test_pool_reaches_the_multi_asset(mod):
    asset_def = _make(mod, pool="sheets_pool", asset_shape="multi_asset").build_defs(context=None).assets[0]
    assert asset_def.op.pool == "sheets_pool"


def test_pool_unset_by_default(mod):
    assert _make(mod).build_defs(context=None).assets[0].op.pool is None


# --- write_disposition ---------------------------------------------------------


@pytest.mark.parametrize("shape", ["single", "multi_asset"])
def test_write_disposition_reaches_pipeline_run(mod, monkeypatch, dlt_calls, shape):
    install_fake_google_sheets(monkeypatch, SHEETS)
    comp = _make(mod, destination="duckdb", persist_only=True, write_disposition="append", asset_shape=shape)
    assert _materialize(comp).success
    assert [c["kwargs"] for c in dlt_calls] == [{"write_disposition": "append"}]


@pytest.mark.parametrize("shape", ["single", "multi_asset"])
def test_write_disposition_unset_passes_nothing(mod, monkeypatch, dlt_calls, shape):
    install_fake_google_sheets(monkeypatch, SHEETS)
    comp = _make(mod, destination="duckdb", persist_only=True, asset_shape=shape)
    assert _materialize(comp).success
    assert [c["kwargs"] for c in dlt_calls] == [{}]


# --- DataFrame path (no destination) ---------------------------------------------


def test_default_dataframe_is_unchanged(mod, monkeypatch):
    install_fake_google_sheets(monkeypatch, SHEETS)
    df = _materialize(_make(mod)).output_for_node("test_asset")
    assert len(df) == 4
    assert set(df.columns) == {"id", "email", "ssn", "_resource_type"}
    assert "a@x.com" in df["email"].tolist()


def test_dataframe_path_exclude_hash_and_row_cap(mod, monkeypatch):
    install_fake_google_sheets(monkeypatch, SHEETS)
    comp = _make(mod, exclude_columns=["ssn"], hash_columns=["email"], hash_salt="pepper", max_rows_per_resource=2)
    df = _materialize(comp).output_for_node("test_asset")
    assert "ssn" not in df.columns
    assert df["_resource_type"].tolist() == ["sheet1", "sheet1", "other_tab"]
    assert df["id"].tolist() == ["1", "2", "9"]
    assert df["email"].tolist() == [_sha("a@x.com", "pepper"), _sha("b@x.com", "pepper"), _sha("z@x.com", "pepper")]


def test_dataframe_path_multi_asset(mod, monkeypatch):
    install_fake_google_sheets(monkeypatch, SHEETS)
    comp = _make(mod, asset_shape="multi_asset", exclude_columns=["ssn"], hash_columns=["email"], hash_salt="s", max_rows_per_resource=1)
    result = _materialize(comp)
    df = result.output_for_node("test_asset", "test_asset_sheet1")
    assert list(df.columns) == ["id", "email", "_resource_type"]
    assert df["email"].tolist() == [_sha("a@x.com", "s")]


def test_hash_salt_env_var_is_used(mod, monkeypatch):
    install_fake_google_sheets(monkeypatch, SHEETS)
    monkeypatch.setenv("GS_TEST_SALT", "envsalt")
    comp = _make(mod, hash_columns=["email"], hash_salt_env_var="GS_TEST_SALT")
    df = _materialize(comp).output_for_node("test_asset")
    assert df["email"].iloc[0] == _sha("a@x.com", "envsalt")


def test_hash_salt_env_var_missing_fails_clearly(mod, monkeypatch):
    install_fake_google_sheets(monkeypatch, SHEETS)
    monkeypatch.delenv("GS_TEST_SALT_MISSING", raising=False)
    comp = _make(mod, hash_columns=["email"], hash_salt_env_var="GS_TEST_SALT_MISSING")
    with pytest.raises(ValueError, match="GS_TEST_SALT_MISSING"):
        _materialize(comp)


def test_hash_columns_without_any_salt_fails(mod, monkeypatch):
    install_fake_google_sheets(monkeypatch, SHEETS)
    with pytest.raises(ValueError, match="salt is required"):
        _materialize(_make(mod, hash_columns=["email"]))


def test_on_schema_change_without_destination_only_warns(mod, monkeypatch):
    install_fake_google_sheets(monkeypatch, SHEETS)
    result = _materialize(_make(mod, on_schema_change="block_all"))
    assert result.success
    assert len(result.output_for_node("test_asset")) == 4


# --- dlt path (destination set) -----------------------------------------------------


def test_dlt_path_default_lands_raw_rows_without_contract(mod, monkeypatch, dlt_calls):
    install_fake_google_sheets(monkeypatch, SHEETS)
    assert _materialize(_make(mod, destination="duckdb", persist_only=True)).success
    (call,) = dlt_calls
    assert call["rows"]["sheet1"][0] == {"id": "1", "email": "a@x.com", "ssn": "111"}
    assert len(call["rows"]["sheet1"]) == 3
    assert not call["contracts"]["sheet1"]


@pytest.mark.parametrize("shape", ["single", "multi_asset"])
def test_dlt_path_exclude_hash_row_cap_and_contract(mod, monkeypatch, dlt_calls, shape):
    install_fake_google_sheets(monkeypatch, SHEETS)
    comp = _make(
        mod, destination="duckdb", persist_only=True, asset_shape=shape,
        exclude_columns=["ssn"], hash_columns=["email"], hash_salt="pepper",
        max_rows_per_resource=2, on_schema_change="block_all",
    )
    assert _materialize(comp).success
    (call,) = dlt_calls
    assert call["rows"]["sheet1"] == [
        {"id": "1", "email": _sha("a@x.com", "pepper")},
        {"id": "2", "email": _sha("b@x.com", "pepper")},
    ]
    assert call["rows"]["other_tab"] == [{"id": "9", "email": _sha("z@x.com", "pepper")}]
    assert call["contracts"]["sheet1"] == {"tables": "evolve", "columns": "freeze", "data_type": "freeze"}


def test_dlt_path_returned_dataframe_matches_landed_rows(mod, monkeypatch, dlt_calls):
    install_fake_google_sheets(monkeypatch, SHEETS)
    comp = _make(mod, destination="duckdb", exclude_columns=["ssn"], hash_columns=["email"], hash_salt="p", max_rows_per_resource=1)
    df = _materialize(comp).output_for_node("test_asset")
    (call,) = dlt_calls
    landed = call["rows"]["sheet1"] + call["rows"]["other_tab"]
    assert df.drop(columns=["_resource_type"]).to_dict(orient="records") == landed
