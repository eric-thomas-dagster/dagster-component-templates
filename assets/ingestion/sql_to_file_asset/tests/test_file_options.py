"""CSV/JSON writer options, query_params, column_mapping and Azure SAS/service-principal storage
options for SqlToFileAssetComponent. Real temp-file SQLite source, real local-file sink."""
import json
import sqlite3

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


@pytest.fixture
def db_url(tmp_path, monkeypatch):
    db_path = tmp_path / "src.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE t (id INTEGER, name TEXT, created TEXT)")
    conn.execute(
        "INSERT INTO t VALUES (1, 'a', '2025-12-31'), (2, NULL, '2026-01-01'), (3, 'c', '2026-02-01')"
    )
    conn.commit()
    conn.close()
    monkeypatch.setenv("S2F_OPTS_DB_URL", f"sqlite:///{db_path}")
    return "S2F_OPTS_DB_URL"


def _run(comp):
    result = dg.materialize(comp.build_defs(context=None).assets)
    assert result.success
    return result


def test_csv_delimiter_no_header_null_value_exact_bytes(mod, tmp_path, db_url):
    out = tmp_path / "out.csv"
    comp = mod.SqlToFileAssetComponent(
        asset_key="e", database_url_env_var=db_url, query="SELECT id, name FROM t ORDER BY id",
        sink_path=str(out), sink_format="csv",
        csv_delimiter="|", csv_header=False, csv_null_value="\\N", csv_line_terminator="\n",
    )
    _run(comp)
    assert out.read_bytes() == b"1|a\n2|\\N\n3|c\n"


def test_csv_defaults_unchanged(mod, tmp_path, db_url):
    import pandas as pd
    out = tmp_path / "out.csv"
    comp = mod.SqlToFileAssetComponent(
        asset_key="e", database_url_env_var=db_url, query="SELECT id, name FROM t ORDER BY id",
        sink_path=str(out), sink_format="csv",
    )
    assert comp._csv_options() == {}
    _run(comp)
    expected = tmp_path / "expected.csv"
    pd.DataFrame({"id": [1, 2, 3], "name": ["a", None, "c"]}).to_csv(expected, index=False)
    assert out.read_bytes() == expected.read_bytes()


def test_csv_quotechar_and_encoding(mod, tmp_path, db_url):
    out = tmp_path / "out.csv"
    comp = mod.SqlToFileAssetComponent(
        asset_key="e", database_url_env_var=db_url, query="SELECT 'x,y' AS v",
        sink_path=str(out), sink_format="csv", csv_quotechar="'", csv_encoding="utf-8-sig",
        csv_line_terminator="\n",
    )
    _run(comp)
    assert out.read_bytes() == b"\xef\xbb\xbfv\n'x,y'\n"


def test_query_params_filter_rows(mod, tmp_path, db_url):
    import pandas as pd
    out = tmp_path / "out.csv"
    comp = mod.SqlToFileAssetComponent(
        asset_key="e", database_url_env_var=db_url,
        query="SELECT id FROM t WHERE created >= :d ORDER BY id",
        query_params={"d": "2026-01-01"}, sink_path=str(out), sink_format="csv",
    )
    _run(comp)
    assert pd.read_csv(out)["id"].tolist() == [2, 3]


def test_column_mapping_renames_and_selects(mod, tmp_path, db_url):
    import pandas as pd
    out = tmp_path / "out.csv"
    comp = mod.SqlToFileAssetComponent(
        asset_key="e", database_url_env_var=db_url, query="SELECT * FROM t ORDER BY id",
        column_mapping={"name": "customer_name", "id": "customer_id"},
        sink_path=str(out), sink_format="csv",
    )
    _run(comp)
    df = pd.read_csv(out)
    assert list(df.columns) == ["customer_name", "customer_id"]
    assert df["customer_id"].tolist() == [1, 2, 3]


def test_column_mapping_missing_source_column_fails(mod, tmp_path, db_url):
    comp = mod.SqlToFileAssetComponent(
        asset_key="e", database_url_env_var=db_url, query="SELECT id FROM t",
        column_mapping={"nope": "x"}, sink_path=str(tmp_path / "o.csv"), sink_format="csv",
    )
    with pytest.raises(Exception, match="column_mapping"):
        dg.materialize(comp.build_defs(context=None).assets)


def test_json_iso_dates(mod, tmp_path, db_url):
    import pandas as pd
    df = pd.DataFrame({"ts": pd.to_datetime(["2026-01-02T03:04:05"])})
    out = tmp_path / "o.json"
    mod._write_dataframe(df, str(out), "json", json_date_format="iso")
    rows = json.loads(out.read_text(encoding="utf-8"))
    assert rows[0]["ts"].startswith("2026-01-02T03:04:05")
    mod._write_dataframe(df, str(out), "json")
    assert isinstance(json.loads(out.read_text(encoding="utf-8"))[0]["ts"], int)  # pandas' default, unchanged


def test_option_validation(mod, db_url):
    with pytest.raises(Exception, match="json_date_format"):
        mod.SqlToFileAssetComponent(asset_key="e", database_url_env_var=db_url, query="SELECT 1",
                                    sink_path="x.json", sink_format="json", json_date_format="weird")
    with pytest.raises(Exception, match="csv_delimiter"):
        mod.SqlToFileAssetComponent(asset_key="e", database_url_env_var=db_url, query="SELECT 1",
                                    sink_path="x.csv", sink_format="csv", csv_delimiter="||")


def test_azure_sas_and_service_principal_options(mod, monkeypatch):
    monkeypatch.setenv("S2F_SAS", "?sv=2024&sig=abc")
    monkeypatch.setenv("S2F_TENANT", "t")
    monkeypatch.setenv("S2F_CLIENT", "c")
    monkeypatch.setenv("S2F_SECRET", "s")
    base = {"account_name": "acct"}
    opts = mod._azure_extra_storage_options(
        "abfss://c@acct.dfs.core.windows.net/x.csv", base, sas_token_env_var="S2F_SAS",
        tenant_id_env_var="S2F_TENANT", client_id_env_var="S2F_CLIENT", client_secret_env_var="S2F_SECRET",
    )
    assert opts == {"account_name": "acct", "sas_token": "sv=2024&sig=abc", "tenant_id": "t", "client_id": "c", "client_secret": "s"}
    assert mod._azure_extra_storage_options("s3://b/x.csv", None, sas_token_env_var="S2F_SAS") is None
    assert mod._azure_extra_storage_options("abfss://c@a/x.csv", None) is None
