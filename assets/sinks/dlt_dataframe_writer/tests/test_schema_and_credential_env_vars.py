"""snowflake_schema / postgres_schema / redshift_schema name the dlt dataset; credential `*_env_var` siblings.

Only `dlt.pipeline` is faked (it records its kwargs and `run()` call); the destination factory is dlt's real one.
"""
import dagster as dg
import pandas as pd
import pytest

from .conftest import PartitionedMemoryIOManager, load_component_module

CREDENTIALS = {
    "snowflake": "snowflake_password", "postgres": "postgres_password", "redshift": "redshift_password",
    "motherduck": "motherduck_token", "databricks": "databricks_access_token", "clickhouse": "clickhouse_password",
    "mssql": "mssql_password", "mysql": "mysql_password", "synapse": "synapse_password",
}
SECRET_KEY = {"motherduck_token": "token", "databricks_access_token": "access_token"}


@pytest.fixture()
def mod():
    return load_component_module()


def _comp(mod, **kw):
    return mod.DLTDataFrameWriterComponent(asset_name="to_dlt", upstream_asset_keys="orders_src", table="orders", **kw)


@pytest.mark.parametrize("destination,field", sorted(CREDENTIALS.items()))
def test_credential_env_var_is_read_when_the_literal_is_unset(mod, monkeypatch, destination, field):
    monkeypatch.delenv("S6_DEST_SECRET", raising=False)
    comp = _comp(mod, destination=destination, **{f"{field}_env_var": "S6_DEST_SECRET"})
    comp.build_defs(None)  # building never reads the env var
    monkeypatch.setenv("S6_DEST_SECRET", "from-env")
    assert comp._build_destination_config()["credentials"][SECRET_KEY.get(field, "password")] == "from-env"


@pytest.mark.parametrize("destination,field", sorted(CREDENTIALS.items()))
def test_credential_env_var_unset_fails_clearly(mod, monkeypatch, destination, field):
    monkeypatch.delenv("S6_DEST_UNSET", raising=False)
    comp = _comp(mod, destination=destination, **{f"{field}_env_var": "S6_DEST_UNSET"})
    with pytest.raises(ValueError, match="S6_DEST_UNSET"):
        comp._build_destination_config()


def test_literal_credential_wins_over_the_env_var(mod, monkeypatch):
    monkeypatch.setenv("S6_DEST_SECRET", "from-env")
    comp = _comp(mod, destination="postgres", postgres_password="literal", postgres_password_env_var="S6_DEST_SECRET")
    assert comp._build_destination_config()["credentials"]["password"] == "literal"


class _Pipeline:
    def __init__(self, calls, **kw):
        calls.append(kw)

    def run(self, *a, **k):
        return "load-info"


def _dataset_for(mod, monkeypatch, **kw):
    calls = []
    import dlt

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _Pipeline(calls, **kw))

    @dg.asset(name="orders_src")
    def orders_src() -> pd.DataFrame:
        return pd.DataFrame({"id": [1, 2]})

    sink = _comp(mod, **kw).build_defs(None).assets[0]
    assert dg.materialize([orders_src, sink], resources={"io_manager": PartitionedMemoryIOManager()}).success
    return calls[-1]["dataset_name"]


@pytest.mark.parametrize("destination", ["snowflake", "postgres", "redshift"])
def test_schema_field_names_the_dataset(mod, monkeypatch, destination):
    assert _dataset_for(mod, monkeypatch, destination=destination, **{f"{destination}_schema": "raw_data"}) == "raw_data"


@pytest.mark.parametrize("destination", ["snowflake", "postgres", "redshift"])
def test_schema_unset_keeps_the_asset_name_dataset(mod, monkeypatch, destination):
    assert _dataset_for(mod, monkeypatch, destination=destination) == "to_dlt"


def test_schema_field_of_another_destination_is_ignored(mod, monkeypatch):
    assert _dataset_for(mod, monkeypatch, destination="postgres", snowflake_schema="raw_data") == "to_dlt"
