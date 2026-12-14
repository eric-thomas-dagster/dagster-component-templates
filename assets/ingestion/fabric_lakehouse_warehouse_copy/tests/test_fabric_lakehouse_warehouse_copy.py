"""Lakehouse (a local Delta table written with deltalake) <-> SQL (sqlite) in both directions."""
import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

deltalake = pytest.importorskip("deltalake")

from .conftest import load_component_module  # noqa: E402

mod = load_component_module()


def _run(**attrs):
    comp = mod.FabricLakehouseWarehouseCopyComponent(asset_key="fabric/copy", **attrs)
    asset_def = comp.build_defs(None).assets[0]
    result = dg.materialize([asset_def])
    assert result.success
    return result.asset_materializations_for_node(asset_def.op.name)[0].metadata


@pytest.fixture
def db(tmp_path, monkeypatch):
    path = tmp_path / "wh.db"
    monkeypatch.setenv("WH_URL", f"sqlite:///{path}")
    return create_engine(f"sqlite:///{path}")


@pytest.fixture
def lake(tmp_path):
    uri = str(tmp_path / "Tables" / "sales")
    deltalake.write_deltalake(uri, pd.DataFrame({"id": [1, 2, 3], "region": ["n", "s", "e"], "amount": [9.5, 3.0, 1.25]}))
    return uri


def test_lakehouse_to_sql_auto_creates_the_table(db, lake):
    md = _run(direction="lakehouse_to_sql", lakehouse_table_path=lake, database_url_env_var="WH_URL", sql_table="sales")
    assert md["rows_copied"].value == 3 and md["table_created"].value is True
    rows = pd.read_sql("select * from sales order by id", db)
    assert rows.to_dict("records") == [
        {"id": 1, "region": "n", "amount": 9.5}, {"id": 2, "region": "s", "amount": 3.0}, {"id": 3, "region": "e", "amount": 1.25},
    ]
    # append adds, overwrite replaces the rows and keeps the table
    _run(direction="lakehouse_to_sql", lakehouse_table_path=lake, database_url_env_var="WH_URL", sql_table="sales")
    assert pd.read_sql("select count(*) n from sales", db)["n"][0] == 6
    md = _run(direction="lakehouse_to_sql", lakehouse_table_path=lake, database_url_env_var="WH_URL", sql_table="sales",
              write_mode="overwrite", lakehouse_columns=["id", "region", "amount"])
    assert md["rows_deleted"].value == 6 and md["table_created"].value is False
    assert pd.read_sql("select count(*) n from sales", db)["n"][0] == 3


def test_lakehouse_to_sql_table_option_none_needs_the_table(db, lake):
    comp = mod.FabricLakehouseWarehouseCopyComponent(
        asset_key="c", direction="lakehouse_to_sql", lakehouse_table_path=lake, database_url_env_var="WH_URL",
        sql_table="missing", table_option="none",
    )
    with pytest.raises(Exception, match="does not exist"):
        dg.materialize([comp.build_defs(None).assets[0]])


def test_pre_copy_script_runs_first(db, lake):
    with db.begin() as c:
        c.execute(text("create table sales (id integer, region text, amount real)"))
        c.execute(text("insert into sales values (1, 'old', 0), (99, 'keep', 0)"))
    _run(direction="lakehouse_to_sql", lakehouse_table_path=lake, database_url_env_var="WH_URL", sql_table="sales",
         table_option="none", pre_copy_script="delete from sales where id in (1, 2, 3)")
    assert pd.read_sql("select id from sales order by id", db)["id"].tolist() == [1, 2, 3, 99]


def test_sql_to_lakehouse_creates_appends_and_overwrites(db, tmp_path):
    with db.begin() as c:
        c.execute(text("create table orders (id integer, sku text)"))
        c.execute(text("insert into orders values (1, 'A'), (2, 'B')"))
    target = str(tmp_path / "lh" / "Tables" / "orders")
    md = _run(direction="sql_to_lakehouse", lakehouse_table_path=target, database_url_env_var="WH_URL", sql_table="orders")
    assert md["rows_copied"].value == 2 and md["table_created"].value is True
    assert deltalake.DeltaTable(target).to_pandas().sort_values("id")["sku"].tolist() == ["A", "B"]
    _run(direction="sql_to_lakehouse", lakehouse_table_path=target, database_url_env_var="WH_URL",
         sql_query="select id, sku from orders where id = 2")
    assert len(deltalake.DeltaTable(target).to_pandas()) == 3
    _run(direction="sql_to_lakehouse", lakehouse_table_path=target, database_url_env_var="WH_URL",
         sql_query="select id, sku, 'x' as flag from orders", write_mode="overwrite")
    out = deltalake.DeltaTable(target).to_pandas().sort_values("id")
    assert out["id"].tolist() == [1, 2] and out["flag"].tolist() == ["x", "x"]


def test_sql_to_lakehouse_table_option_none(db, tmp_path):
    with db.begin() as c:
        c.execute(text("create table orders (id integer)"))
    comp = mod.FabricLakehouseWarehouseCopyComponent(
        asset_key="c", direction="sql_to_lakehouse", lakehouse_table_path=str(tmp_path / "nope"),
        database_url_env_var="WH_URL", sql_table="orders", table_option="none",
    )
    with pytest.raises(Exception, match="does not exist"):
        dg.materialize([comp.build_defs(None).assets[0]])


def test_dry_run_touches_nothing(tmp_path, monkeypatch):
    monkeypatch.delenv("WH_URL", raising=False)
    md = _run(direction="sql_to_lakehouse", workspace="ws-guid", lakehouse="Sales", lakehouse_table="orders",
              database_url_env_var="WH_URL", sql_table="orders", dry_run=True)
    assert md["dry_run"].value is True
    assert md["lakehouse_table"].value == "abfss://ws-guid@onelake.dfs.fabric.microsoft.com/Sales.Lakehouse/Tables/orders"


def test_onelake_uri_and_storage_options(monkeypatch):
    assert mod._onelake_table_uri("ws", "LH.Lakehouse", "t", "dbo") == "abfss://ws@onelake.dfs.fabric.microsoft.com/LH.Lakehouse/Tables/dbo/t"
    guid = "3e2d1c0b-5a49-4f8e-9d7c-6b5a4f3e2d1c"
    assert mod._onelake_table_uri("ws", guid, "t") == f"abfss://ws@onelake.dfs.fabric.microsoft.com/{guid}/Tables/t"
    monkeypatch.setenv("T", "tenant")
    monkeypatch.setenv("C", "client")
    monkeypatch.setenv("S", "secret")
    comp = mod.FabricLakehouseWarehouseCopyComponent(
        asset_key="c", direction="lakehouse_to_sql", workspace="ws", lakehouse="LH", lakehouse_table="t",
        database_url_env_var="X", sql_table="t", tenant_id_env_var="T", client_id_env_var="C", client_secret_env_var="S",
    )
    assert mod._delta_storage_options(comp, comp.lakehouse_uri()) == {
        "use_fabric_endpoint": "true", "azure_tenant_id": "tenant", "azure_client_id": "client", "azure_client_secret": "secret",
    }
    cli = comp.model_copy(update={"tenant_id_env_var": None, "use_azure_cli": True})
    assert mod._delta_storage_options(cli, comp.lakehouse_uri()) == {"use_fabric_endpoint": "true", "use_azure_cli": "true"}
    assert mod._delta_storage_options(comp, "C:/local/table") == {}


def test_validation():
    with pytest.raises(ValueError, match="lakehouse_table_path OR"):
        mod.FabricLakehouseWarehouseCopyComponent(asset_key="c", direction="lakehouse_to_sql", database_url_env_var="X", sql_table="t")
    with pytest.raises(ValueError, match="exactly one of sql_table or sql_query"):
        mod.FabricLakehouseWarehouseCopyComponent(asset_key="c", direction="sql_to_lakehouse", lakehouse_table_path="p",
                                                  database_url_env_var="X")
