"""SL6: load_action (append / truncate / drop_and_create + column_definitions) and the public
build_copy_into_sql / build_load_action_sql functions."""
import dagster as dg
import pytest

from .test_snowflake_copy_into_asset import _comp, mod, sf  # noqa: F401 -- fixtures


def test_build_copy_into_sql_public_function(mod):
    sql = mod.build_copy_into_sql(
        "DB.RAW.ORDERS", from_url="s3://b/p/", stage_path="2026/", storage_integration="S3_INT",
        credentials={"AWS_KEY_ID": "***"}, file_format_options={"TYPE": "CSV"}, on_error="CONTINUE", purge=True,
    )
    assert sql.split("\n") == [
        "COPY INTO DB.RAW.ORDERS", "FROM 's3://b/p/2026/'", "STORAGE_INTEGRATION = S3_INT",
        "CREDENTIALS = (AWS_KEY_ID = '***')", "FILE_FORMAT = (TYPE = 'CSV')", "ON_ERROR = CONTINUE", "PURGE = TRUE",
    ]
    assert mod.build_copy_into_sql("T", stage="st").split("\n") == ["COPY INTO T", "FROM @st"]
    with pytest.raises(ValueError, match="stage OR from_url"):
        mod.build_copy_into_sql("T")


def test_component_sql_matches_the_public_function(mod):
    comp = _comp(mod, stage_path="2026/", pattern=".*csv", file_format_name="FF", force=True)
    assert comp._build_copy_sql() == mod.build_copy_into_sql(
        "DB.RAW.ORDERS", stage="orders_stage", stage_path="2026/", pattern=".*csv", file_format_name="FF", force=True)


def test_build_load_action_sql(mod):
    assert mod.build_load_action_sql("DB.S.T") == []
    assert mod.build_load_action_sql("DB.S.T", "truncate") == ["TRUNCATE TABLE IF EXISTS DB.S.T"]
    assert mod.build_load_action_sql("DB.S.T", "drop_and_create", {"ID": "NUMBER", "P": "VARIANT"}) == [
        "CREATE OR REPLACE TABLE DB.S.T (ID NUMBER, P VARIANT)"]
    assert mod.build_load_action_sql("DB.S.T", "drop_and_create", [{"name": "ID", "type": "NUMBER(38,0)"}]) == [
        "CREATE OR REPLACE TABLE DB.S.T (ID NUMBER(38,0))"]
    with pytest.raises(ValueError, match="column_definitions"):
        mod.build_load_action_sql("DB.S.T", "drop_and_create")


@pytest.mark.parametrize("action,first", [
    ("truncate", "TRUNCATE TABLE IF EXISTS DB.RAW.ORDERS"),
    ("drop_and_create", "CREATE OR REPLACE TABLE DB.RAW.ORDERS (ID NUMBER, NAME VARCHAR)"),
])
def test_materialize_runs_load_action_before_copy(mod, sf, action, first):
    kw = {"column_definitions": [{"name": "ID", "type": "NUMBER"}, {"name": "NAME", "type": "VARCHAR"}]} if action == "drop_and_create" else {}
    asset_def = _comp(mod, load_action=action, **kw).build_defs(None).assets[0]
    result = dg.materialize([asset_def])
    assert result.success
    (conn,) = sf.conns
    assert conn.executed[0] == first
    assert conn.executed[1].startswith("COPY INTO DB.RAW.ORDERS")
    md = result.asset_materializations_for_node("snowflake__loads__orders")[0].metadata
    assert md["load_action"].value == action


def test_append_default_runs_only_the_copy(mod, sf):
    assert dg.materialize([_comp(mod).build_defs(None).assets[0]]).success
    assert len(sf.conns[0].executed) == 1


def test_validation(mod):
    with pytest.raises(Exception, match="needs column_definitions"):
        _comp(mod, load_action="drop_and_create")
    with pytest.raises(Exception, match="only used with load_action"):
        _comp(mod, column_definitions={"ID": "NUMBER"})
    with pytest.raises(Exception, match="replace_partition_column"):
        _comp(mod, load_action="truncate", replace_partition_column="DS")
    with pytest.raises(Exception, match="validation_mode"):
        _comp(mod, load_action="truncate", validation_mode="RETURN_ERRORS")
    with pytest.raises(Exception, match="name"):
        _comp(mod, load_action="drop_and_create", column_definitions=[{"name": "ID"}])


def test_builders_are_static_methods_of_the_component(mod):
    assert mod.SnowflakeCopyIntoAssetComponent.build_copy_into_sql("T", stage="s") == "COPY INTO T\nFROM @s"
    assert mod.SnowflakeCopyIntoAssetComponent.build_load_action_sql("T", "truncate") == ["TRUNCATE TABLE IF EXISTS T"]
    assert "build_copy_into_sql" not in mod.SnowflakeCopyIntoAssetComponent.model_fields
