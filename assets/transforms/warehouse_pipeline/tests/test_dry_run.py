"""WarehousePipelineComponent.dry_run -- logs the compiled SQL each sink would run and
skips the real database connection entirely, same convention as sql_to_database_asset,
adls_to_database_asset, fabric_workspace and azure_synapse's own dry_run flag. Confirmed
by never creating a table: if dry_run leaked through to real execution, a SELECT against
the sink table afterward would succeed instead of raising (DuckDB has no such table).
"""
import pytest

from .conftest import load_component_module


def _duckdb_available() -> bool:
    try:
        import duckdb  # noqa: F401
        return True
    except ImportError:
        return False


requires_duckdb = pytest.mark.skipif(not _duckdb_available(), reason="requires duckdb")


@pytest.fixture()
def mod():
    return load_component_module()


def _engine(db_path):
    import sqlalchemy
    return sqlalchemy.create_engine(f"duckdb:///{db_path}")


def _exec(db_path, *statements):
    eng = _engine(db_path)
    try:
        with eng.begin() as conn:
            for stmt in statements:
                conn.exec_driver_sql(stmt)
    finally:
        eng.dispose()


def _table_exists(db_path, table) -> bool:
    eng = _engine(db_path)
    try:
        with eng.connect() as conn:
            try:
                conn.exec_driver_sql(f"SELECT 1 FROM {table} WHERE 1=0")
                return True
            except Exception:  # noqa: BLE001
                return False
    finally:
        eng.dispose()


@requires_duckdb
def test_dry_run_single_sink_does_not_create_the_table(mod, tmp_path):
    import dagster as dg

    db_path = tmp_path / "wp.duckdb"
    _exec(db_path, "CREATE TABLE orders (id BIGINT, total DOUBLE)", "INSERT INTO orders VALUES (1, 10.0)")

    comp = mod.WarehousePipelineComponent(
        asset_name="out_asset", dialect="duckdb", database_url=f"duckdb:///{db_path}",
        source={"upstream_table": "orders"}, operations=[],
        output_table="orders_dry_run", mode="replace", dry_run=True,
    )
    defs = comp.build_defs(None)
    result = dg.materialize(defs.assets, raise_on_error=True)
    assert result.success
    assert not _table_exists(db_path, "orders_dry_run")

    mat = next(iter(result.get_asset_materialization_events()))
    md = mat.materialization.metadata
    assert md["status"].text == "dry_run — not executed"
    assert "orders_dry_run" in md["sql"].md_str


def test_dry_run_single_sink_never_resolves_the_database_url(mod):
    """Confirms create_engine (and therefore database_url_env_var resolution) never
    runs in dry_run mode -- an offline/generated project can dry-run without a real
    connection string or credentials set at all."""
    import dagster as dg

    comp = mod.WarehousePipelineComponent(
        asset_name="out_asset", dialect="duckdb",
        database_url_env_var="WAREHOUSE_PIPELINE_DRY_RUN_TEST_UNSET_VAR",
        source={"upstream_table": "orders"}, operations=[{"op": "filter", "predicate": "status = 'paid'"}],
        output_table="orders_dry_run", mode="replace", dry_run=True,
    )
    defs = comp.build_defs(None)
    result = dg.materialize(defs.assets, raise_on_error=True)
    assert result.success


@requires_duckdb
def test_dry_run_multi_sink_yields_one_materialize_result_per_sink_and_creates_nothing(mod, tmp_path):
    import dagster as dg

    db_path = tmp_path / "wp.duckdb"
    _exec(db_path, "CREATE TABLE orders (id BIGINT, total DOUBLE)", "INSERT INTO orders VALUES (1, 10.0)")

    comp = mod.WarehousePipelineComponent(
        asset_name="out_asset", dialect="duckdb", database_url=f"duckdb:///{db_path}",
        steps=[{"id": "s1", "source": {"upstream_table": "orders"}, "operations": []}],
        sinks=[
            {"from": "s1", "table": "orders_dry_a", "mode": "replace"},
            {"from": "s1", "table": "orders_dry_b", "mode": "append"},
        ],
        dry_run=True,
    )
    defs = comp.build_defs(None)
    result = dg.materialize(defs.assets, raise_on_error=True)
    assert result.success
    mats = {m.asset_key.to_user_string(): m for m in (
        e.materialization for e in result.get_asset_materialization_events()
    )}
    assert set(mats) == {"orders_dry_a", "orders_dry_b"}
    for name, table in (("orders_dry_a", "orders_dry_a"), ("orders_dry_b", "orders_dry_b")):
        assert mats[name].metadata["status"].text == "dry_run — not executed"
        assert not _table_exists(db_path, table)


@requires_duckdb
def test_dry_run_merge_mode_logs_select_only_note(mod, tmp_path):
    """mode='merge' needs a real connection to probe output columns -- dry-run logs the
    compiled SELECT with an explicit note instead of fabricating a MERGE statement."""
    import dagster as dg

    db_path = tmp_path / "wp.duckdb"
    _exec(db_path, "CREATE TABLE orders (id BIGINT, total DOUBLE)", "INSERT INTO orders VALUES (1, 10.0)")

    comp = mod.WarehousePipelineComponent(
        asset_name="out_asset", dialect="duckdb", database_url=f"duckdb:///{db_path}",
        steps=[{"id": "s1", "source": {"upstream_table": "orders"}, "operations": []}],
        sinks=[{"from": "s1", "table": "orders_merge_dry", "mode": "merge", "merge_keys": ["id"]}],
        dry_run=True,
    )
    defs = comp.build_defs(None)
    result = dg.materialize(defs.assets, raise_on_error=True)
    assert result.success
    assert not _table_exists(db_path, "orders_merge_dry")
    mat = next(iter(result.get_asset_materialization_events()))
    assert "real column probe needed" in mat.materialization.metadata["sql"].md_str
