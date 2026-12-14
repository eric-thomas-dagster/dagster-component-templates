"""`depends_on_past` (Airflow row 21) on sql_asset, shell_command_asset, task_chain_asset, dbt_command_asset,
hive_query_asset, spark_submit_asset, dataproc_job_asset, trigger_job_asset, email_send_asset and ssh_asset.
Components share no helpers, so the block is copied; this guards the copies and runs the behaviour through
sql_asset on sqlite (the other three use the same two helpers at the same two places)."""
import importlib.util
from pathlib import Path

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
_BEGIN, _END = "# BEGIN depends-on-past", "# END depends-on-past"
COMPONENTS = [
    "assets/data-warehouse/sql_asset/component.py",
    "assets/infrastructure/shell_command_asset/component.py",
    "assets/infrastructure/task_chain_asset/component.py",
    "assets/infrastructure/dbt_command_asset/component.py",
    "assets/infrastructure/hive_query_asset/component.py",
    "assets/infrastructure/spark_submit_asset/component.py",
    "assets/infrastructure/dataproc_job_asset/component.py",
    "assets/infrastructure/trigger_job_asset/component.py",
    "assets/sinks/email_send_asset/component.py",
    "assets/ingestion/ssh_asset/component.py",
]


def _block(path):
    text = (ROOT / path).read_text(encoding="utf-8").replace("\r\n", "\n")
    return text[text.index(_BEGIN): text.index(_END) + len(_END)]


def test_inlined_blocks_are_identical():
    assert len({_block(p) for p in COMPONENTS}) == 1


def test_every_component_has_the_field_and_wires_both_helpers():
    for p in COMPONENTS:
        text = (ROOT / p).read_text(encoding="utf-8")
        assert "depends_on_past: bool = Field(default=False" in text, p
        assert ".depends_on_past else [])" in text and "_check_previous_partition(context," in text, p
        for name in ("schema.json", "README.md"):
            assert "depends_on_past" in (ROOT / p).with_name(name).read_text(encoding="utf-8"), (p, name)


def _load(path, name):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def sql_mod():
    return _load(COMPONENTS[0], "sql_asset_component_dop")


@pytest.fixture()
def db(tmp_path, monkeypatch):
    path = tmp_path / "dop.db"
    monkeypatch.setenv("DOP_URL", f"sqlite:///{path.as_posix()}")
    return path


def _defs(comp):
    return comp.build_defs(None)


def test_self_dependency_with_previous_partition_mapping(sql_mod, db):
    comp = sql_mod.SqlAssetComponent(asset_key="inc", connection_string_env_var="DOP_URL", sql="SELECT 1",
                                     partition_type="daily", partition_start="2026-01-01", depends_on_past=True)
    asset_def = next(iter(_defs(comp).assets))
    key = dg.AssetKey("inc")
    assert key in asset_def.dependency_keys
    mapping = asset_def.get_partition_mapping(key)
    assert isinstance(mapping, dg.TimeWindowPartitionMapping)
    assert (mapping.start_offset, mapping.end_offset) == (-1, -1)


def test_a_partition_waits_for_the_previous_one_and_the_first_goes_ahead(sql_mod, db):
    comp = sql_mod.SqlAssetComponent(
        asset_key="inc", connection_string_env_var="DOP_URL", template_vars=True,
        pre_sql=["CREATE TABLE IF NOT EXISTS ran (d TEXT)"], sql="INSERT INTO ran VALUES ('{ds}')",
        partition_type="daily", partition_start="2026-01-01", depends_on_past=True)
    assets = list(_defs(comp).assets)
    instance = dg.DagsterInstance.ephemeral()

    def run(key):
        return dg.materialize(assets, partition_key=key, instance=instance, raise_on_error=False)

    second = run("2026-01-02")
    assert not second.success  # 2026-01-01 not materialized yet
    assert "depends_on_past" in str(second.get_step_failure_events()[0].event_specific_data.error)
    assert run("2026-01-01").success  # the definition's first partition goes ahead
    assert run("2026-01-02").success

    import sqlite3
    with sqlite3.connect(db) as conn:
        assert [r[0] for r in conn.execute("SELECT d FROM ran ORDER BY d")] == ["2026-01-01", "2026-01-02"]


def test_off_by_default_and_rejected_without_time_partitions(sql_mod, db):
    plain = sql_mod.SqlAssetComponent(asset_key="p", connection_string_env_var="DOP_URL", sql="SELECT 1",
                                      partition_type="daily", partition_start="2026-01-01")
    assert dg.AssetKey("p") not in next(iter(_defs(plain).assets)).dependency_keys
    static = sql_mod.SqlAssetComponent(asset_key="s", connection_string_env_var="DOP_URL", sql="SELECT 1",
                                       partition_type="static", partition_values=["a", "b"], depends_on_past=True)
    with pytest.raises(ValueError, match="time-window"):
        _defs(static)
