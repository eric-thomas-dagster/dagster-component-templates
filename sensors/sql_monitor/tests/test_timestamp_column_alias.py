"""SQLMonitorSensorComponent.watermark_column also accepts `timestamp_column` as a config key
(the cross-component name, per FIELD_CONVENTIONS.md's 'Timestamp / watermark columns' section).
The alias doesn't imply the column must hold an actual timestamp -- watermark_column is
frequently an integer id/sequence column instead, and that stays true regardless of which name
is used to set it. Proven through the real Resolver/YAML load path, not just direct Python
construction -- a class-level validator would NOT see this, since Dagster's Resolver validates
raw YAML against its own type-derived shadow model first."""
import importlib.util
import pathlib
import sys

import yaml
from dagster.components.testing import create_defs_folder_sandbox

ROOT = pathlib.Path(__file__).resolve().parents[3]


def _load(rel: str, name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _write_defs(sb, tmp_path, monkeypatch, attrs):
    _load("sensors/sql_monitor/component.py", "_tca_sql_monitor")
    (tmp_path / "tca_shim_sql_monitor.py").write_text(
        "import sys\nSQLMonitorSensorComponent = sys.modules['_tca_sql_monitor'].SQLMonitorSensorComponent\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    d = sb.defs_folder_path / "f"
    d.mkdir()
    (d / "defs.yaml").write_text(
        yaml.safe_dump({"type": "tca_shim_sql_monitor.SQLMonitorSensorComponent", "attributes": attrs})
    )
    return d


def test_canonical_watermark_column_still_works(tmp_path, monkeypatch):
    attrs = {
        "sensor_name": "s", "connection_string_env_var": "DATABASE_URL",
        "table_name": "orders", "watermark_column": "updated_at", "job_name": "j",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.watermark_column == "updated_at"


def test_timestamp_column_alias_resolves_to_watermark_column(tmp_path, monkeypatch):
    attrs = {
        "sensor_name": "s", "connection_string_env_var": "DATABASE_URL",
        "table_name": "orders", "timestamp_column": "created_at", "job_name": "j",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.watermark_column == "created_at"


def test_timestamp_column_alias_works_for_a_non_timestamp_id_column_too(tmp_path, monkeypatch):
    """The alias name doesn't force the column to actually be chronological -- an integer
    id/sequence column (the documented, common non-timestamp case) still works under either name."""
    attrs = {
        "sensor_name": "s", "connection_string_env_var": "DATABASE_URL",
        "table_name": "orders", "timestamp_column": "id", "job_name": "j",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.watermark_column == "id"
