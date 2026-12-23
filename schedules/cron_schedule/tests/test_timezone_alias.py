"""`timezone` routes to execution_timezone (un-partitioned) or partition_timezone (partitioned),
based on partition_type -- NOT a plain AliasChoices, since those are two genuinely different
fields used in different code paths (see FIELD_CONVENTIONS.md's 'Timezone fields' section, and
component.py's own `_route_timezone_alias`). Proven through the real Resolver/YAML load path, not
just direct Python construction -- a class-level model_validator(mode="before") must be exercised
through Dagster's own Resolver to confirm it actually survives that path, not just plain pydantic
validation."""
import importlib.util
import pathlib
import sys

import pytest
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
    _load("schedules/cron_schedule/component.py", "_tza_cron_schedule")
    (tmp_path / "tza_shim_cron_schedule.py").write_text(
        "import sys\nCronScheduleComponent = sys.modules['_tza_cron_schedule'].CronScheduleComponent\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    d = sb.defs_folder_path / "f"
    d.mkdir()
    (d / "defs.yaml").write_text(
        yaml.safe_dump({"type": "tza_shim_cron_schedule.CronScheduleComponent", "attributes": attrs}), encoding="utf-8"
    )
    return d


def test_timezone_routes_to_execution_timezone_when_unpartitioned(tmp_path, monkeypatch):
    attrs = {"schedule_name": "s", "cron_expression": "0 9 * * *", "asset_keys": ["orders"], "timezone": "America/Los_Angeles"}
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.execution_timezone == "America/Los_Angeles"
            assert c.partition_timezone is None


def test_timezone_routes_to_partition_timezone_when_partitioned(tmp_path, monkeypatch):
    attrs = {
        "schedule_name": "s", "cron_expression": "0 9 * * *", "asset_keys": ["orders"],
        "partition_type": "daily", "partition_start": "2024-01-01", "timezone": "America/Los_Angeles",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.partition_timezone == "America/Los_Angeles"
            assert c.execution_timezone is None


def test_timezone_matching_the_explicit_target_field_is_not_a_conflict(tmp_path, monkeypatch):
    attrs = {
        "schedule_name": "s", "cron_expression": "0 9 * * *", "asset_keys": ["orders"],
        "timezone": "America/Los_Angeles", "execution_timezone": "America/Los_Angeles",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.execution_timezone == "America/Los_Angeles"


def _raised_chain_contains(exc, needle):
    chain, e = [], exc
    while e is not None:
        chain.append(str(e))
        e = e.__cause__ or e.__context__
    return any(needle in m for m in chain)


def test_timezone_conflicting_with_explicit_execution_timezone_raises(tmp_path, monkeypatch):
    attrs = {
        "schedule_name": "s", "cron_expression": "0 9 * * *", "asset_keys": ["orders"],
        "timezone": "America/Los_Angeles", "execution_timezone": "UTC",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with pytest.raises(Exception) as exc:
            with sb.load_component_and_build_defs(defs_path=d):
                pass
        assert _raised_chain_contains(exc.value, "conflicts with an explicitly-set `execution_timezone`")


def test_timezone_conflicting_with_explicit_partition_timezone_raises(tmp_path, monkeypatch):
    attrs = {
        "schedule_name": "s", "cron_expression": "0 9 * * *", "asset_keys": ["orders"],
        "partition_type": "daily", "partition_start": "2024-01-01",
        "timezone": "America/Los_Angeles", "partition_timezone": "UTC",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with pytest.raises(Exception) as exc:
            with sb.load_component_and_build_defs(defs_path=d):
                pass
        assert _raised_chain_contains(exc.value, "conflicts with an explicitly-set `partition_timezone`")


def test_no_timezone_key_behaves_exactly_as_before(tmp_path, monkeypatch):
    attrs = {"schedule_name": "s", "cron_expression": "0 9 * * *", "asset_keys": ["orders"]}
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.execution_timezone is None
            assert c.partition_timezone is None
