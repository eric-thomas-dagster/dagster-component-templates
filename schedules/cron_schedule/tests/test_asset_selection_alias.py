"""CronScheduleComponent.asset_keys also accepts `asset_selection` as a config key (the
cross-component name for a flat list of asset keys, per FIELD_CONVENTIONS.md's 'Asset selection'
section -- safe here since cron_schedule/asset_job's asset_keys are already a plain List[str],
unlike freshness_check's singular asset_key or asset_to_job_trigger_sensor's richer selector-DSL
monitored_selection, which are NOT aliased for exactly that reason). Not to be confused with
`execution_timezone`/`partition_timezone` (a separate, deliberately-NOT-aliased concept on this
same component -- see FIELD_CONVENTIONS.md's 'Timezone fields' section). Proven through the real
Resolver/YAML load path, not just direct Python construction -- a class-level validator would NOT
see this, since Dagster's Resolver validates raw YAML against its own type-derived shadow model
first."""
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
    _load("schedules/cron_schedule/component.py", "_csa_cron_schedule")
    (tmp_path / "csa_shim_cron_schedule.py").write_text(
        "import sys\nCronScheduleComponent = sys.modules['_csa_cron_schedule'].CronScheduleComponent\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    d = sb.defs_folder_path / "f"
    d.mkdir()
    (d / "defs.yaml").write_text(
        yaml.safe_dump({"type": "csa_shim_cron_schedule.CronScheduleComponent", "attributes": attrs})
    )
    return d


def test_canonical_asset_keys_still_works(tmp_path, monkeypatch):
    attrs = {"schedule_name": "s", "cron_expression": "0 9 * * *", "asset_keys": ["orders"]}
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.asset_keys == ["orders"]


def test_asset_selection_alias_resolves_to_asset_keys(tmp_path, monkeypatch):
    attrs = {"schedule_name": "s", "cron_expression": "0 9 * * *", "asset_selection": ["orders", "customers"]}
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.asset_keys == ["orders", "customers"]
