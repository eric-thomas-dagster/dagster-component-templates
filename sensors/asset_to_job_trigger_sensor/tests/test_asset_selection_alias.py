"""AssetToJobTriggerSensorComponent.monitored_selection also accepts `asset_selection` as a
config key (the cross-component name, per FIELD_CONVENTIONS.md's 'Asset selection' section).
monitored_selection's richer selector DSL (e.g. 'group:x') is an ADDITIONAL capability on top of
plain List[str] input, not a replacement for it -- aliasing to `asset_selection` loses nothing: a
flat list behaves identically to the other aliased components (cron_schedule/asset_job), with DSL
support as a bonus. Proven through the real Resolver/YAML load path, not just direct Python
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
    _load("sensors/asset_to_job_trigger_sensor/component.py", "_asa_trigger_sensor")
    (tmp_path / "asa_shim_trigger_sensor.py").write_text(
        "import sys\nAssetToJobTriggerSensorComponent = sys.modules['_asa_trigger_sensor'].AssetToJobTriggerSensorComponent\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    d = sb.defs_folder_path / "f"
    d.mkdir()
    (d / "defs.yaml").write_text(
        yaml.safe_dump({"type": "asa_shim_trigger_sensor.AssetToJobTriggerSensorComponent", "attributes": attrs})
    )
    return d


def test_canonical_monitored_selection_still_works(tmp_path, monkeypatch):
    attrs = {"sensor_name": "s", "monitored_selection": ["upstream/a"], "job_name": "j"}
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.monitored_selection == ["upstream/a"]


def test_asset_selection_alias_resolves_to_monitored_selection_with_a_flat_list(tmp_path, monkeypatch):
    attrs = {"sensor_name": "s", "asset_selection": ["upstream/a", "upstream/b"], "job_name": "j"}
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.monitored_selection == ["upstream/a", "upstream/b"]


def test_asset_selection_alias_still_supports_the_selector_dsl(tmp_path, monkeypatch):
    """The DSL isn't lost under the alias name -- a 'group:x'-style string is still accepted and
    passed through to monitored_selection identically whether set via monitored_selection or
    asset_selection (tests 1-2 above already prove the alias itself survives the real
    Resolver/YAML path; this only needs to confirm the DSL *value* itself, not list-coercion,
    survives too -- full sibling-asset resolution of a DSL string is already covered by this
    component's own test_selection_dsl_resolves_against_real_sibling_assets)."""
    mod = _load("sensors/asset_to_job_trigger_sensor/component.py", "_asa_trigger_sensor_direct")
    comp = mod.AssetToJobTriggerSensorComponent(
        sensor_name="s", asset_selection="group:electricera_snowpipes", job_name="j",
    )
    assert comp.monitored_selection == "group:electricera_snowpipes"
