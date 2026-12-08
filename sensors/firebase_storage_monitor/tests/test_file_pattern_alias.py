"""FirebaseStorageMonitorComponent.blob_pattern also accepts `file_pattern` as a config key (the
cross-component canonical name for this concept, per FIELD_CONVENTIONS.md). Proven through the
real Resolver/YAML load path, not just direct Python construction -- a class-level validator
would NOT see this, since Dagster's Resolver validates raw YAML against its own type-derived
shadow model first."""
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
    _load("sensors/firebase_storage_monitor/component.py", "_fpa_firebase_storage_monitor")
    (tmp_path / "fpa_shim_firebase.py").write_text(
        "import sys\n"
        "FirebaseStorageMonitorComponent = "
        "sys.modules['_fpa_firebase_storage_monitor'].FirebaseStorageMonitorComponent\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    d = sb.defs_folder_path / "f"
    d.mkdir()
    (d / "defs.yaml").write_text(
        yaml.safe_dump({"type": "fpa_shim_firebase.FirebaseStorageMonitorComponent", "attributes": attrs})
    )
    return d


def test_canonical_blob_pattern_still_works(tmp_path, monkeypatch):
    attrs = {
        "sensor_name": "firebase_sensor",
        "bucket_name": "my-app.appspot.com",
        "blob_pattern": r".*\.parquet$",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.blob_pattern == r".*\.parquet$"


def test_file_pattern_alias_resolves_to_blob_pattern(tmp_path, monkeypatch):
    attrs = {
        "sensor_name": "firebase_sensor",
        "bucket_name": "my-app.appspot.com",
        "file_pattern": r".*\.csv$",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.blob_pattern == r".*\.csv$"
