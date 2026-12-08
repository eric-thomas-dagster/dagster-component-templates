"""S3MonitorSensorComponent.region_name also accepts `aws_region` as a config key (an established
second spelling used across ~20 components, per FIELD_CONVENTIONS.md's 'AWS region fields'
section). Proven through the real Resolver/YAML load path, not just direct Python construction --
a class-level validator would NOT see this, since Dagster's Resolver validates raw YAML against
its own type-derived shadow model first."""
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
    _load("sensors/s3_monitor/component.py", "_ara_s3_monitor")
    (tmp_path / "ara_shim_s3.py").write_text(
        "import sys\nS3MonitorSensorComponent = sys.modules['_ara_s3_monitor'].S3MonitorSensorComponent\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    d = sb.defs_folder_path / "f"
    d.mkdir()
    (d / "defs.yaml").write_text(
        yaml.safe_dump({"type": "ara_shim_s3.S3MonitorSensorComponent", "attributes": attrs})
    )
    return d


def test_canonical_region_name_still_works(tmp_path, monkeypatch):
    attrs = {
        "sensor_name": "s3_sensor",
        "bucket_name": "my-bucket",
        "job_name": "my_job",
        "region_name": "us-east-1",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.region_name == "us-east-1"


def test_aws_region_alias_resolves_to_region_name(tmp_path, monkeypatch):
    attrs = {
        "sensor_name": "s3_sensor",
        "bucket_name": "my-bucket",
        "job_name": "my_job",
        "aws_region": "eu-west-1",
    }
    with create_defs_folder_sandbox() as sb:
        d = _write_defs(sb, tmp_path, monkeypatch, attrs)
        with sb.load_component_and_build_defs(defs_path=d) as (c, _defs):
            assert c.region_name == "eu-west-1"
