"""run_config_template: the detected file in the launched run's config."""
import os

import dagster as dg
import pytest

from .conftest import load_component_module

TEMPLATE = {"ops": {"load": {"config": {
    "IN": "{file_path}", "label": "{file_stem} of {file_name} {other}", "size": "{file_size}", "t": "{modified_time}",
    "n": 3, "many": ["{directory_path}"],
}}}}


@pytest.fixture()
def mod():
    return load_component_module()


def _requests(mod, tmp_path, **attrs):
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path / "in"), **{"job_name": "j", **attrs})
    sensor = list(component.build_defs(None).sensors)[0]
    with dg.DagsterInstance.ephemeral() as instance:
        return sensor(dg.build_sensor_context(instance=instance)).run_requests


def _file(tmp_path, name="a{file_size}.csv"):
    (tmp_path / "in").mkdir()
    p = tmp_path / "in" / name
    p.write_text("xyz", encoding="utf-8")
    os.utime(p, (1_700_000_000.5, 1_700_000_000.5))
    return p


def test_the_file_is_filled_in(mod, tmp_path):
    p = _file(tmp_path)
    (request,) = _requests(mod, tmp_path, run_config_template=TEMPLATE)
    assert request.run_config == {"ops": {"load": {"config": {
        "IN": str(p), "label": "a{file_size} of a{file_size}.csv {other}", "size": 3, "t": 1_700_000_000,
        "n": 3, "many": [str(tmp_path / "in")],
    }}}}


def test_the_path_is_the_archived_one(mod, tmp_path):
    _file(tmp_path, "a.csv")
    (request,) = _requests(mod, tmp_path, run_config_template={"ops": {"load": {"config": {"IN": "{file_path}"}}}},
                           move_after_processing=True, archive_directory=str(tmp_path / "done"))
    path = request.run_config["ops"]["load"]["config"]["IN"]
    assert os.path.dirname(path) == str(tmp_path / "done") and os.path.exists(path)


def test_unset_sends_no_run_config(mod, tmp_path):
    _file(tmp_path)
    (request,) = _requests(mod, tmp_path)
    assert not request.run_config


@pytest.mark.parametrize("attrs", [{"batch_into_one_run": True}, {"emit": "materialization", "asset_key": "x"}])
def test_refused_where_no_run_is_for_one_file(mod, tmp_path, attrs):
    with pytest.raises(ValueError, match="run_config_template"):
        _requests(mod, tmp_path, run_config_template=TEMPLATE, **attrs)
