"""`template_vars`: dates filled into args and kwargs, in either context_mode."""
import importlib.util
import sys
from pathlib import Path

import dagster as dg
import pytest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("python_callable_template_vars", HERE.parent / "component.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def show(*args, **kwargs):
    return {"args": list(args), "path": kwargs["path"], "left": kwargs["left"]}


@pytest.mark.parametrize("mode", ["none", "airflow"])
def test_dates_in_arguments(mode, monkeypatch):
    monkeypatch.setitem(sys.modules, "shown_functions", type(sys)("shown_functions"))
    sys.modules["shown_functions"].show = show
    made = mod.PythonCallableAssetComponent(
        asset_key="day", callable_path="shown_functions:show", context_mode=mode, template_vars=True,
        args=["{ds_nodash}"], kwargs={"path": "/data/{ds}/raw.csv", "left": "{other}"}, partition_type="daily", partition_start="2026-01-01")
    asset = made.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-05")
    assert result.output_for_node(asset.op.name) == {"args": ["20260105"], "path": "/data/2026-01-05/raw.csv", "left": "{other}"}
