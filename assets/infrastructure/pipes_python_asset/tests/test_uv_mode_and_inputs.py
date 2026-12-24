"""mode: uv, upstream_asset_keys, value_from_custom_message and script paths relative to the
component folder (the options pipes_python_asset gained from uv_script_asset)."""
import pathlib
import shutil
import sys
import types

import dagster as dg
import pandas as pd
import pytest

HERE = pathlib.Path(__file__).resolve().parent
VALUE_SCRIPT = str(HERE / "fixture_value_script.py")


@dg.asset(key=["raw", "orders"])
def raw_orders():
    return pd.DataFrame({"qty": [1, 2, 3]})


def test_build_uv_command(mod):
    cmd = mod.build_uv_command("job.py", ["pandas==2.2.2"], "3.11", ["https://a/simple", "https://b/simple"], ["--day", 1])
    assert cmd == ["uv", "run", "--no-project", "--isolated", "--with", "dagster-pipes", "--with", "pandas==2.2.2",
                   "--python", "3.11", "--index-url", "https://a/simple", "--extra-index-url", "https://b/simple",
                   "python", "job.py", "--day", "1"]


def test_uv_only_fields_rejected_in_other_modes(mod):
    with pytest.raises(ValueError, match="only used with mode='uv'"):
        mod.PipesPythonAssetComponent(asset_name="t", script_path="s.py", python_version="3.11")
    with pytest.raises(ValueError, match="only used with mode='external_python'"):
        mod.PipesPythonAssetComponent(asset_name="t", script_path="s.py", mode="uv", python_executable=sys.executable)
    mod.PipesPythonAssetComponent(asset_name="t", script_path="s.py", mode="uv", requirements=["pandas"],
                                  python_version="3.11", index_urls="https://a/simple")


def test_upstream_asset_keys_wire_inputs(mod):
    comp = mod.PipesPythonAssetComponent(asset_name="scored", script_path="s.py", mode="uv",
                                         upstream_asset_keys="raw/orders", deps=["seed"])
    (a,) = comp.build_defs(None).assets
    assert dg.AssetKey(["raw", "orders"]) in a.keys_by_input_name.values()
    assert dg.AssetKey("seed") in a.asset_deps[dg.AssetKey("scored")]


def test_missing_uv_fails_with_install_hint(mod):
    comp = mod.PipesPythonAssetComponent(asset_name="x", script_path="s.py", mode="uv", uv_executable="no-such-uv-binary")
    result = dg.materialize(comp.build_defs(None).assets, raise_on_error=False)
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "Install uv" in failure.event_specific_data.error.message


def test_value_from_custom_message_and_inputs_external_python(mod):
    comp = mod.PipesPythonAssetComponent(
        asset_name="order_total", script_path=VALUE_SCRIPT, mode="external_python", python_executable=sys.executable,
        upstream_asset_keys=["raw/orders"], extras={"price": 2}, value_from_custom_message=True,
    )
    result = dg.materialize([raw_orders, *comp.build_defs(None).assets])
    assert result.success
    assert result.output_for_node("order_total") == {"total": 12}
    md = result.asset_materializations_for_node("order_total")[0].metadata
    assert md["total"].value == 12 and md["rows"].value == 3


def test_default_stays_metadata_only(mod):
    comp = mod.PipesPythonAssetComponent(
        asset_name="order_total", script_path=VALUE_SCRIPT, mode="external_python", python_executable=sys.executable,
        upstream_asset_keys=["raw/orders"],
    )
    result = dg.materialize([raw_orders, *comp.build_defs(None).assets])
    assert result.success
    assert result.asset_materializations_for_node("order_total")[0].metadata["total"].value == 6


def test_script_path_relative_to_component_folder(mod, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    comp = mod.PipesPythonAssetComponent(asset_name="t", script_path="fixture_value_script.py")
    assert comp._script(types.SimpleNamespace(path=HERE)) == str(HERE / "fixture_value_script.py")
    assert comp._script(None) == "fixture_value_script.py"


@pytest.mark.skipif(shutil.which("uv") is None, reason="uv is not on PATH")
def test_real_run_through_uv(mod):
    comp = mod.PipesPythonAssetComponent(
        asset_name="order_total", script_path=VALUE_SCRIPT, mode="uv", upstream_asset_keys=["raw/orders"],
        value_from_custom_message=True,
    )
    result = dg.materialize([raw_orders, *comp.build_defs(None).assets])
    assert result.success
    assert result.output_for_node("order_total") == {"total": 6}
    md = result.asset_materializations_for_node("order_total")[0].metadata
    assert md["uv_command"].value.startswith("uv run --no-project --isolated --with dagster-pipes")
