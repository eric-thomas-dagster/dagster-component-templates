"""uv_script_asset: the command line (no uv needed), and a real run of a tiny script through uv + Pipes
(skipped when uv is not on PATH; needs dagster-pipes from the uv cache or the index)."""
import importlib.util
import pathlib
import shutil
import textwrap

import dagster as dg
import pandas as pd
import pytest

_spec = importlib.util.spec_from_file_location("_uv_script_component", pathlib.Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


def test_build_uv_command():
    cmd = mod.build_uv_command("job.py", ["pandas==2.2.2", "requests"], "3.11",
                               ["https://pypi.example/simple", "https://extra.example/simple"], ["--day", 1])
    assert cmd == ["uv", "run", "--no-project", "--isolated", "--with", "dagster-pipes", "--with", "pandas==2.2.2",
                   "--with", "requests", "--python", "3.11", "--index-url", "https://pypi.example/simple",
                   "--extra-index-url", "https://extra.example/simple", "python", "job.py", "--day", "1"]
    assert mod.build_uv_command("s.py") == ["uv", "run", "--no-project", "--isolated", "--with", "dagster-pipes",
                                            "python", "s.py"]


def test_inputs_and_deps_wiring():
    comp = mod.UvScriptAssetComponent(asset_name="scored", script_path="s.py", upstream_asset_keys="raw/orders",
                                      deps=["seed"])
    (a,) = comp.build_defs(None).assets
    assert dg.AssetKey(["raw", "orders"]) in a.keys_by_input_name.values()
    assert dg.AssetKey("seed") in a.asset_deps[dg.AssetKey("scored")]


def test_missing_uv_fails_with_install_hint():
    comp = mod.UvScriptAssetComponent(asset_name="x", script_path="s.py", uv_executable="no-such-uv-binary")
    result = dg.materialize(comp.build_defs(None).assets, raise_on_error=False)
    assert not result.success
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "Install uv" in failure.event_specific_data.error.message


@pytest.mark.skipif(shutil.which("uv") is None, reason="uv is not on PATH")
def test_real_run_through_uv_and_pipes(tmp_path):
    script = tmp_path / "job.py"
    script.write_text(textwrap.dedent('''
        from dagster_pipes import open_dagster_pipes

        with open_dagster_pipes() as context:
            rows = context.extras["inputs"]["raw/orders"]
            total = sum(r["qty"] * context.extras["price"] for r in rows)
            context.report_asset_materialization(metadata={"total": total, "rows": len(rows)})
            context.report_custom_message({"total": total})
    '''), encoding="utf-8")

    @dg.asset(key=["raw", "orders"])
    def raw_orders():
        return pd.DataFrame({"qty": [1, 2, 3]})

    comp = mod.UvScriptAssetComponent(asset_name="order_total", script_path=str(script),
                                      upstream_asset_keys=["raw/orders"], extras={"price": 2})
    result = dg.materialize([raw_orders, *comp.build_defs(None).assets])
    assert result.success
    assert result.output_for_node("order_total") == {"total": 12}
    md = result.asset_materializations_for_node("order_total")[0].metadata
    assert md["total"].value == 12 and md["rows"].value == 3
    assert md["uv_command"].value.startswith("uv run --no-project --isolated --with dagster-pipes")


def test_deprecated_and_delegates_to_pipes_python_asset():
    comp = mod.UvScriptAssetComponent(asset_name="x", script_path="s.py", requirements=["pandas"], python_version="3.11")
    attrs = comp.to_pipes_python_attributes()
    assert attrs["mode"] == "uv" and attrs["value_from_custom_message"] is True
    assert attrs["requirements"] == ["pandas"] and attrs["python_version"] == "3.11"
    with pytest.warns(DeprecationWarning, match="pipes_python_asset"):
        (a,) = comp.build_defs(None).assets
    assert "python" in a.specs_by_key[dg.AssetKey("x")].kinds
