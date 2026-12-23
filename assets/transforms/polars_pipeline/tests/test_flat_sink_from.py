"""Flat shape (top-level operations + source): a sink may leave `from` out or use the asset name."""
import importlib.util
from pathlib import Path

import dagster as dg
import pytest

pytest.importorskip("polars")

_spec = importlib.util.spec_from_file_location("pp_component", Path(__file__).resolve().parents[1] / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)


@pytest.mark.parametrize("from_value", [None, "rev", "_default"])
def test_flat_sink_from_defaults_to_the_single_step(tmp_path, from_value):
    src = tmp_path / "sales.csv"
    src.write_text("region,units,unit_price\nN,2,1.5\nS,1,4\nN,1,1\n", encoding="utf-8")
    out = tmp_path / "out.csv"
    sink = {"kind": "csv", "path": str(out)}
    if from_value:
        sink["from"] = from_value
    comp = _mod.PolarsPipelineComponent(
        asset_name="rev",
        source={"kind": "file", "path": str(src), "format": "csv"},
        operations=[
            {"op": "with_columns", "expressions": {"revenue": "units * unit_price"}},
            {"op": "group_by", "group_by": ["region"], "aggregations": {"revenue": {"col": "revenue", "agg": "sum"}}},
        ],
        sinks=[sink],
    )
    defs = comp.build_defs(None)
    assert dg.materialize(defs.assets, resources={"io_manager": dg.InMemoryIOManager()}).success
    rows = sorted(out.read_text(encoding="utf-8").splitlines()[1:])
    assert rows == ["N,4.0", "S,4.0"]
