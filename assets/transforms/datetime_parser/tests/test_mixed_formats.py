"""With no input_format, values written in different ISO styles all parse (not just the first value's style)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, values, **kw):
    @dg.asset(name="raw")
    def raw():
        return pd.DataFrame({"d": values})

    comp = mod.DatetimeParser(asset_name="out", upstream_asset_key="raw", date_column="d", **kw)
    result = dg.materialize([raw] + list(comp.build_defs(None).assets), resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    return result.output_for_node("out")["d"]


def test_mixed_iso_styles_and_offsets(mod):
    vals = ["2026-09-10T19:26:00.000Z", "2026-10-26T14:16:13-04:00", "2025-03-01T00:00:00Z", None]
    out = _run(mod, vals, timezone="UTC")
    assert out.isna().tolist() == [False, False, False, True]
    assert out.iloc[1] == pd.Timestamp("2026-10-26T18:16:13Z")
    assert str(out.dt.tz) == "UTC"


def test_mixed_offsets_without_timezone_become_utc(mod):
    out = _run(mod, ["2026-10-26T14:16:13-04:00", "2026-09-08T08:19:56-07:00"])
    assert out.tolist() == [pd.Timestamp("2026-10-26T18:16:13Z"), pd.Timestamp("2026-09-08T15:19:56Z")]


def test_explicit_format_still_used(mod):
    out = _run(mod, ["04/01/2026", "05/01/2026"], input_format="%d/%m/%Y")
    assert out.tolist() == [pd.Timestamp("2026-01-04"), pd.Timestamp("2026-01-05")]
