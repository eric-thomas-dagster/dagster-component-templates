"""match (whole / any_part / beginning), case_sensitive, replace_multiple and mode append (Alteryx Find Replace)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


LOOKUP = pd.DataFrame({"find": ["st", "Rd"], "repl": ["Street", "Road"], "kind": ["S", "R"]})


def _run(mod, values, **kw):
    @dg.asset(name="main")
    def _m():
        return pd.DataFrame({"addr": values})

    @dg.asset(name="lk")
    def _l():
        return LOOKUP

    defs = mod.FindReplace(asset_name="out", upstream_asset_key="main", lookup_asset_key="lk",
                           lookup_key_column="find", lookup_value_column="repl", target_column="addr", **kw).build_defs(load_context=None)
    result = dg.materialize([_m, _l, *defs.assets])
    assert result.success
    return result.asset_value("out")


def test_whole_default_unchanged(mod):
    assert _run(mod, ["st", "Main st"])["addr"].tolist() == ["Street", "Main st"]


def test_any_part_case_insensitive(mod):
    out = _run(mod, ["1 Main ST", "2 Oak rd", None, "none"], match="any_part", case_sensitive=False)
    assert out["addr"].tolist()[:2] == ["1 Main Street", "2 Oak Road"]
    assert pd.isna(out["addr"].iloc[2]) and out["addr"].iloc[3] == "none"


def test_any_part_replace_multiple(mod):
    out = _run(mod, ["st Rd st"], match="any_part", replace_multiple=True)
    assert out["addr"].tolist() == ["Street Road Street"]
    out = _run(mod, ["st Rd st"], match="any_part")
    assert out["addr"].tolist() == ["Street Rd st"]


def test_beginning(mod):
    out = _run(mod, ["stop", "best"], match="beginning", output_column="o")
    assert out["o"].tolist() == ["Streetop", "best"]


def test_append_mode(mod):
    out = _run(mod, ["x Rd", "nothing"], match="any_part", mode="append", append_columns=["kind", "repl"])
    assert out["addr"].tolist() == ["x Rd", "nothing"]
    assert out["kind"].tolist()[0] == "R" and out["repl"].tolist()[0] == "Road"
    assert pd.isna(out["kind"].iloc[1])
