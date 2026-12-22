"""return_check_value: Airflow PokeReturnValue(is_done, xcom_value) -> the asset's value.

Real dg.materialize() with an InMemoryIOManager; the value the asset stored is read back
from the IO manager, so this checks what downstream assets would actually receive."""
import importlib
import sys
from pathlib import Path

import dagster as dg
import pytest

_repo_root = Path(__file__).resolve()
for _parent in _repo_root.parents:
    if (_parent / "manifest.json").exists():
        _repo_root = _parent
        break
if str(_repo_root) not in sys.path:
    sys.path.insert(0, str(_repo_root))

FIXTURES_PATH = "assets.infrastructure.wait_until_asset.tests.fixture_callables"


@pytest.fixture()
def fx():
    m = importlib.import_module(FIXTURES_PATH)
    m.reset()
    return m


def _run(mod, fn, **kw):
    component = mod.WaitUntilAssetComponent(
        asset_name="t", condition="callable", callable_path=f"{FIXTURES_PATH}:{fn}",
        poll_seconds=0.01, timeout_seconds=5, **kw,
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    return result.output_for_node(asset_def.node_def.name, "result")


@pytest.mark.parametrize(
    "fn,expected",
    [
        ("poke_object_after_n_calls", {"rows": 3}),
        ("poke_dict_after_n_calls", "s3://bucket/ready.csv"),
        ("poke_tuple_after_n_calls", [1, 2, 3]),
        ("plain_value_after_n_calls", "found-it"),
    ],
)
def test_return_check_value_becomes_asset_value(mod, fx, fn, expected):
    fx.reset(true_after=3)
    assert _run(mod, fn, return_check_value=True) == expected
    assert fx.STATE["calls"] == 3  # not-done returns kept polling


def test_default_returns_none_even_when_callable_returns_a_value(mod, fx):
    fx.reset(true_after=2)
    assert _run(mod, "plain_value_after_n_calls") is None
    assert fx.STATE["calls"] == 2


def test_is_done_object_is_judged_by_is_done_without_the_flag(mod, fx):
    """An is_done object is always truthy as a Python object; it must not end the wait early."""
    fx.reset(true_after=3)
    assert _run(mod, "poke_object_after_n_calls") is None
    assert fx.STATE["calls"] == 3


def test_return_check_value_needs_callable_condition(mod):
    with pytest.raises(Exception, match="return_check_value"):
        mod.WaitUntilAssetComponent(asset_name="t", condition="delay", delay_seconds=1, return_check_value=True)
