"""retry_backoff: exponential (default) / linear / fixed (constant delay, backoff=None); anything
else is rejected at load time."""
import importlib

import dagster as dg
import pytest
from pydantic import ValidationError

from .conftest import materialize

FIXTURES_PATH = "assets.transforms.dynamic_fanout_asset.tests.fixture_callables"


@pytest.fixture()
def fx():
    m = importlib.import_module(FIXTURES_PATH)
    m.reset()
    return m


def _component(mod, **overrides):
    attrs = dict(
        asset_name="fanout",
        discover_callable_path=f"{FIXTURES_PATH}:discover_static",
        process_callable_path=f"{FIXTURES_PATH}:double",
        retry_max_retries=2,
        retry_delay_seconds=5,
    )
    attrs.update(overrides)
    return mod.DynamicFanoutAssetComponent(**attrs)


def _retry_policies(component):
    (asset_def,) = component.build_defs(context=None).assets
    return [nd.retry_policy for nd in asset_def.node_def.iterate_op_defs() if nd.retry_policy is not None]


@pytest.mark.parametrize(
    "value, backoff, delays",
    [
        ("exponential", dg.Backoff.EXPONENTIAL, [5, 15, 35]),
        ("linear", dg.Backoff.LINEAR, [5, 10, 15]),
        ("fixed", None, [5, 5, 5]),
        ("FIXED", None, [5, 5, 5]),
    ],
)
def test_retry_policy_produced(mod, value, backoff, delays):
    (policy,) = _retry_policies(_component(mod, retry_backoff=value))
    assert policy.max_retries == 2
    assert policy.delay == 5
    assert policy.backoff is backoff
    assert [policy.calculate_delay(n) for n in (1, 2, 3)] == delays


def test_default_stays_exponential(mod):
    c = _component(mod)
    assert c.retry_backoff == "exponential"
    (policy,) = _retry_policies(c)
    assert policy.backoff is dg.Backoff.EXPONENTIAL


@pytest.mark.parametrize("bad", ["constant", "expo", ""])
def test_unknown_backoff_rejected(mod, bad):
    with pytest.raises(ValidationError, match="retry_backoff must be one of"):
        _component(mod, retry_backoff=bad)


def test_fixed_backoff_retries_for_real(mod, fx):
    c = _component(
        mod, process_callable_path=f"{FIXTURES_PATH}:flaky_double", retry_backoff="fixed",
        retry_max_retries=1, retry_delay_seconds=None,
    )
    result = materialize(c)
    assert result.success
    assert fx.CALLS["attempts"] == {1: 2, 2: 2, 3: 2}
