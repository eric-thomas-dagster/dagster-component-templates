"""dag_run_conf_overrides_params + param_schema (Airflow 2's conf-overrides-params default and
`Param(type=...)` validation). Real dg.materialize() throughout; the run conf is the real run tag."""
import importlib
import json

import dagster as dg
import pytest

from .conftest import load_component_module

FIXTURES_PATH = "assets.infrastructure.python_callable_asset.tests.fixture_callables"


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fx():
    m = importlib.import_module(FIXTURES_PATH)
    m.reset()
    return m


def _run(mod, conf=None, raise_on_error=True, **kw):
    kw.setdefault("callable_path", f"{FIXTURES_PATH}:wants_var_kwargs_catchall")
    component = mod.PythonCallableAssetComponent(asset_key="d/t", context_mode="airflow", **kw)
    asset_def = component.build_defs(context=None).assets[0]
    tags = {"airflow/dag_run_conf": json.dumps(conf)} if conf is not None else None
    return dg.materialize(
        [asset_def], resources={"io_manager": dg.InMemoryIOManager()}, tags=tags,
        raise_on_error=raise_on_error,
    )


def _failure_text(result):
    return " ".join(str(e.event_specific_data.error.message) for e in result.all_events if e.is_step_failure)


def test_conf_overrides_params_key_by_key_by_default(mod, fx):
    assert _run(mod, conf={"limit": 50, "extra": "x"}, params={"limit": 10, "table": "orders"}).success
    ctx = fx.CALLS["context"]
    assert ctx["params"] == {"limit": 50, "table": "orders", "extra": "x"}
    assert ctx["dag_run"].conf == {"limit": 50, "extra": "x"}  # raw conf unchanged


def test_conf_override_reaches_jinja_params(mod, fx):
    assert _run(
        mod, conf={"x": "from-conf"}, params={"x": "static"},
        callable_path=f"{FIXTURES_PATH}:record_args_kwargs", kwargs={"a": "{{ params.x }}"},
    ).success
    assert fx.CALLS["kwargs"]["a"] == "from-conf"


def test_override_can_be_turned_off(mod, fx):
    assert _run(mod, conf={"limit": 50}, params={"limit": 10}, dag_run_conf_overrides_params=False).success
    assert fx.CALLS["context"]["params"] == {"limit": 10}
    assert fx.CALLS["context"]["dag_run"].conf == {"limit": 50}


def test_no_conf_tag_leaves_params_unchanged(mod, fx):
    assert _run(mod, params={"limit": 10}).success
    assert fx.CALLS["context"]["params"] == {"limit": 10}


def test_param_schema_wrong_type_from_conf_fails_with_clear_error(mod, fx):
    result = _run(
        mod, conf={"limit": "fifty"}, params={"limit": 10},
        param_schema={"limit": "integer"}, raise_on_error=False,
    )
    assert not result.success
    msg = _failure_text(result)
    assert "param 'limit'='fifty' is str, expected type integer" in msg
    assert "context" not in fx.CALLS  # the callable never ran


def test_param_schema_dict_spec_enum_minimum_and_default(mod, fx):
    schema = {
        "limit": {"type": "integer", "minimum": 1, "maximum": 100},
        "env": {"type": "string", "enum": ["dev", "prod"], "default": "dev"},
        "note": ["string", "null"],
    }
    assert _run(mod, conf={"limit": 5}, params={"limit": 10}, param_schema=schema).success
    assert fx.CALLS["context"]["params"] == {"limit": 5, "env": "dev"}

    fx.reset()
    bad = _run(mod, conf={"limit": 500, "env": "qa"}, params={"limit": 10}, param_schema=schema, raise_on_error=False)
    assert not bad.success
    msg = _failure_text(bad)
    assert "above maximum 100" in msg and "is not one of ['dev', 'prod']" in msg


def test_param_schema_missing_required_param_fails(mod, fx):
    result = _run(mod, params={}, param_schema={"run_date": "string"}, raise_on_error=False)
    assert not result.success
    assert "param 'run_date' has no value and no default" in _failure_text(result)


def test_param_schema_static_wrong_type_fails_at_load_time(mod):
    with pytest.raises(Exception, match="expected type boolean"):
        mod.PythonCallableAssetComponent(
            asset_key="d/t", callable_path=f"{FIXTURES_PATH}:wants_nothing", context_mode="airflow",
            params={"full_refresh": "yes"}, param_schema={"full_refresh": "boolean"},
        )


def test_param_schema_rejects_unknown_type_and_keys(mod):
    with pytest.raises(Exception, match="unknown type 'int'"):
        mod.PythonCallableAssetComponent(
            asset_key="d/t", callable_path=f"{FIXTURES_PATH}:wants_nothing", param_schema={"x": "int"},
        )
    with pytest.raises(Exception, match="unsupported key"):
        mod.PythonCallableAssetComponent(
            asset_key="d/t", callable_path=f"{FIXTURES_PATH}:wants_nothing",
            param_schema={"x": {"type": "string", "const": "a"}},
        )


def test_boolean_is_not_an_integer(mod):
    assert mod._param_errors("n", True, {"type": "integer"})
    assert not mod._param_errors("n", 3, {"type": "number"})
    assert not mod._param_errors("n", 3.0, {"type": "integer"})


def test_param_schema_format_date(mod):
    assert not mod._param_errors("d", "2024-01-31", {"type": "string", "format": "date"})
    assert mod._param_errors("d", "31/01/2024", {"type": "string", "format": "date"})
