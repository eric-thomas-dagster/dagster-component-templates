"""Real, committed tests for PipesPythonAssetComponent.

external_python mode tests run a REAL dagster_pipes-aware script under the CURRENT interpreter
(sys.executable already has dagster-pipes installed) -- a real, fast, full round trip, no
mocking of Dagster Pipes itself.

virtualenv mode's real venv-creation path is exercised once end-to-end (slower: a real `venv.create`
+ `pip install dagster-pipes`) to prove the mechanism genuinely works; the hash-based reuse/rebuild
decision is also tested in isolation against `_ensure_venv` directly, without real venv/pip calls,
since that's pure logic.
"""
import sys

import dagster as dg
import pytest

from .conftest import FIXTURE_CHECK_SCRIPT, FIXTURE_SCRIPT, FIXTURE_SLOW_SCRIPT, FIXTURES_CALLABLE_PATH, REPO_ROOT


def _materialize(mod, **attrs):
    component = mod.PipesPythonAssetComponent(asset_name="t", script_path=FIXTURE_SCRIPT, **attrs)
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})


def _materialize_callable(mod, callable_path, **attrs):
    attrs.setdefault("mode", "external_python")
    attrs.setdefault("python_executable", sys.executable)
    attrs.setdefault("env_vars", {"PYTHONPATH": REPO_ROOT})
    component = mod.PipesPythonAssetComponent(asset_name="t", callable_path=callable_path, **attrs)
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)


# --- callable_path mode (real subprocess, real function, no pickling) --------------------

def test_callable_path_runs_the_real_function_and_reports_return_value_as_metadata(mod):
    result = _materialize_callable(mod, f"{FIXTURES_CALLABLE_PATH}:add_one", extras={"n": 41})
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["result"].value == 42


def test_callable_path_falls_back_to_repr_for_unserializable_return_value(mod):
    result = _materialize_callable(mod, f"{FIXTURES_CALLABLE_PATH}:returns_unserializable")
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert "_NotJSON" in md["result"].value


def test_callable_path_resolves_via_python_executable_env_var(mod, monkeypatch):
    monkeypatch.setenv("MY_PY_INTERP", sys.executable)
    component = mod.PipesPythonAssetComponent(
        asset_name="t", callable_path=f"{FIXTURES_CALLABLE_PATH}:add_one",
        mode="external_python", python_executable_env_var="MY_PY_INTERP",
        env_vars={"PYTHONPATH": REPO_ROOT}, extras={"n": 1},
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert result.asset_materializations_for_node("t")[0].metadata["result"].value == 2


def test_callable_path_rejects_non_callable_target(mod):
    with pytest.raises(Exception, match="non-callable"):
        mod.PipesPythonAssetComponent(
            asset_name="t", callable_path=f"{FIXTURES_CALLABLE_PATH}:NOT_CALLABLE",
            mode="external_python", python_executable=sys.executable,
        )


def test_requires_exactly_one_of_script_path_or_callable_path(mod):
    with pytest.raises(Exception, match="script_path.*callable_path|callable_path.*script_path"):
        mod.PipesPythonAssetComponent(asset_name="t", mode="external_python", python_executable=sys.executable)
    with pytest.raises(Exception, match="script_path.*callable_path|callable_path.*script_path"):
        mod.PipesPythonAssetComponent(
            asset_name="t", script_path=FIXTURE_SCRIPT, callable_path=f"{FIXTURES_CALLABLE_PATH}:add_one",
            mode="external_python", python_executable=sys.executable,
        )


def test_requires_exactly_one_of_python_executable_or_env_var(mod):
    with pytest.raises(Exception, match="python_executable"):
        mod.PipesPythonAssetComponent(asset_name="t", script_path=FIXTURE_SCRIPT, mode="external_python")
    with pytest.raises(Exception, match="python_executable"):
        mod.PipesPythonAssetComponent(
            asset_name="t", script_path=FIXTURE_SCRIPT, mode="external_python",
            python_executable=sys.executable, python_executable_env_var="SOME_VAR",
        )


# --- external_python mode (real, fast) ---------------------------------------------------

def test_external_python_runs_the_real_script_under_the_given_interpreter(mod):
    result = _materialize(mod, mode="external_python", python_executable=sys.executable)
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["python_path"].value == sys.executable


def test_external_python_passes_args_and_extras(mod):
    result = _materialize(
        mod, mode="external_python", python_executable=sys.executable,
        args=["--flag", "value"], extras={"echo": "hello-extras"},
    )
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["args"].value == ["--flag", "value"]
    assert md["extras_echo"].value == "hello-extras"


def test_no_pool_by_default(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", script_path=FIXTURE_SCRIPT, mode="external_python", python_executable=sys.executable,
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.op.pool is None


def test_pool_wires_through(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", script_path=FIXTURE_SCRIPT, mode="external_python", python_executable=sys.executable,
        pool="pipes_slots",
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.op.pool == "pipes_slots"


def test_retry_policy_wires_through(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", script_path=FIXTURE_SCRIPT, mode="external_python", python_executable=sys.executable,
        retry_policy_max_retries=3, retry_policy_delay_seconds=2, retry_policy_backoff="linear",
    )
    asset_def = component.build_defs(context=None).assets[0]
    rp = asset_def.op.retry_policy
    assert rp is not None and rp.max_retries == 3 and rp.delay == 2


def test_timeout_seconds_fails_a_slow_script(mod):
    import time
    component = mod.PipesPythonAssetComponent(
        asset_name="t", script_path=FIXTURE_SLOW_SCRIPT, mode="external_python",
        python_executable=sys.executable, timeout_seconds=0.1,
    )
    asset_def = component.build_defs(context=None).assets[0]
    start = time.monotonic()
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert not result.success
    assert time.monotonic() - start < 1


def test_external_python_requires_python_executable(mod):
    with pytest.raises(Exception, match="python_executable"):
        mod.PipesPythonAssetComponent(asset_name="t", script_path=FIXTURE_SCRIPT, mode="external_python")


def test_external_python_rejects_requirements(mod):
    with pytest.raises(Exception, match="requirements"):
        mod.PipesPythonAssetComponent(
            asset_name="t", script_path=FIXTURE_SCRIPT, mode="external_python",
            python_executable=sys.executable, requirements=["requests"],
        )


def test_virtualenv_mode_rejects_python_executable(mod):
    with pytest.raises(Exception, match="python_executable"):
        mod.PipesPythonAssetComponent(
            asset_name="t", script_path=FIXTURE_SCRIPT, mode="virtualenv",
            python_executable=sys.executable,
        )


# --- virtualenv mode: _ensure_venv's reuse/rebuild logic, in isolation --------------------

class _FakeLog:
    def info(self, *a, **k):
        pass


def test_ensure_venv_rebuilds_when_no_prior_venv_exists(mod, tmp_path, monkeypatch):
    import os
    created = []
    monkeypatch.setattr(mod, "subprocess", type("S", (), {"run": staticmethod(lambda *a, **k: created.append(a))})())

    def _fake_create(path, **k):
        os.makedirs(path, exist_ok=True)
        created.append(("venv.create", path))

    import venv as real_venv
    monkeypatch.setattr(real_venv, "create", _fake_create)
    venv_path = str(tmp_path / "myvenv")
    python_bin = mod._ensure_venv(venv_path, ["requests"], reuse=True, log=_FakeLog())
    assert any(c[0] == "venv.create" for c in created if isinstance(c, tuple))
    assert python_bin == mod._venv_python_path(venv_path)


def test_ensure_venv_reuses_when_requirements_hash_matches(mod, tmp_path, monkeypatch):
    venv_path = tmp_path / "myvenv"
    python_bin = mod._venv_python_path(str(venv_path))
    import os
    os.makedirs(os.path.dirname(python_bin), exist_ok=True)
    open(python_bin, "w", encoding="utf-8").close()
    req_hash = mod.hashlib.sha256("\n".join(sorted(["requests"])).encode("utf-8")).hexdigest()
    with open(venv_path / ".requirements_hash", "w", encoding="utf-8") as f:
        f.write(req_hash)

    rebuilt = []
    monkeypatch.setattr(mod.subprocess, "run", lambda *a, **k: rebuilt.append(a))
    import venv as real_venv
    monkeypatch.setattr(real_venv, "create", lambda path, **k: rebuilt.append(("venv.create", path)))

    result_bin = mod._ensure_venv(str(venv_path), ["requests"], reuse=True, log=_FakeLog())
    assert result_bin == python_bin
    assert rebuilt == []  # reused, nothing rebuilt


def test_ensure_venv_rebuilds_when_requirements_hash_changes(mod, tmp_path, monkeypatch):
    venv_path = tmp_path / "myvenv"
    python_bin = mod._venv_python_path(str(venv_path))
    import os
    os.makedirs(os.path.dirname(python_bin), exist_ok=True)
    open(python_bin, "w", encoding="utf-8").close()
    with open(venv_path / ".requirements_hash", "w", encoding="utf-8") as f:
        f.write("stale-hash-from-different-requirements")

    rebuilt = []
    monkeypatch.setattr(mod.subprocess, "run", lambda *a, **k: rebuilt.append(a))
    import venv as real_venv
    monkeypatch.setattr(real_venv, "create", lambda path, **k: rebuilt.append(("venv.create", path)))

    mod._ensure_venv(str(venv_path), ["requests"], reuse=True, log=_FakeLog())
    assert any(c[0] == "venv.create" for c in rebuilt if isinstance(c, tuple))


def test_ensure_venv_always_rebuilds_when_reuse_is_false(mod, tmp_path, monkeypatch):
    venv_path = tmp_path / "myvenv"
    python_bin = mod._venv_python_path(str(venv_path))
    import os
    os.makedirs(os.path.dirname(python_bin), exist_ok=True)
    open(python_bin, "w", encoding="utf-8").close()
    req_hash = mod.hashlib.sha256("\n".join(sorted(["requests"])).encode("utf-8")).hexdigest()
    with open(venv_path / ".requirements_hash", "w", encoding="utf-8") as f:
        f.write(req_hash)

    rebuilt = []
    monkeypatch.setattr(mod.subprocess, "run", lambda *a, **k: rebuilt.append(a))
    import venv as real_venv
    monkeypatch.setattr(real_venv, "create", lambda path, **k: rebuilt.append(("venv.create", path)))

    mod._ensure_venv(str(venv_path), ["requests"], reuse=False, log=_FakeLog())
    assert any(c[0] == "venv.create" for c in rebuilt if isinstance(c, tuple))


# --- virtualenv mode: one real end-to-end venv build (slow, but real) ---------------------

def test_virtualenv_mode_real_end_to_end(mod, tmp_path):
    result = _materialize(
        mod, mode="virtualenv", venv_path=str(tmp_path / "venv"), requirements=[],
    )
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["python_path"].value.startswith(str(tmp_path / "venv"))


# --- partitions_def: the real reported gap (ZKB's FixedIncomeAnalyticsComponent subclass) ---

def test_partition_key_reaches_the_subprocess_via_extras(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", callable_path=f"{FIXTURES_CALLABLE_PATH}:echo_partition_key",
        mode="external_python", python_executable=sys.executable,
        env_vars={"PYTHONPATH": REPO_ROOT},
        partition_type="daily", partition_start="2024-01-01",
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize(
        [asset_def], resources={"io_manager": dg.InMemoryIOManager()}, partition_key="2024-01-02",
    )
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["result"].value["partition_key"] == "2024-01-02"


def test_multi_axis_partitions_build_correctly(mod):
    """date x currency, the exact shape ZKB needed (daily and date x ccy)."""
    component = mod.PipesPythonAssetComponent(
        asset_name="t", script_path=FIXTURE_SCRIPT,
        partition_dimensions=[
            {"name": "date", "type": "daily", "start": "2024-01-01"},
            {"name": "ccy", "type": "static", "values": ["USD", "EUR"]},
        ],
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert isinstance(asset_def.partitions_def, dg.MultiPartitionsDefinition)


def test_unpartitioned_behavior_is_unchanged_when_no_partition_fields_set(mod):
    result = _materialize(mod, mode="external_python", python_executable=sys.executable)
    assert result.success
    assert result.asset_materializations_for_node("t")[0].metadata["python_path"] is not None


# --- check_specs: real Pipes-reported checks, from a hand-written script and from callable_path ---

def test_hand_written_script_reports_a_real_check_via_report_asset_check(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", script_path=FIXTURE_CHECK_SCRIPT,
        mode="external_python", python_executable=sys.executable,
        check_specs=[{"name": "calibration_ok", "blocking": True}],
        extras={"rmse": 0.1},
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    check_result = result.get_asset_check_evaluations()[0]
    assert check_result.check_name == "calibration_ok"
    assert check_result.passed is True


def test_hand_written_script_reports_a_real_failing_check(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", script_path=FIXTURE_CHECK_SCRIPT,
        mode="external_python", python_executable=sys.executable,
        check_specs=[{"name": "calibration_ok", "blocking": False}],
        extras={"rmse": 0.9},
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    check_result = result.get_asset_check_evaluations()[0]
    assert check_result.passed is False


def test_callable_path_checks_and_metadata_shape_reports_both(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", callable_path=f"{FIXTURES_CALLABLE_PATH}:report_checks_and_metadata",
        mode="external_python", python_executable=sys.executable,
        env_vars={"PYTHONPATH": REPO_ROOT},
        check_specs=[{"name": "calibration_ok"}],
        extras={"rmse": 0.1},
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["rmse"].value == 0.1
    check_result = result.get_asset_check_evaluations()[0]
    assert check_result.passed is True


def test_callable_path_plain_dict_return_is_unchanged_back_compat(mod):
    """A function returning a plain dict with no 'metadata'/'checks' keys must behave EXACTLY
    as before: the whole dict becomes materialization metadata under 'result'."""
    result = _materialize_callable(mod, f"{FIXTURES_CALLABLE_PATH}:add_one", extras={"n": 10})
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["result"].value == 11


# --- config_schema: per-run config (editable at launch time), merged into extras ---

def test_config_schema_values_merge_into_extras_reaching_the_subprocess(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", callable_path=f"{FIXTURES_CALLABLE_PATH}:echo_run_config",
        mode="external_python", python_executable=sys.executable,
        env_vars={"PYTHONPATH": REPO_ROOT},
        config_schema={
            "vol_shock": {"type": "float", "default": 0.0},
            "scenario_id": {"type": "str", "default": "base"},
        },
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize(
        [asset_def], resources={"io_manager": dg.InMemoryIOManager()},
        run_config={"ops": {"t": {"config": {"vol_shock": 0.25, "scenario_id": "stress"}}}},
    )
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["result"].value == {"vol_shock": 0.25, "scenario_id": "stress"}


def test_config_schema_defaults_apply_when_run_config_omitted(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", callable_path=f"{FIXTURES_CALLABLE_PATH}:echo_run_config",
        mode="external_python", python_executable=sys.executable,
        env_vars={"PYTHONPATH": REPO_ROOT},
        config_schema={"vol_shock": {"type": "float", "default": 0.0}, "scenario_id": {"type": "str", "default": "base"}},
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["result"].value == {"vol_shock": 0.0, "scenario_id": "base"}


def test_extras_key_is_overridden_by_a_same_named_config_schema_value(mod):
    component = mod.PipesPythonAssetComponent(
        asset_name="t", callable_path=f"{FIXTURES_CALLABLE_PATH}:echo_run_config",
        mode="external_python", python_executable=sys.executable,
        env_vars={"PYTHONPATH": REPO_ROOT},
        extras={"scenario_id": "from_extras"},
        config_schema={"scenario_id": {"type": "str", "default": "from_config_default"}},
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["result"].value["scenario_id"] == "from_config_default"
