"""Derived invoke_url (SnapLogic's documented task URL patterns) and the opt-in
for_each_upstream_row mode (Pipeline Execute running the child once per input document).

Only the `requests` HTTP call is faked; nothing talks to SnapLogic.
"""
import threading
import time

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
SnapLogicProjectComponent = mod.SnapLogicProjectComponent


def _asset(defs, name):
    for a in defs.assets:
        if isinstance(a, dg.AssetsDefinition) and name in {k.path[-1] for k in a.keys}:
            return a
    raise AssertionError(name)


class _Resp:
    def __init__(self, status=200, body=None):
        self.status_code = status
        self.text = "boom" if status >= 300 else "{}"
        self._body = body if body is not None else {"msg": "Started Ok"}

    def json(self):
        return dict(self._body)


@pytest.fixture
def real_mode(monkeypatch):
    monkeypatch.setenv("SL_EMAIL", "a@b.com")
    monkeypatch.setenv("SL_PASS", "secret")
    return {"demo_mode": False, "email_env_var": "SL_EMAIL", "password_env_var": "SL_PASS"}


# ---- derived invoke_url ----
def test_triggered_url_derived_from_component_level_names():
    c = SnapLogicProjectComponent(org="acme", project_space="hr", project="loads",
                                  tasks=[{"name": "Workday_Load"}])
    assert c._task_invoke_url(c.tasks[0]) == \
        "https://elastic.snaplogic.com/api/1/rest/slsched/feed/acme/hr/loads/Workday_Load"


def test_ultra_url_and_base_url_override_and_encoding():
    c = SnapLogicProjectComponent(
        org="acme", project_space="hr", invoke_base_url="https://pod.example.com/",
        tasks=[
            {"name": "Ultra Task", "task_type": "ultra", "project": "rt"},
            {"name": "t2", "project": "p", "project_space": "other",
             "invoke_base_url": "https://groundplex.local:8084"},
        ],
    )
    assert c._task_invoke_url(c.tasks[0]) == \
        "https://pod.example.com/api/1/rest/feed-master/queue/acme/hr/rt/Ultra%20Task"
    assert c._task_invoke_url(c.tasks[1]) == \
        "https://groundplex.local:8084/api/1/rest/slsched/feed/acme/other/p/t2"


def test_explicit_invoke_url_wins():
    c = SnapLogicProjectComponent(org="acme", project_space="hr", project="loads",
                                  tasks=[{"name": "t", "invoke_url": "https://copied/from/ui"}])
    assert c._task_invoke_url(c.tasks[0]) == "https://copied/from/ui"


def test_missing_url_and_names_is_a_clear_error():
    with pytest.raises(Exception, match="set invoke_url, or project_space"):
        SnapLogicProjectComponent(org="acme", project_space="hr", tasks=[{"name": "t"}])


def test_bad_task_type_rejected():
    with pytest.raises(Exception, match="triggered\\|ultra"):
        SnapLogicProjectComponent(org="acme", project_space="s", project="p",
                                  tasks=[{"name": "t", "task_type": "scheduled"}])


def test_derived_url_is_invoked_and_in_metadata(monkeypatch, real_mode):
    calls = []
    import requests
    monkeypatch.setattr(requests, "request", lambda m, url, **kw: calls.append(url) or _Resp())
    c = SnapLogicProjectComponent(org="acme", project_space="hr", project="loads",
                                  tasks=[{"name": "Workday_Load"}], **real_mode)
    a = _asset(c.build_defs(None), "Workday_Load")
    expected = "https://elastic.snaplogic.com/api/1/rest/slsched/feed/acme/hr/loads/Workday_Load"
    assert a.specs_by_key[a.key].metadata["snaplogic/invoke_url"] == expected
    assert dg.materialize([a]).success
    assert calls == [expected]


# ---- for_each_upstream_row ----
def _per_row_defs(upstream_value, monkeypatch, real_mode, responder=None, **task_kw):
    calls = []
    lock = threading.Lock()

    def _fake(method, url, **kw):
        with lock:
            calls.append(dict(kw.get("params") or kw.get("json") or {}))
        return responder(kw) if responder else _Resp()

    import requests
    monkeypatch.setattr(requests, "request", _fake)

    @dg.asset(key=["staging", "orders"])
    def orders():
        return upstream_value

    task = {"name": "child", "invoke_url": "https://x/child", "for_each_upstream_row": True,
            "upstream_asset_key": "staging/orders", **task_kw}
    c = SnapLogicProjectComponent(org="acme", tasks=[task], **real_mode)
    return orders, _asset(c.build_defs(None), "child"), calls


def _mat(assets, **kw):
    return dg.materialize(assets, resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False, **kw)


def test_default_is_one_invocation_unchanged(monkeypatch, real_mode):
    calls = []
    import requests
    monkeypatch.setattr(requests, "request", lambda m, url, **kw: calls.append(url) or _Resp())
    c = SnapLogicProjectComponent(org="acme", tasks=[{"name": "t", "invoke_url": "https://x/t"}], **real_mode)
    a = _asset(c.build_defs(None), "t")
    assert not a.node_def.input_defs or all(i.name != "snaplogic_upstream_rows" for i in a.node_def.input_defs)
    assert dg.materialize([a]).success
    assert calls == ["https://x/t"]


def test_dataframe_rows_each_invoke_with_all_columns(monkeypatch, real_mode):
    df = pd.DataFrame([{"id": 1, "region": "eu"}, {"id": 2, "region": "us"}, {"id": 3, "region": None}])
    orders, child, calls = _per_row_defs(df, monkeypatch, real_mode,
                                         invoke_params={"static": "s", "region": "default"})
    res = _mat([orders, child])
    assert res.success
    assert calls == [
        {"static": "s", "region": "eu", "id": "1"},
        {"static": "s", "region": "us", "id": "2"},
        {"static": "s", "region": "", "id": "3"},
    ]
    md = res.asset_materializations_for_node(child.node_def.name)[0].metadata
    assert md["snaplogic/row_count"].value == 3
    assert md["snaplogic/invocations_succeeded"].value == 3
    inv = md["snaplogic/invocations"].value
    assert [r["status"] for r in inv] == ["succeeded"] * 3
    assert inv[0]["response"]["msg"] == "Started Ok"


def test_list_of_dicts_with_params_from_columns_and_run_config(monkeypatch, real_mode):
    rows = [{"id": 1, "secret": "x", "batch": "row"}, {"id": 2, "secret": "y", "batch": "row"}]
    orders, child, calls = _per_row_defs(rows, monkeypatch, real_mode, params_from_columns=["id", "batch"])
    res = _mat([orders, child], run_config={"ops": {child.op.name: {"config": {"params": {"batch": "rc", "run": "7"}}}}})
    assert res.success
    # row values win over run-config params; columns not listed are not sent
    assert calls == [{"batch": "row", "run": "7", "id": "1"}, {"batch": "row", "run": "7", "id": "2"}]


def test_upstream_key_in_deps_is_not_duplicated(monkeypatch, real_mode):
    orders, child, _ = _per_row_defs([], monkeypatch, real_mode, deps=["staging/orders", "other/x"])
    spec = child.specs_by_key[child.key]
    dep_keys = [d.asset_key for d in spec.deps]
    assert dep_keys.count(dg.AssetKey(["staging", "orders"])) == 1
    assert dg.AssetKey(["other", "x"]) in dep_keys


def test_empty_upstream_invokes_nothing(monkeypatch, real_mode):
    orders, child, calls = _per_row_defs(pd.DataFrame({"id": []}), monkeypatch, real_mode)
    res = _mat([orders, child])
    assert res.success and calls == []


def _fail_on_id(bad):
    return lambda kw: _Resp(500) if (kw.get("params") or {}).get("id") == bad else _Resp()


def test_fail_fast_stops_at_first_failure(monkeypatch, real_mode):
    rows = [{"id": i} for i in range(1, 5)]
    orders, child, calls = _per_row_defs(rows, monkeypatch, real_mode, responder=_fail_on_id("2"))
    res = _mat([orders, child])
    assert not res.success
    assert [c["id"] for c in calls] == ["1", "2"]
    failure = [e for e in res.all_events if e.event_type_value == "STEP_FAILURE"][0]
    err = failure.step_failure_data.user_failure_data
    assert "remaining rows skipped" in failure.step_failure_data.error.message
    assert err.metadata["snaplogic/invocations_skipped"].value == 2


def test_no_fail_fast_runs_every_row_then_fails(monkeypatch, real_mode):
    rows = [{"id": i} for i in range(1, 5)]
    orders, child, calls = _per_row_defs(rows, monkeypatch, real_mode, responder=_fail_on_id("2"), fail_fast=False)
    res = _mat([orders, child])
    assert not res.success
    assert [c["id"] for c in calls] == ["1", "2", "3", "4"]
    failure = [e for e in res.all_events if e.event_type_value == "STEP_FAILURE"][0]
    inv = failure.step_failure_data.user_failure_data.metadata["snaplogic/invocations"].value
    assert [r["status"] for r in inv] == ["succeeded", "failed", "succeeded", "succeeded"]


def test_max_concurrency_runs_in_parallel(monkeypatch, real_mode):
    state = {"now": 0, "peak": 0}
    lock = threading.Lock()

    def _slow(kw):
        with lock:
            state["now"] += 1
            state["peak"] = max(state["peak"], state["now"])
        time.sleep(0.15)
        with lock:
            state["now"] -= 1
        return _Resp()

    rows = [{"id": i} for i in range(6)]
    orders, child, calls = _per_row_defs(rows, monkeypatch, real_mode, responder=_slow, max_concurrency=3)
    res = _mat([orders, child])
    assert res.success
    assert len(calls) == 6
    assert 1 < state["peak"] <= 3
    inv = res.asset_materializations_for_node(child.node_def.name)[0].metadata["snaplogic/invocations"].value
    assert [r["row"] for r in inv] == list(range(6))  # reported in row order


def test_poll_mode_per_row_in_demo_mode():
    @dg.asset(key=["staging", "orders"])
    def orders():
        return [{"id": 1}, {"id": 2}]

    c = SnapLogicProjectComponent(org="acme", default_execution_mode="poll", tasks=[{
        "name": "child", "invoke_url": "https://x/child", "for_each_upstream_row": True,
        "upstream_asset_key": "staging/orders"}])
    child = _asset(c.build_defs(None), "child")
    res = _mat([orders, child])
    assert res.success
    inv = res.asset_materializations_for_node(child.node_def.name)[0].metadata["snaplogic/invocations"].value
    assert [r["final_state"] for r in inv] == ["Completed", "Completed"]


def test_validation_rules():
    with pytest.raises(Exception, match="needs upstream_asset_key"):
        SnapLogicProjectComponent(org="a", tasks=[{"name": "t", "invoke_url": "u", "for_each_upstream_row": True}])
    with pytest.raises(Exception, match="max_concurrency: 1"):
        SnapLogicProjectComponent(org="a", default_execution_mode="poll", tasks=[{
            "name": "t", "invoke_url": "u", "for_each_upstream_row": True,
            "upstream_asset_key": "x", "max_concurrency": 2}])
    with pytest.raises(Exception, match="max_concurrency must be"):
        SnapLogicProjectComponent(org="a", tasks=[{
            "name": "t", "invoke_url": "u", "for_each_upstream_row": True,
            "upstream_asset_key": "x", "max_concurrency": 0}])


def test_rows_from_upstream_shapes():
    assert mod._rows_from_upstream({"a": 1}) == [{"a": 1}]
    assert mod._rows_from_upstream(None) == []
    assert mod._rows_from_upstream(pd.DataFrame([{"a": float("nan")}])) == [{"a": None}]
    with pytest.raises(dg.Failure):
        mod._rows_from_upstream("nope")
