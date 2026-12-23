"""Module-level target functions for PythonCallableAssetComponent tests -- referenced via dotted
'module.path:function_name' strings, so they must be real, importable module-level functions.

Referenced from the test file via `importlib.import_module("assets.infrastructure.python_callable_asset.tests.fixture_callables")`
(not `from . import fixture_callables`) so the module object -- and the mutable CALLS dict it holds --
is the same one `callable_path` resolves to, mirroring the pattern used in
`assets/infrastructure/warm_scheduled_job/tests/_fixtures.py`.
"""
from typing import Any, Dict

CALLS: Dict[str, Any] = {}


def reset():
    CALLS.clear()


def record_args_kwargs(*args, **kwargs):
    CALLS["args"] = args
    CALLS["kwargs"] = kwargs
    return {"args": args, "kwargs": kwargs}


def taskflow_style(upstream_a):
    CALLS["upstream_a"] = upstream_a
    return upstream_a


def wants_nothing():
    CALLS["called"] = True
    return "no-context"


def sleeps_briefly():
    import time
    time.sleep(1.5)
    CALLS["called"] = True
    return "done"


def wants_ds_only(ds):
    CALLS["ds"] = ds
    return ds


def wants_full_context(ds, ds_nodash, ts, logical_date, data_interval_start, data_interval_end, run_id, params, dag_run, ti, Variable, S3Hook):
    CALLS.update(
        ds=ds, ds_nodash=ds_nodash, ts=ts, logical_date=logical_date,
        data_interval_start=data_interval_start, data_interval_end=data_interval_end,
        run_id=run_id, params=params, dag_run_conf=dag_run.conf, ti=ti,
        Variable=Variable, S3Hook=S3Hook,
    )
    return "full-context"


def wants_var_kwargs_catchall(**context):
    CALLS["context_keys"] = sorted(context)
    CALLS["context"] = context
    return sorted(context)


def pulls_xcom(ti):
    CALLS["pulled"] = ti.xcom_pull(task_ids="upstream_a")
    return CALLS["pulled"]


def pulls_undeclared_xcom(ti):
    return ti.xcom_pull(task_ids="not_declared")


def reports_try_number(ti):
    CALLS["try_number"] = ti.try_number
    return ti.try_number


def returns_output(**_):
    import dagster as dg

    return dg.Output({"rows": 3}, metadata={"row_count": 3, "source": "api"})


def returns_materialize_result(**_):
    import dagster as dg

    return dg.MaterializeResult(metadata={"row_count": 7})


def pushes_xcoms(ti):
    ti.xcom_push(key="row_count", value=42)
    ti.xcom_push(key="summary", value={"ok": True, "tables": ["a", "b"]})
    ti.xcom_push(key="when", value=object())  # not JSON-serialisable -> repr
    CALLS["pulled"] = ti.xcom_pull(key="row_count")
    CALLS["pulled_explicit"] = ti.xcom_pull(task_ids=ti.task_id, key="summary")
    return "done"


def pushes_and_returns_output(ti):
    import dagster as dg

    ti.xcom_push(key="extra", value=1)
    return dg.Output("v", metadata={"own": "yes"})


def reads_row_count(row_count):
    CALLS["row_count"] = row_count
    return row_count


# --- outlet_events / previous_metadata / asset_state_store -------------------------------------

class FakeAsset:
    """Stands in for airflow.sdk.Asset / Dataset (only .uri / .name are read)."""

    def __init__(self, name, uri):
        self.name = name
        self.uri = uri


ORDERS = FakeAsset(name="orders/daily", uri="s3://warehouse/orders/daily")


def sets_outlet_extra(*, outlet_events=None):
    outlet_events[ORDERS].extra = {"row_count": 12, "tables": ["a", "b"]}
    outlet_events[ORDERS].extra["source"] = "api"
    outlet_events["s3://other"].extra["note"] = "string-keyed"
    return "done"


def outlet_extra_and_returns_output(outlet_events):
    import dagster as dg

    outlet_events[ORDERS].extra = {"row_count": 1, "own": "from-extra"}
    return dg.Output("v", metadata={"own": "from-output"})


def outlet_extra_via_kwargs(**context):
    context["outlet_events"][ORDERS].extra["ds"] = context["ds"]
    return "done"


def reads_previous_metadata(previous_metadata):
    CALLS.setdefault("previous", []).append(dict(previous_metadata))
    return {"run": len(CALLS["previous"])}


def counts_runs_with_previous_metadata(previous_metadata, outlet_events):
    runs = (previous_metadata.get("total_runs") or 0) + 1
    outlet_events["orders"].extra["total_runs"] = runs
    return runs


def state_store_watermark(asset_state_store=None):
    """example_asset_state_store_producer's `load` task body, near verbatim."""
    state = asset_state_store[ORDERS]
    watermark = state.get("watermark", default="2026-01-01T00:00:00+00:00")
    CALLS.setdefault("watermarks", []).append(watermark)
    state.set("watermark", f"run-{len(CALLS['watermarks'])}")
    state.set("total_runs", state.get("total_runs", default=0) + 1)
    state.set("last_run_summary", {"rows_loaded": 5, "prev_watermark": watermark})
    return 5


# --- cross-run xcom_pull (dag_id / list task_ids / include_prior_dates) ------------------------
def zen_quotes(ti):
    ti.xcom_push(key="count", value=2)
    return [{"q": "Be here now", "a": "Ram Dass"}, {"q": "Less is more", "a": "Mies"}]


def pulls_zen_like_airflow3(**context):
    """Copied Airflow 3 consumer task body, unchanged."""
    quotes = context["ti"].xcom_pull(
        dag_id="raw_zen_quotes", task_ids="raw_zen_quotes", key="return_value", include_prior_dates=True,
    )
    CALLS["quotes"] = quotes
    return len(quotes or [])


def pulls_list_and_keys(ti):
    CALLS["list"] = ti.xcom_pull(dag_id="raw_zen_quotes", task_ids=["raw_zen_quotes", "no_such_task"])
    CALLS["count"] = ti.xcom_pull(dag_id="raw_zen_quotes", task_ids="raw_zen_quotes", key="count")
    CALLS["missing"] = ti.xcom_pull(dag_id="nope", task_ids="nothing", include_prior_dates=True)
    CALLS["missing_default"] = ti.xcom_pull(dag_id="nope", task_ids="nothing", default="dflt")


def pulls_from_job_runs(ti):
    CALLS["from_job"] = ti.xcom_pull(dag_id=CALLS["job_name"], task_ids="src_task", include_prior_dates=True)
    CALLS["from_run"] = ti.xcom_pull(dag_id=CALLS["job_name"], task_ids="src_task", run_id=CALLS["run_id"])


def returns_seven():
    return 7


def pulls_plain_asset(ti):
    CALLS["plain"] = ti.xcom_pull(task_ids="plain_src", include_prior_dates=True)
