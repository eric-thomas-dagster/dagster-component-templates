"""The jobs that copy Dagster's event log elsewhere, against a real event log: what ran, including which asset."""
import gzip
import importlib.util
import json
import sys
import types
from pathlib import Path

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parents[1]
ROWS = {"s3": "_serialize_event", "bigquery": "_row", "datadog": "_ddlog", "snowflake": "_row", "splunk": "_hec_event"}


def _module(name):
    spec = importlib.util.spec_from_file_location(f"event_log_{name}", ROOT / f"jobs/event_log_to_{name}_job/component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@dg.asset
def orders():
    return dg.MaterializeResult(metadata={"rows": 1})


@dg.asset_check(asset=orders)
def has_rows():
    return dg.AssetCheckResult(passed=True)


@pytest.mark.parametrize("name", ROWS)
def test_every_kind_of_event_becomes_a_row(name):
    module = _module(name)
    extra = {"datadog": ("service", "env"), "splunk": ("sourcetype", None)}.get(name, ())
    with dg.instance_for_test() as instance:
        dg.materialize([orders, has_rows], instance=instance)
        found = {}
        for kind in module.DEFAULT_EVENT_TYPES:
            for record in instance.get_event_records(dg.EventRecordsFilter(event_type=kind), limit=10):
                found[kind] = json.dumps(getattr(module, ROWS[name])(record, *extra))
    assert "orders" in found[dg.DagsterEventType.ASSET_MATERIALIZATION]
    assert dg.DagsterEventType.PIPELINE_SUCCESS in found


def test_one_reader():
    begin, end = "# BEGIN event log reader", "# END event log reader"
    texts = [(ROOT / f"jobs/event_log_to_{n}_job/component.py").read_text(encoding="utf-8") for n in ROWS]
    assert len({t[t.index(begin):t.index(end)] for t in texts}) == 1


@pytest.mark.parametrize("one_file", [False, True])
def test_s3_job_sends_each_event_once(monkeypatch, one_file, tmp_path):
    sent = []
    client = types.SimpleNamespace(put_object=lambda **k: sent.extend(json.loads(line) for line in gzip.decompress(k["Body"]).splitlines()))
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda *a, **k: client))
    job = list(_module("s3").EventLogToS3JobComponent(job_name="export", bucket="b").build_defs(None).jobs)[0]
    log = {"event_log_storage": {"module": "dagster._core.storage.event_log", "class": "ConsolidatedSqliteEventLogStorage", "config": {"base_dir": str(tmp_path)}}}
    with dg.instance_for_test(overrides=log if one_file else None) as instance:
        dg.materialize([orders], instance=instance)
        assert job.execute_in_process(instance=instance).success
        assert [e["asset_key"] for e in sent if e["event_type"] == "ASSET_MATERIALIZATION"] == ["orders"]
        dg.materialize([orders], instance=instance)
        assert job.execute_in_process(instance=instance).success
    happened = [(e["run_id"], e["event_type"], e["timestamp"]) for e in sent]
    assert len(set(happened)) == len(happened)
    assert [e["asset_key"] for e in sent if e["event_type"] == "ASSET_MATERIALIZATION"] == ["orders", "orders"]
