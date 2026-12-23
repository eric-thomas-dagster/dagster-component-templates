"""hitl_site_gate: requests filed into the site's store, decisions written back as the same approval token the Slack,
Teams and file channels write. The store is SQLite here (the same SQL runs on the site's Postgres); a "site vote" is
simulated by writing the rows api/hitl.js writes (static_site's own tests run that function under node)."""
import importlib.util
import json
import pathlib
import uuid
from datetime import datetime, timedelta, timezone

import dagster as dg
import pytest

from .conftest import load_component_module

HERE = pathlib.Path(__file__).resolve().parent
ASSETS = HERE.parent.parent


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def store(tmp_path, monkeypatch):
    url = f"sqlite:///{(tmp_path / 'hitl.db').as_posix()}"
    monkeypatch.setenv("HITL_DATABASE_URL", url)
    return url


def _gate_mod():
    spec = importlib.util.spec_from_file_location("hag_for_hitl", ASSETS / "human_approval_gate" / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _comp(mod, tmp_path, **kw):
    attrs = dict(asset_name="report_review", upstream_asset_key="weekly_report", approval_dir=str(tmp_path / "approvals"))
    attrs.update(kw)
    return mod.HitlSiteGateComponent(**attrs)


def site_vote(mod, eng, rid, actor, action, *, reason="", answer=None, edited_output=None):
    """What api/hitl.js does for one vote: insert the event; with enough votes, set the decision."""
    from sqlalchemy import text
    at = datetime.now(timezone.utc).isoformat()
    with eng.begin() as c:
        c.execute(text("INSERT INTO hitl_events (id, request_id, at, actor, action, reason, answer, edited_output, channel) "
                       "VALUES (:i, :r, :at, :a, :act, :re, :an, :ed, 'site')"),
                  {"i": uuid.uuid4().hex, "r": rid, "at": at, "a": actor, "act": action, "re": reason, "an": answer, "ed": edited_output})
        row = mod.get_request(c, "hitl_requests", rid)
        votes = [v for v in mod._votes(c, "hitl_events", rid) if v["action"] == action]
        if len(votes) >= row["required_approvers"]:
            c.execute(text("UPDATE hitl_requests SET status = :s, decided_by = :b, decided_at = :at, reason = :re, answer = :an, "
                           "edited_output = :ed WHERE id = :id"),
                      {"s": "approved" if action == "approve" else "rejected", "b": ",".join(v["actor"] for v in votes), "at": at,
                       "re": reason, "an": answer, "ed": edited_output, "id": rid})


def _row(mod, eng, rid):
    with eng.begin() as c:
        return mod.get_request(c, "hitl_requests", rid)


def _events(eng, rid):
    from sqlalchemy import text
    with eng.begin() as c:
        return [r[0] for r in c.execute(text("SELECT action FROM hitl_events WHERE request_id = :r ORDER BY at"), {"r": rid})]


def test_posted_asset_files_a_request(mod, tmp_path, store):
    comp = _comp(mod, tmp_path, question="Ship {asset}?", choices=["ship|Ship it", "hold"], approvers=["a@x.com", "@y.com"],
                 timeout_hours=4, run_url_base="https://o.dagster.cloud/prod", site_url="https://hitl.example.com")

    @dg.asset(name="weekly_report")
    def weekly_report():
        return {"text": "Revenue up 4%", "rows": 12}

    defs = dg.Definitions.merge(dg.Definitions(assets=[weekly_report]), comp.build_defs(None))
    res = dg.materialize([weekly_report, defs.get_assets_def("report_review_posted")])
    assert res.success
    eng = mod._engine(store)
    row = _row(mod, eng, "report_review:default")
    assert row["status"] == "pending" and row["kind"] == "gate" and row["question"] == "Ship weekly_report?"
    assert json.loads(row["context"])["rows"] == 12 and row["context_format"] == "json"
    assert json.loads(row["choices"]) == [{"value": "ship", "label": "Ship it"}, {"value": "hold", "label": "hold"}]
    assert json.loads(row["approvers"]) == ["a@x.com", "@y.com"] and row["deadline"]
    assert row["run_url"].startswith("https://o.dagster.cloud/prod/runs/")
    assert _events(eng, "report_review:default") == ["requested"]


def test_site_decision_becomes_the_gates_token_and_the_edit_goes_downstream(mod, tmp_path, store):
    comp = _comp(mod, tmp_path, allow_edit=True, answer_mode="optional", required_approvers=2)
    eng = comp._db()
    assert mod.file_request(eng, "hitl_requests", "hitl_events", comp.gate_request("default", "Dear customers, ...")) == "created"
    site_vote(mod, eng, "report_review:default", "a@x.com", "approve", reason="ok")
    assert comp.tick(eng)["actions"] == []                      # 1 of 2: nothing written yet
    site_vote(mod, eng, "report_review:default", "b@x.com", "approve", reason="fine", answer="send Monday",
              edited_output="Dear customers, (edited)")
    out = comp.tick(eng)
    assert out["rerun"] == [""] and "token written" in out["actions"][0]
    tok = json.loads((tmp_path / "approvals" / "default.json").read_text(encoding="utf-8"))
    assert tok["approved"] is True and tok["approver"] == "a@x.com,b@x.com" and tok["source"] == "hitl_site_gate"
    assert tok["answer"] == "send Monday" and tok["edited_output"] == "Dear customers, (edited)"
    assert [v["by"] for v in tok["votes"]] == ["a@x.com", "b@x.com"]
    assert _row(mod, eng, "report_review:default")["applied_at"]
    assert _events(eng, "report_review:default")[-1] == "applied"
    assert comp.tick(eng)["actions"] == []                      # written once

    # The unchanged HumanApprovalGateComponent reads that token like any other channel's, and passes the edit on.
    gate = _gate_mod().HumanApprovalGateComponent(asset_name="report_gate", upstream_asset_key="weekly_report",
                                                  approval_dir=str(tmp_path / "approvals"))

    @dg.asset(name="weekly_report")
    def weekly_report():
        return "Dear customers, ..."

    gdefs = gate.build_defs(None)
    res = dg.materialize([weekly_report, *gdefs.assets])
    assert res.success
    assert res.output_for_node("report_gate") == "Dear customers, (edited)"
    md = res.get_asset_materialization_events()[-1].materialization.metadata
    assert md["approver"].value == "a@x.com,b@x.com" and md["answer"].value == "send Monday" and md["edited"].value is True


def test_reject_and_timeout(mod, tmp_path, store):
    comp = _comp(mod, tmp_path, timeout_hours=1, on_timeout="reject")
    eng = comp._db()
    mod.file_request(eng, "hitl_requests", "hitl_events", comp.gate_request("2026-12-01", "x", partition_key="2026-12-01"))
    site_vote(mod, eng, "report_review:2026-12-01", "a@x.com", "reject", reason="numbers are off")
    assert comp.tick(eng)["rerun"] == ["2026-12-01"]
    tok = json.loads((tmp_path / "approvals" / "2026-12-01.json").read_text(encoding="utf-8"))
    assert tok["approved"] is False and tok["reason"] == "numbers are off"

    req = comp.gate_request("2026-12-02", "y", partition_key="2026-12-02")
    req["deadline"] = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    mod.file_request(eng, "hitl_requests", "hitl_events", req)
    comp.tick(eng)
    tok = json.loads((tmp_path / "approvals" / "2026-12-02.json").read_text(encoding="utf-8"))
    assert tok["approved"] is False and tok["approver"] == "timeout"
    assert "timeout" in _events(eng, "report_review:2026-12-02")


def test_answer_from_another_channel_clears_the_site(mod, tmp_path, store):
    comp = _comp(mod, tmp_path)
    eng = comp._db()
    mod.file_request(eng, "hitl_requests", "hitl_events", comp.gate_request("default", "x"))
    (tmp_path / "approvals").mkdir()
    (tmp_path / "approvals" / "default.json").write_text(json.dumps(
        {"approved": True, "approver": "U123", "reason": "Slack quorum reached", "source": "slack_approval_gate"}), encoding="utf-8")
    assert comp.tick(eng)["actions"] == ["default: resolved elsewhere"]
    row = _row(mod, eng, "report_review:default")
    assert row["status"] == "resolved_elsewhere" and row["decided_by"] == "U123"
    assert json.loads((tmp_path / "approvals" / "default.json").read_text(encoding="utf-8"))["source"] == "slack_approval_gate"   # untouched


def test_reopen_after_token_deleted(mod, tmp_path, store):
    comp = _comp(mod, tmp_path)
    eng = comp._db()
    mod.file_request(eng, "hitl_requests", "hitl_events", comp.gate_request("default", "v1"))
    site_vote(mod, eng, "report_review:default", "a@x.com", "approve")
    comp.tick(eng)
    (tmp_path / "approvals" / "default.json").unlink()
    assert mod.file_request(eng, "hitl_requests", "hitl_events", comp.gate_request("default", "v2")) == "reopened"
    row = _row(mod, eng, "report_review:default")
    assert row["status"] == "pending" and row["context"] == "v2" and row["decided_by"] is None
    assert _events(eng, "report_review:default") == ["requested", "approve", "applied", "reopened"]


def _pending(tmp_path, key, fp, **extra):
    d = tmp_path / "approvals" / "pending"
    d.mkdir(parents=True, exist_ok=True)
    rec = {"step": "send", "key": key, "fingerprint": fp, "summary": "Send 3 refunds", "preview": "refund #1 ...",
           "expires_at": None, "on_timeout": "reject",
           "approve_by_writing": {"path": f"{key}.json", "json": {"approved": True, "approver": "<you>", "reason": "<why>",
                                                                  "fingerprint": fp, "approved_at": "<iso timestamp>"}}}
    rec.update(extra)
    (d / f"{key}.json").write_text(json.dumps(rec), encoding="utf-8")


def test_agentic_pipeline_target(mod, tmp_path, store):
    comp = _comp(mod, tmp_path, target="agentic_pipeline", upstream_asset_key=None, answer_mode="optional")
    eng = comp._db()
    _pending(tmp_path, "inv-7", "fp1")
    assert comp.tick(eng)["actions"] == ["inv-7: created"]
    row = _row(mod, eng, "report_review:inv-7")
    assert row["kind"] == "agentic" and row["fingerprint"] == "fp1" and row["question"] == "Send 3 refunds"
    site_vote(mod, eng, "report_review:inv-7", "a@x.com", "approve", reason="checked", answer="only #1 and #2")
    comp.tick(eng)
    tok = json.loads((tmp_path / "approvals" / "inv-7.json").read_text(encoding="utf-8"))
    assert tok["approved"] is True and tok["fingerprint"] == "fp1" and tok["approver"] == "a@x.com" and tok["answer"] == "only #1 and #2"
    assert comp.tick(eng)["actions"] == []                      # token matches the record: nothing to file

    # The record changes (new fingerprint) after a decision but before the watcher ran: not written, marked stale,
    # and filed again on the next tick.
    _pending(tmp_path, "inv-8", "fpA")
    comp.tick(eng)
    site_vote(mod, eng, "report_review:inv-8", "a@x.com", "approve")
    _pending(tmp_path, "inv-8", "fpB")
    comp.tick(eng)
    assert not (tmp_path / "approvals" / "inv-8.json").exists()
    assert _row(mod, eng, "report_review:inv-8")["status"] in ("stale", "pending")
    comp.tick(eng)
    row = _row(mod, eng, "report_review:inv-8")
    assert row["status"] == "pending" and row["fingerprint"] == "fpB"

    # The pipeline resolves or expires the record itself: the request is withdrawn.
    (tmp_path / "approvals" / "pending" / "inv-8.json").unlink()
    comp.tick(eng)
    assert _row(mod, eng, "report_review:inv-8")["status"] == "withdrawn"


def test_watcher_sensor_reruns_the_gate(mod, tmp_path, store):
    comp = _comp(mod, tmp_path, rerun_asset_key="report_gate", partition_type="static", partition_values=["a", "b"])
    defs = comp.build_defs(None)
    sensor = defs.sensors[0]
    assert sensor.name == "report_review_watcher"
    eng = comp._db()
    mod.file_request(eng, "hitl_requests", "hitl_events", comp.gate_request("a", "x", partition_key="a"))
    with dg.instance_for_test() as inst:
        assert isinstance(next(iter(sensor(dg.build_sensor_context(instance=inst)))), dg.SkipReason)
        site_vote(mod, eng, "report_review:a", "a@x.com", "approve")
        reqs = list(sensor(dg.build_sensor_context(instance=inst)))
    assert len(reqs) == 1 and reqs[0].partition_key == "a" and reqs[0].asset_selection == [dg.AssetKey("report_gate")]


def test_validation(mod, tmp_path):
    with pytest.raises(ValueError, match="upstream_asset_key"):
        _comp(mod, tmp_path, upstream_asset_key=None).build_defs(None)
    with pytest.raises(ValueError, match="impossible quorum"):
        _comp(mod, tmp_path, approvers=["a@x.com"], required_approvers=2).build_defs(None)
    with pytest.raises(ValueError, match="NAME"):
        _comp(mod, tmp_path, db_url_env_var="postgresql://u:p@h/db").build_defs(None)
    with pytest.raises(ValueError, match="table"):
        _comp(mod, tmp_path, requests_table="x; drop").build_defs(None)
    _comp(mod, tmp_path, approvers=["@x.com"], required_approvers=3).build_defs(None)   # a domain can supply any number


def test_drift_agentic_contract_and_site_columns(mod):
    def block(path):
        s = path.read_text(encoding="utf-8")
        return s[s.index("def _approve_pending_record"):s.index("# END agentic-pipeline approval contract")]
    assert block(HERE.parent / "component.py") == block(ASSETS / "slack_approval_gate" / "component.py")
    site = (ASSETS.parent / "sinks" / "static_site" / "component.py").read_text(encoding="utf-8")
    i = site.index("HITL_REQUEST_COLUMNS = (")
    cols = eval(site[site.index("(", i):site.index(")", i) + 1])  # noqa: S307 -- a literal tuple from our own source
    assert tuple(cols) == mod.REQUEST_COLUMNS


def test_deliver_run_writes_the_token_inside_the_run(mod, tmp_path, store):
    """Dagster+ Serverless: sensors and runs don't share a disk, so the watcher launches a run and the token is
    written in it, right before the gate (which deps on {asset_name}_decision) reads it."""
    comp = _comp(mod, tmp_path, deliver="run", rerun_asset_key=["report_gate", "email_report"], partition_type="static",
                 partition_values=["a", "b"])
    defs = comp.build_defs(None)
    eng = comp._db()
    mod.file_request(eng, "hitl_requests", "hitl_events", comp.gate_request("a", "draft", partition_key="a"))
    site_vote(mod, eng, "report_review:a", "a@x.com", "approve", reason="ok", edited_output="draft (edited)")
    with dg.instance_for_test() as inst:
        reqs = list(defs.sensors[0](dg.build_sensor_context(instance=inst)))
    assert not (tmp_path / "approvals" / "a.json").exists()            # the sensor wrote nothing
    assert len(reqs) == 1 and reqs[0].partition_key == "a"
    assert reqs[0].asset_selection == [dg.AssetKey("report_review_decision"), dg.AssetKey("report_gate"), dg.AssetKey("email_report")]
    assert reqs[0].run_key.startswith("report_review:a:")

    gate = _gate_mod().HumanApprovalGateComponent(asset_name="report_gate", upstream_asset_key="weekly_report",
                                                  approval_dir=str(tmp_path / "approvals"), deps=["report_review_decision"],
                                                  partition_type="static", partition_values=["a", "b"])

    @dg.asset(name="weekly_report", partitions_def=dg.StaticPartitionsDefinition(["a", "b"]))
    def weekly_report():
        return "draft"

    res = dg.materialize([weekly_report, defs.get_assets_def("report_review_decision"), *gate.build_defs(None).assets], partition_key="a")
    assert res.success and res.output_for_node("report_gate") == "draft (edited)"
    assert _row(mod, eng, "report_review:a")["applied_at"]
    assert comp.tick(eng)["runs"] == []                                 # applied: not launched again

    with pytest.raises(ValueError, match="deliver: run"):
        _comp(mod, tmp_path, deliver="run").build_defs(None)
