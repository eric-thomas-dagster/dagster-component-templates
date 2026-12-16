"""End to end: an event sensor in per-event mode starts a run, and the agent sees the event.

Two routes, both through the REAL sensor components (loaded by path) and a real `dg.materialize`
of the pipeline with the RunRequest's own tags; only litellm.completion is faked:
  * tag route -- the sensor puts the event JSON in `agentic/input`; `{input}` in a prompt becomes it.
  * jsonl_lookup route -- webhook_inbox_receiver writes one shared JSONL; the pipeline's
    `source: {kind: jsonl_lookup}` reads the one event back by the run's `webhook/event_id` tag
    (or its dynamic partition key), with no tag size limit."""
import importlib.util
import json
import pathlib

import dagster as dg
import pytest

_REPO = pathlib.Path(__file__).resolve().parents[4]


def _load_sensor(rel):
    spec = importlib.util.spec_from_file_location(rel.replace("/", "_"), _REPO / rel / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _write_line(path, obj):
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj) + "\n")


def _user_prompt(call):
    return next(m["content"] for m in call["messages"] if m["role"] == "user")


def _llm_step(tmpl):
    return {"id": "triage", "op": "llm_call", "model": "gpt-4o-mini", "api_key_env_var": "OPENAI_API_KEY",
            "prompt_template": tmpl}


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "k")


def _webhook_run_requests(tmp_path, **kw):
    inbox = tmp_path / "inbox.jsonl"
    _write_line(inbox, {"received_at": "t0", "path": "/hook", "body": {"id": "evt-0", "note": "someone else's"}})
    _write_line(inbox, {"received_at": "t1", "path": "/hook", "body": {"id": "evt-1", "invoice": "INV-42", "amount": 99}})
    _write_line(inbox, {"received_at": "t2", "path": "/hook", "body": {"invoice": "INV-43", "amount": 7}})  # no id
    sensor_mod = _load_sensor("sensors/webhook_inbox_sensor")
    comp = sensor_mod.WebhookInboxSensorComponent(sensor_name="wh", inbox_path=str(inbox), job_name="unused",
                                                  per_event_runs=True, **kw)
    result = comp.build_defs(None).sensors[0](dg.build_sensor_context())
    return inbox, result.run_requests


def test_tag_route_webhook_event_reaches_the_prompt(mod, fake_litellm, tmp_path):
    _inbox, rrs = _webhook_run_requests(tmp_path, event_payload_target=["tag"])
    rr = rrs[1]
    pipeline = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "webhook"},
        steps=[_llm_step("Handle this webhook: {input}")], outputs={"assets": ["triage"]})
    fake_litellm.reply("ok")
    assert dg.materialize(pipeline.build_defs(None).assets, tags=rr.tags).success
    prompt = _user_prompt(fake_litellm.calls[0])
    assert prompt.startswith("Handle this webhook: ")
    assert json.loads(prompt[len("Handle this webhook: "):])["body"] == {"id": "evt-1", "invoice": "INV-42", "amount": 99}


def test_tag_route_zendesk_ticket_reaches_the_prompt(mod, fake_litellm, monkeypatch):
    import sys
    import types

    ticket = {"id": 501, "subject": "Refund", "description": "charged twice", "status": "new", "updated_at": "u"}

    class _Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"tickets": [ticket], "end_time": 1}

    monkeypatch.setitem(sys.modules, "requests", types.SimpleNamespace(get=lambda *a, **k: _Resp()))
    monkeypatch.setenv("ZENDESK_API_TOKEN", "t")
    zd = _load_sensor("sensors/zendesk_ticket_sensor").ZendeskTicketSensorComponent(
        sensor_name="zd", asset_keys=["p_triage"], subdomain="acme", email="e", per_event_runs=True,
        event_payload_target=["tag"])
    [rr] = zd.build_defs(None).sensors[0](dg.build_sensor_context()).run_requests
    pipeline = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "ticket"},
        steps=[_llm_step("Ticket {input}")], outputs={"assets": ["triage"]})
    fake_litellm.reply("ok")
    assert dg.materialize(pipeline.build_defs(None).assets, tags=rr.tags).success
    assert json.loads(_user_prompt(fake_litellm.calls[0])[len("Ticket "):]) == ticket


def test_jsonl_lookup_reads_the_runs_own_event_from_the_shared_inbox(mod, fake_litellm, tmp_path):
    inbox, rrs = _webhook_run_requests(tmp_path)  # per-event, no payload in a tag at all
    source = {"kind": "jsonl_lookup", "path": str(inbox), "key": "{tag.webhook/event_id}",
              "match_field": "body.id", "hash_field": "body", "select": "body"}
    pipeline = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source=source, steps=[_llm_step("{text}")], outputs={"assets": ["triage"]})
    for rr, expected in [(rrs[1], {"id": "evt-1", "invoice": "INV-42", "amount": 99}),
                         (rrs[2], {"invoice": "INV-43", "amount": 7})]:  # the id-less one, by its sha256 key
        fake_litellm.reply("ok")
        assert dg.materialize(pipeline.build_defs(None).assets, tags=rr.tags).success
        assert json.loads(_user_prompt(fake_litellm.calls[-1])) == expected


def test_jsonl_lookup_by_dynamic_partition_key(mod, fake_litellm, tmp_path):
    inbox, rrs = _webhook_run_requests(tmp_path, event_payload_target=["dynamic_partition"],
                                       dynamic_partition_name="webhook_events")
    rr = rrs[1]
    pipeline = mod.AgenticPipelineComponent(
        asset_name_prefix="p", partition_type="dynamic", dynamic_partition_name="webhook_events",
        source={"kind": "jsonl_lookup", "path": str(inbox), "match_field": "body.id", "select": "body.invoice"},
        steps=[_llm_step("Invoice {text}")], outputs={"assets": ["triage"]})
    instance = dg.DagsterInstance.ephemeral()
    instance.add_dynamic_partitions("webhook_events", [rr.partition_key])
    fake_litellm.reply("ok")
    assert dg.materialize(pipeline.build_defs(None).assets, instance=instance, partition_key=rr.partition_key,
                          tags=rr.tags).success
    assert _user_prompt(fake_litellm.calls[0]) == "Invoice INV-42"


def test_jsonl_lookup_fails_naming_the_key_when_the_event_is_missing(mod, fake_litellm, tmp_path):
    inbox, _rrs = _webhook_run_requests(tmp_path)
    pipeline = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "jsonl_lookup", "path": str(inbox), "key": "{tag.webhook/event_id}",
                                       "match_field": "body.id"},
        steps=[_llm_step("{text}")], outputs={"assets": ["triage"]})
    with pytest.raises(Exception, match="nope"):
        dg.materialize(pipeline.build_defs(None).assets, tags={"webhook/event_id": "nope"})
    with pytest.raises(Exception, match="unresolved placeholder"):
        dg.materialize(pipeline.build_defs(None).assets)


def test_jsonl_lookup_needs_a_path(mod):
    pipeline = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "jsonl_lookup", "key": "x"},
        steps=[_llm_step("{text}")], outputs={"assets": ["triage"]})
    with pytest.raises(ValueError, match="needs path"):
        pipeline.build_defs(None)
