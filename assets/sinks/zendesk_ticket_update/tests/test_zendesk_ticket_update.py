"""Zendesk ticket update sink through real Dagster materializations; `requests` is replaced by an in-memory fake."""
import dagster as dg
import pandas as pd
import pytest


def run(mod, df, **attrs):
    @dg.asset(name="drafted_replies")
    def drafted_replies():
        return df

    c = mod.ZendeskTicketUpdateComponent(asset_name="zendesk_updates", upstream_asset_key="drafted_replies", **attrs)
    return dg.materialize([drafted_replies, *c.build_defs(None).assets], raise_on_error=False)


def out(result):
    return result.output_for_node("zendesk_updates")


def meta(result):
    mats = result.asset_materializations_for_node("zendesk_updates")
    return {k: v.value for k, v in mats[0].metadata.items()}


def tickets(fake, *ids, status="open", tags=()):
    for i in ids:
        fake.tickets[i] = {"id": i, "status": status, "tags": list(tags)}


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch, mod):
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    return sleeps


def test_comment_defaults_to_internal_note_and_marker_tag_added(mod, zendesk):
    tickets(zendesk, 1)
    result = run(mod, pd.DataFrame({"ticket_id": [1], "comment": ["Looking into it"]}))
    assert result.success
    (path, body), = zendesk.put_bodies()
    assert path == "/tickets/1.json"
    assert body["comment"] == {"body": "Looking into it", "public": False}
    marker = body["additional_tags"][0]
    assert marker.startswith("dagster-update-")
    o = out(result)
    assert o["status"].tolist() == ["updated"]
    assert o["action"].tolist() == ["internal_note"]
    assert o["comment_public"].tolist() == [False]
    assert o["marker_tag"].tolist() == [marker]
    assert o["ticket_status"].tolist() == ["open"]
    m = meta(result)
    assert (m["updated"], m["internal_notes"], m["public_replies"], m["errors"]) == (1, 1, 0, 0)
    session = zendesk.sessions[0]
    assert session.auth == ("bot@acme.test/token", "zd_test_token")
    assert [c[0] for c in zendesk.calls] == ["GET", "PUT"]


def test_public_column_and_default_public(mod, zendesk):
    tickets(zendesk, 1, 2, 3)
    df = pd.DataFrame({"ticket_id": [1, 2, 3], "comment": ["a", "b", "c"], "public": [True, "internal", None]})
    assert run(mod, df).success
    assert [b["comment"]["public"] for _, b in zendesk.put_bodies()] == [True, False, False]
    zendesk.calls.clear()
    tickets(zendesk, 4)
    assert run(mod, pd.DataFrame({"ticket_id": [4], "comment": ["d"]}), default_public=True).success
    assert zendesk.put_bodies()[0][1]["comment"]["public"] is True


def test_all_fields_mapped_with_custom_column_names(mod, zendesk):
    tickets(zendesk, 7)
    df = pd.DataFrame({
        "tid": ["7"], "reply": ["Fixed!"], "send": ["yes"], "st": ["Solved"], "prio": ["HIGH"],
        "plus": ["vip, escalated"], "minus": [["needs_triage"]], "owner": [12345.0],
        "cf": ['{"360001": "billing", "360002": true}'],
    })
    result = run(mod, df, ticket_id_column="tid", comment_column="reply", public_column="send", status_column="st",
                 priority_column="prio", add_tags_column="plus", remove_tags_column="minus",
                 assignee_id_column="owner", custom_fields_column="cf")
    assert result.success
    _, body = zendesk.put_bodies()[0]
    assert body["comment"] == {"body": "Fixed!", "public": True}
    assert body["status"] == "solved" and body["priority"] == "high"
    assert body["additional_tags"][:2] == ["vip", "escalated"] and body["additional_tags"][2].startswith("dagster-update-")
    assert body["remove_tags"] == ["needs_triage"]
    assert body["assignee_id"] == 12345
    assert body["custom_fields"] == [{"id": 360001, "value": "billing"}, {"id": 360002, "value": True}]
    o = out(result)
    assert o["ticket_status"][0] == "solved"
    assert "public_reply" in o["action"][0] and "status=solved" in o["action"][0]


def test_rows_with_nothing_to_change_are_skipped(mod, zendesk):
    tickets(zendesk, 1, 2)
    df = pd.DataFrame({"ticket_id": [1, 2], "comment": [None, "  "], "status": [None, None]})
    result = run(mod, df)
    assert result.success and zendesk.calls == []
    o = out(result)
    assert o["status"].tolist() == ["skipped_no_changes", "skipped_no_changes"]
    assert o["action"].tolist() == ["none", "none"]


def test_rerun_does_not_double_post(mod, zendesk):
    tickets(zendesk, 1)
    df = pd.DataFrame({"ticket_id": [1], "comment": ["Hello"], "public": [True]})
    assert run(mod, df).success
    result = run(mod, df)
    assert result.success
    assert len(zendesk.put_bodies()) == 1
    assert out(result)["status"].tolist() == ["skipped_already_applied"]
    assert meta(result)["skipped"] == 1


def test_idempotency_key_column_controls_the_marker(mod, zendesk):
    tickets(zendesk, 1)
    df1 = pd.DataFrame({"ticket_id": [1], "comment": ["v1"], "idempotency_key": ["reply-42"]})
    df2 = pd.DataFrame({"ticket_id": [1], "comment": ["v2 reworded"], "idempotency_key": ["reply-42"]})
    assert run(mod, df1).success
    result = run(mod, df2)
    assert len(zendesk.put_bodies()) == 1
    o = out(result)
    assert o["status"].tolist() == ["skipped_already_applied"]
    assert o["idempotency_key"].tolist() == ["reply-42"]
    assert o["marker_tag"][0] == mod.marker_tag_for("reply-42")


def test_duplicate_rows_in_one_run_post_once(mod, zendesk):
    tickets(zendesk, 1)
    result = run(mod, pd.DataFrame({"ticket_id": [1, 1], "comment": ["same", "same"]}))
    assert result.success
    assert len(zendesk.put_bodies()) == 1
    assert out(result)["status"].tolist() == ["updated", "skipped_already_applied"]


def test_marker_can_be_turned_off(mod, zendesk):
    tickets(zendesk, 1)
    df = pd.DataFrame({"ticket_id": [1], "status": ["pending"]})
    assert run(mod, df, record_idempotency_tag=False).success
    assert run(mod, df, record_idempotency_tag=False).success
    bodies = zendesk.put_bodies()
    assert len(bodies) == 2 and all("additional_tags" not in b for _, b in bodies)
    assert [c[0] for c in zendesk.calls] == ["PUT", "PUT"]


def test_dry_run_makes_no_calls_and_needs_no_credentials(mod, zendesk, monkeypatch):
    for var in ("ZENDESK_API_TOKEN", "ZENDESK_SUBDOMAIN", "ZENDESK_EMAIL"):
        monkeypatch.delenv(var)
    df = pd.DataFrame({"ticket_id": [1, 2], "comment": ["x", None], "status": [None, "solved"]})
    result = run(mod, df, dry_run=True)
    assert result.success and zendesk.calls == []
    o = out(result)
    assert o["status"].tolist() == ["dry_run", "dry_run"]
    assert o["action"].tolist() == ["internal_note", "status=solved"]
    m = meta(result)
    assert m["dry_run"] is True and m["internal_notes"] == 1


def test_errors_recorded_and_rest_processed(mod, zendesk):
    tickets(zendesk, 1, 3)
    zendesk.fail_for[3] = (422, {"error": "RecordInvalid", "description": "Status: closed prevents ticket update"})
    df = pd.DataFrame({
        "ticket_id": [1, 2, 3, None, 5, 6],
        "status": ["open", "open", "open", "open", "bogus", None],
        "priority": [None, None, None, None, None, "meh"],
    })
    result = run(mod, df, fail_on_error=False)
    assert result.success
    o = out(result)
    assert o["status"].tolist() == ["updated", "error", "error", "error", "error", "error"]
    assert "HTTP 404" in o["error"][1]
    assert "HTTP 422" in o["error"][2] and "closed prevents" in o["error"][2]
    assert "blank" in o["error"][3]
    assert "status must be one of" in o["error"][4]
    assert "priority must be one of" in o["error"][5]
    assert meta(result)["errors"] == 5


def test_fail_on_error_fails_after_trying_every_row(mod, zendesk):
    tickets(zendesk, 2)
    result = run(mod, pd.DataFrame({"ticket_id": [1, 2], "comment": ["a", "b"]}))
    assert not result.success
    assert [p for p, _ in zendesk.put_bodies()] == ["/tickets/2.json"]


def test_429_waits_for_retry_after(mod, zendesk, no_sleep):
    tickets(zendesk, 1)
    zendesk.rate_limit_next = ["2", "5"]
    result = run(mod, pd.DataFrame({"ticket_id": [1], "comment": ["hi"]}))
    assert result.success
    assert no_sleep == [2.0, 5.0]
    assert out(result)["status"].tolist() == ["updated"]


def test_429_beyond_max_retries_is_an_error_row(mod, zendesk, no_sleep):
    tickets(zendesk, 1)
    zendesk.rate_limit_next = ["1", "1", "1"]
    result = run(mod, pd.DataFrame({"ticket_id": [1], "comment": ["hi"]}), max_retries=1, fail_on_error=False)
    assert result.success
    assert "HTTP 429" in out(result)["error"][0]
    assert no_sleep == [1.0]


def test_custom_fields_as_dict_and_list(mod, zendesk):
    tickets(zendesk, 1, 2)
    df = pd.DataFrame({"ticket_id": [1, 2], "custom_fields": [{"11": "x"}, [{"id": 22, "value": 3}]]})
    assert run(mod, df).success
    assert [b["custom_fields"] for _, b in zendesk.put_bodies()] == [[{"id": 11, "value": "x"}], [{"id": 22, "value": 3}]]


def test_missing_credentials_fail_before_any_call(mod, zendesk, monkeypatch):
    monkeypatch.delenv("ZENDESK_API_TOKEN")
    result = run(mod, pd.DataFrame({"ticket_id": [1], "comment": ["a"]}))
    assert not result.success and zendesk.calls == []


def test_explicit_subdomain_and_email_win_over_env(mod, zendesk):
    tickets(zendesk, 1)
    assert run(mod, pd.DataFrame({"ticket_id": [1], "comment": ["a"]}),
               subdomain="https://other.zendesk.com", email="agent@other.test").success
    assert zendesk.sessions[0].auth == ("agent@other.test/token", "zd_test_token")


def test_default_column_names_are_optional_but_explicit_ones_required(mod, zendesk):
    tickets(zendesk, 1)
    assert run(mod, pd.DataFrame({"ticket_id": [1], "status": ["open"]})).success  # no comment/public/... columns
    result = run(mod, pd.DataFrame({"ticket_id": [1], "status": ["open"]}), comment_column="reply_text")
    assert not result.success
    assert not run(mod, pd.DataFrame({"id": [1]})).success  # ticket id column always required


def test_parsers(mod):
    assert mod.parse_tags("a, b  c,a") == ["a", "b", "c"]
    assert mod.parse_tags('["x", "y"]') == ["x", "y"]
    assert mod.parse_bool("Public") is True and mod.parse_bool("note") is False and mod.parse_bool(None) is None
    with pytest.raises(ValueError):
        mod.parse_bool("maybe")
    assert mod.parse_ticket_id("#42") == 42
    with pytest.raises(ValueError):
        mod.parse_custom_fields("not json")
    k = mod.derive_idempotency_key
    assert k(1, {"status": "open"}) == k(1, {"status": "open"})
    assert len({k(1, {"status": "open"}), k(2, {"status": "open"}), k(1, {"status": "solved"})}) == 3


def test_yaml_shapes_and_catalog_fields(mod):
    c = mod.ZendeskTicketUpdateComponent(asset_name="a", upstream_asset_key=["u"], kinds="support",
                                         tags=["team=support"], owners="team:support")
    spec = next(iter(c.build_defs(None).assets)).specs_by_key[dg.AssetKey("a")]
    assert {"zendesk", "support"} <= set(spec.kinds)
    assert spec.tags["team"] == "support" and spec.group_name == "zendesk"
