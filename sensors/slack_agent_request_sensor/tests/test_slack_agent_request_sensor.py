"""Real, committed tests for SlackAgentRequestSensorComponent -- mocks only the Slack client
(same convention as slack_run_request_sensor's own tests), exercises the real sensor function
via dg.build_sensor_context()."""
import importlib.util
import json
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("slack_agent_request_sensor_component", _HERE / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

SlackAgentRequestSensorComponent = mod.SlackAgentRequestSensorComponent


@pytest.fixture()
def chat_agent_asset():
    @dg.asset(key=dg.AssetKey(["chat_agent"]))
    def chat_agent():
        return "ok"
    return chat_agent


def _component(**overrides):
    defaults = dict(
        sensor_name="ask_dagster", slack_channel_id="C1", asset_selection=["chat_agent"], default_status="RUNNING",
    )
    defaults.update(overrides)
    return SlackAgentRequestSensorComponent(**defaults)


def _msg(ts, user, text, thread_ts=None, subtype=None, bot_id=None):
    m = {"ts": ts, "user": user, "text": text}
    if thread_ts:
        m["thread_ts"] = thread_ts
    if subtype:
        m["subtype"] = subtype
    if bot_id:
        m["bot_id"] = bot_id
    return m


class _FakeClient:
    def __init__(
        self, *, root_messages=None, replies_by_thread=None, bot_user_id="UBOT", email_by_user=None,
        history_fail=None, chat_post_fail=None, history_rate_limited=False, rate_limited_threads=None,
    ):
        self.root_messages = root_messages or []
        self.replies_by_thread = replies_by_thread or {}
        self.bot_user_id = bot_user_id
        self.email_by_user = email_by_user or {}
        self.history_fail = history_fail
        self.chat_post_fail = chat_post_fail
        self.history_rate_limited = history_rate_limited
        self.rate_limited_threads = rate_limited_threads or set()
        self._ts_counter = 0
        self.calls = {"history": [], "replies": [], "reactions": [], "chat_post": []}

    def auth_test(self):
        return {"ok": True, "user_id": self.bot_user_id}

    def conversations_history(self, channel, oldest, limit, cursor=None):
        self.calls["history"].append({"channel": channel, "oldest": oldest})
        if self.history_rate_limited:
            return {"ok": False, "error": "ratelimited", "response_metadata": {"retry_after": 7}}
        if self.history_fail:
            return {"ok": False, "error": self.history_fail}
        return {"ok": True, "messages": self.root_messages}

    def conversations_replies(self, channel, ts, oldest, limit):
        self.calls["replies"].append({"ts": ts, "oldest": oldest})
        if ts in self.rate_limited_threads:
            return {"ok": False, "error": "ratelimited", "response_metadata": {"retry_after": 3}}
        return {"ok": True, "messages": self.replies_by_thread.get(ts, [])}

    def users_info(self, user):
        return {"ok": True, "user": {"profile": {"email": self.email_by_user.get(user)}}}

    def reactions_add(self, **kwargs):
        self.calls["reactions"].append(kwargs)
        return {"ok": True}

    def chat_postMessage(self, **kwargs):
        self.calls["chat_post"].append(kwargs)
        if self.chat_post_fail:
            return {"ok": False, "error": self.chat_post_fail}
        self._ts_counter += 1
        return {"ok": True, "ts": f"placeholder.{self._ts_counter}"}


def _ctx(cursor_dict=None):
    return dg.build_sensor_context(cursor=json.dumps(cursor_dict) if cursor_dict is not None else None)


# --- construction / validation -----------------------------------------------------------

def test_asset_selection_empty_match_raises_clear_error(chat_agent_asset):
    component = _component(asset_selection="tag:nope=nope")  # a DSL string with no sibling context resolves to no matches
    with pytest.raises(ValueError, match="matched no assets"):
        component.build_defs(context=None)


def test_invalid_default_status_rejected(chat_agent_asset):
    component = _component(default_status="bogus")
    with pytest.raises(ValueError, match="default_status"):
        component.build_defs(context=None)


# --- use_in_process_executor conflict detection (at sensor-evaluation time) ------------------

def test_use_in_process_executor_raises_when_job_has_pinned_executor(monkeypatch, chat_agent_asset):
    """A code location that pins a non-default executor (e.g. multiprocess_executor) rejects the
    in_process run_config this sensor sends -- detected here, at sensor-evaluation time, instead
    of only once a doomed run actually starts."""
    from dagster import multiprocess_executor

    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: (_ for _ in ()).throw(AssertionError("should not reach Slack auth")))
    repo = dg.Definitions(assets=[chat_agent_asset], executor=multiprocess_executor).get_repository_def()
    ctx = dg.build_sensor_context(repository_def=repo)
    with pytest.raises(ValueError, match="multiprocess"):
        sensor_def(ctx)


def test_use_in_process_executor_false_skips_the_conflict_check(monkeypatch, chat_agent_asset):
    from dagster import multiprocess_executor

    component = _component(use_in_process_executor=False)
    sensor_def = component.build_defs(context=None).sensors[0]
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: _FakeClient())
    repo = dg.Definitions(assets=[chat_agent_asset], executor=multiprocess_executor).get_repository_def()
    ctx = dg.build_sensor_context(repository_def=repo, cursor=json.dumps({"last_ts": "100.000", "threads": {}}))
    result = sensor_def(ctx)  # no error -- the pinned executor only matters when use_in_process_executor=true
    assert isinstance(result, dg.SensorResult) and not result.run_requests


def test_default_executor_job_passes_the_conflict_check(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: _FakeClient())
    repo = dg.Definitions(assets=[chat_agent_asset]).get_repository_def()  # no executor pinned
    ctx = dg.build_sensor_context(repository_def=repo, cursor=json.dumps({"last_ts": "100.000", "threads": {}}))
    result = sensor_def(ctx)
    assert isinstance(result, dg.SensorResult) and not result.run_requests


# --- skip_in_branch_deployments ---------------------------------------------------------------

def test_skips_in_branch_deployment_by_default(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: (_ for _ in ()).throw(AssertionError("should not reach Slack auth")))
    monkeypatch.setenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT", "1")
    result = sensor_def(_ctx())
    assert isinstance(result, dg.SkipReason)
    assert "branch deployment" in result.skip_message


def test_skip_in_branch_deployments_false_still_runs(monkeypatch, chat_agent_asset):
    component = _component(skip_in_branch_deployments=False)
    sensor_def = component.build_defs(context=None).sensors[0]
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: _FakeClient())
    monkeypatch.setenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT", "1")
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert isinstance(result, dg.SensorResult) and not result.run_requests


def test_no_repository_def_skips_the_conflict_check_rather_than_blocking(monkeypatch, chat_agent_asset):
    """context.repository_def is unavailable in some decoupled test contexts (dg.build_sensor_context()
    with no definitions/repository_def passed) -- fail-open on inability to introspect, not on a
    conflict we can't actually detect."""
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: _FakeClient())
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert isinstance(result, dg.SensorResult) and not result.run_requests


# --- trigger_mode: mention (default) ------------------------------------------------------

def test_mention_triggers_a_run_unmentioned_message_does_not(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[
        _msg("100.001", "U1", "<@UBOT> what jobs failed today?"),
        _msg("100.002", "U2", "just chatting, no mention"),
    ], email_by_user={"U1": "jane@co.com"})
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert [(r.run_key, r.tags["slack/user"]) for r in result.run_requests] == [("ask_dagster:C1:100.001", "jane@co.com")]
    cursor = json.loads(result.cursor)
    assert cursor["channels"]["C1"]["last_ts"] == "100.002"
    assert cursor["channels"]["C1"]["threads"] == {"100.001": "100.001"}


def test_bot_and_subtype_and_self_messages_are_never_candidates(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[
        _msg("100.001", "UBOT", "<@UBOT> I am the bot, ignore me"),  # from the bot itself
        _msg("100.002", "U1", "<@UBOT> hi", bot_id="B1"),  # bot_id set -- integration message
        _msg("100.003", "U1", "<@UBOT> hi", subtype="channel_join"),
    ])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert result.run_requests == []


# --- trigger_mode: dm / all ----------------------------------------------------------------

def test_all_mode_matches_every_message_without_a_mention(monkeypatch, chat_agent_asset):
    component = _component(trigger_mode="all")
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "no mention here at all")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert len(result.run_requests) == 1


# --- follow_up_threads ----------------------------------------------------------------------

def test_follow_up_reply_in_a_tracked_thread_triggers_without_a_mention(monkeypatch, chat_agent_asset):
    # follow_up_window_minutes=None: this test's synthetic cursor timestamp ("100.001", a tiny
    # epoch value) would otherwise look billions of seconds old against a REAL time.time() and
    # get excluded by the window filter -- real Slack ts values are actual epoch seconds, so this
    # is a test-fixture artifact, not something the window filter should special-case for.
    component = _component(follow_up_window_minutes=None)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(
        root_messages=[],
        replies_by_thread={"100.001": [_msg("100.005", "U1", "a follow-up question", thread_ts="100.001")]},
        email_by_user={"U1": "jane@co.com"},
    )
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"last_ts": "100.002", "threads": {"100.001": "100.001"}}))
    assert [(r.run_key, r.tags["slack/thread_ts"], r.tags["slack/message_ts"]) for r in result.run_requests] == [
        ("ask_dagster:C1:100.005", "100.001", "100.005"),
    ]
    assert client.calls["replies"] == [{"ts": "100.001", "oldest": "100.001"}]
    cursor = json.loads(result.cursor)
    assert cursor["channels"]["C1"]["threads"]["100.001"] == "100.005"  # advanced so the same reply isn't reprocessed


def test_follow_up_threads_false_ignores_replies_entirely(monkeypatch, chat_agent_asset):
    component = _component(follow_up_threads=False)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.002", "threads": {"100.001": "100.001"}}))
    assert result.run_requests == []
    assert client.calls["replies"] == []


def test_a_reply_under_the_bots_own_message_counts_only_when_asked_for(monkeypatch, chat_agent_asset):
    report = _msg("100.0", "UBOT", "This run failed.", bot_id="B1")
    others = _msg("101.0", "UOTHER", "Another bot's news", bot_id="B2")
    reply = _msg("105.0", "U1", "why?", thread_ts="100.0")
    replies = {"100.0": [report, reply, _msg("106.0", "UBOT", "Because", thread_ts="100.0", bot_id="B1")], "101.0": [_msg("107.0", "U1", "nice", thread_ts="101.0")]}
    start = {"last_ts": "50.0", "threads": {}}

    def tick(cursor, roots, **settings):
        client = _FakeClient(root_messages=roots, replies_by_thread=replies)
        monkeypatch.setattr(mod, "_get_slack_client", lambda *_: client)
        defs = _component(follow_up_window_minutes=None, **settings).build_defs(context=None)
        result = list(defs.sensors)[0](_ctx(cursor))
        return result.run_requests or [], json.loads(result.cursor), client

    assert tick(start, [report, others])[0] == []
    runs, cursor, client = tick(start, [report, others], follow_up_own_messages=True)
    assert [(r.tags["slack/thread_ts"], r.tags["slack/message_ts"]) for r in runs] == [("100.0", "105.0")]
    assert [c["ts"] for c in client.calls["replies"]] == ["100.0"]
    # Later the message is no longer new, but its thread is still followed, and the same reply isn't answered twice.
    replies["100.0"].append(_msg("110.0", "U2", "and now?", thread_ts="100.0"))
    runs, cursor, _ = tick(cursor, [], follow_up_own_messages=True)
    assert [r.tags["slack/message_ts"] for r in runs] == ["110.0"]
    assert tick(cursor, [], follow_up_own_messages=True)[0] == []


def test_known_threads_limit_default_is_10(chat_agent_asset):
    assert _component().known_threads_limit == 10


def test_history_rate_limited_skips_the_tick_with_a_clear_message(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(history_rate_limited=True)
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    # a rate-limited (or failed) channel's own history fetch is now isolated per-channel --
    # one bad channel must never abort the whole tick when other channels are configured --
    # so this always comes back as a SensorResult (never a bare SkipReason) with the note
    # folded into skip_reason, and that channel's cursor position is simply left unchanged
    # (retried next tick) rather than the whole poll being silently dropped.
    assert result.run_requests == []
    assert "rate-limited" in result.skip_reason.skip_message
    assert "7" in result.skip_reason.skip_message  # retry_after surfaced
    cursor = json.loads(result.cursor)
    assert cursor["channels"]["C1"]["last_ts"] == "100.000"  # unchanged -- retried next tick


def test_thread_rate_limited_stops_polling_remaining_threads_this_tick(monkeypatch, chat_agent_asset):
    now = __import__("time").time()
    thread_a, thread_b = f"{now - 1:.3f}", f"{now - 2:.3f}"  # thread_a is more recently active -> polled first
    component = _component(follow_up_window_minutes=None)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(
        root_messages=[], rate_limited_threads={thread_a},
        replies_by_thread={thread_b: [_msg(f"{now:.3f}", "U1", "a follow-up", thread_ts=thread_b)]},
    )
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": f"{now:.3f}", "threads": {thread_a: thread_a, thread_b: thread_b}}))
    assert isinstance(result, dg.SensorResult)  # the tick itself doesn't crash/fail
    assert client.calls["replies"] == [{"ts": thread_a, "oldest": thread_a}]  # thread_b never polled
    assert result.run_requests == []


def test_follow_up_window_minutes_excludes_a_stale_thread(monkeypatch, chat_agent_asset):
    now = __import__("time").time()
    thread_ts = f"{now - 7200:.3f}"  # last reply 2 hours ago -- outside the default 60-minute window
    reply_ts = f"{now - 7100:.3f}"
    component = _component()  # follow_up_window_minutes defaults to 60
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[], replies_by_thread={thread_ts: [_msg(reply_ts, "U1", "late reply", thread_ts=thread_ts)]})
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": f"{now:.3f}", "threads": {thread_ts: thread_ts}}))
    assert client.calls["replies"] == []  # never polled -- outside the window
    assert result.run_requests == []


def test_follow_up_window_minutes_none_polls_regardless_of_age(monkeypatch, chat_agent_asset):
    now = __import__("time").time()
    thread_ts = f"{now - 7200:.3f}"
    reply_ts = f"{now - 7100:.3f}"
    component = _component(follow_up_window_minutes=None)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[], replies_by_thread={thread_ts: [_msg(reply_ts, "U1", "late reply", thread_ts=thread_ts)]})
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": f"{now:.3f}", "threads": {thread_ts: thread_ts}}))
    assert client.calls["replies"] == [{"ts": thread_ts, "oldest": thread_ts}]
    assert len(result.run_requests) == 1


def test_known_threads_limit_bounds_the_cursor(monkeypatch, chat_agent_asset):
    component = _component(known_threads_limit=1)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[
        _msg("100.001", "U1", "<@UBOT> first"),
        _msg("100.002", "U2", "<@UBOT> second"),
    ])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert len(result.run_requests) == 2  # both still fire this tick
    cursor = json.loads(result.cursor)
    assert len(cursor["channels"]["C1"]["threads"]) == 1  # but only the most-recently-active thread survives


# --- cursor seeding / auth / error handling --------------------------------------------------

def test_first_tick_seeds_cursor_to_now_and_processes_nothing(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("1.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx(None))
    assert result.run_requests == []
    assert "seeding cursor to now" in result.skip_reason.skip_message


def test_process_backlog_on_first_run_true_processes_history(monkeypatch, chat_agent_asset):
    component = _component(process_backlog_on_first_run=True)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("1.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx(None))
    assert len(result.run_requests) == 1


def test_history_api_failure_skips_cleanly(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(history_fail="not_in_channel")
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert result.run_requests == []
    assert "conversations_history failed" in result.skip_reason.skip_message


def test_corrupt_cursor_restarts_clean_instead_of_crashing(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    ctx = dg.build_sensor_context(cursor="not valid json{{{")
    result = sensor_def(ctx)  # must not raise
    assert isinstance(result, (dg.SensorResult,))


def test_post_acknowledgement_reacts_to_matched_messages(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert client.calls["reactions"] == [{"channel": "C1", "timestamp": "100.001", "name": "eyes"}]


def test_resolve_requester_email_false_uses_raw_user_id(monkeypatch, chat_agent_asset):
    component = _component(resolve_requester_email=False)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")], email_by_user={"U1": "jane@co.com"})
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert result.run_requests[0].tags["slack/user"] == "U1"


def test_set_isolation_disabled_tag_false_omits_the_tag(monkeypatch, chat_agent_asset):
    component = _component(set_isolation_disabled_tag=False)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert "dagster/isolation" not in result.run_requests[0].tags


def test_use_in_process_executor_defaults_to_true(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert result.run_requests[0].run_config == {"execution": {"config": {"in_process": {}}}}


def test_use_in_process_executor_false_leaves_run_config_empty(monkeypatch, chat_agent_asset):
    component = _component(use_in_process_executor=False)
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert result.run_requests[0].run_config == {}


# --- placeholder_text --------------------------------------------------------------------

def test_placeholder_text_posts_a_message_and_tags_its_ts(monkeypatch, chat_agent_asset):
    component = _component(placeholder_text="Looking into it…")
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert client.calls["chat_post"] == [{"channel": "C1", "thread_ts": "100.001", "text": "Looking into it…"}]
    assert result.run_requests[0].tags["slack/placeholder_ts"] == "placeholder.1"


def test_placeholder_text_unset_never_posts_or_tags(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert client.calls["chat_post"] == []
    assert "slack/placeholder_ts" not in result.run_requests[0].tags


def test_placeholder_text_post_failure_does_not_block_the_launch(monkeypatch, chat_agent_asset):
    component = _component(placeholder_text="Looking into it…")
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")], chat_post_fail="channel_not_found")
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert len(result.run_requests) == 1
    assert "slack/placeholder_ts" not in result.run_requests[0].tags


# --- regression: conversations.replies returning the thread's own parent every tick ------

def test_replies_api_returning_the_parent_message_every_time_does_not_relaunch(monkeypatch, chat_agent_asset):
    """Regression (0.10.170 with placeholder_text set): Slack's conversations.replies can
    return the thread's own parent message regardless of `oldest` -- without the
    ts<=last_seen (and ts==thread_ts) filter, this parent (a human message) is treated as a
    brand-new reply forever, relaunching the same run_key -- and re-posting the placeholder
    and acknowledgement reaction -- every tick."""
    component = _component(placeholder_text="Looking into it…")
    sensor_def = component.build_defs(context=None).sensors[0]
    parent = _msg("100.001", "U1", "<@UBOT> original question", thread_ts="100.001")
    client = _FakeClient(root_messages=[], replies_by_thread={"100.001": [parent]})
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"last_ts": "100.002", "threads": {"100.001": "100.005"}}))
    assert result.run_requests == []
    assert client.calls["chat_post"] == []
    assert client.calls["reactions"] == []


def test_replies_api_returning_an_already_seen_reply_is_also_filtered(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    already_seen = _msg("100.005", "U1", "a follow-up", thread_ts="100.001")
    client = _FakeClient(root_messages=[], replies_by_thread={"100.001": [already_seen]})
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"last_ts": "100.002", "threads": {"100.001": "100.005"}}))
    assert result.run_requests == []


# --- launched_run_keys: independent defense-in-depth against re-launching -----------------

def test_launched_run_keys_in_cursor_prevents_relaunch_even_if_a_candidate_reappears(monkeypatch, chat_agent_asset):
    component = _component(placeholder_text="Looking into it…")
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}, "launched_run_keys": ["ask_dagster:C1:100.001"]}))
    assert result.run_requests == []
    assert client.calls["chat_post"] == []
    assert client.calls["reactions"] == []


def test_launched_run_keys_recorded_in_cursor_after_a_real_launch(monkeypatch, chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"last_ts": "100.000", "threads": {}}))
    assert len(result.run_requests) == 1
    cursor = json.loads(result.cursor)
    assert cursor["launched_run_keys"] == ["ask_dagster:C1:100.001"]


class _ExplosiveLoadContext:
    """A ComponentLoadContext stand-in whose build_defs() always raises -- proves sibling-asset
    discovery is skipped entirely (not just tolerated) when asset_selection is already an
    explicit key list, matching real-world reports of a 'Could not discover sibling assets
    (RecursionError)' warning firing even when discovery was never actually needed."""

    class _FakePath:
        @property
        def parent(self):
            return "fake_parent"

    path = _FakePath()

    def build_defs(self, path):
        raise RecursionError("sibling-asset discovery must not be attempted for an explicit asset_selection list")


def test_explicit_list_selection_skips_sibling_discovery(chat_agent_asset):
    component = _component()
    sensor_def = component.build_defs(context=_ExplosiveLoadContext()).sensors[0]
    assert sensor_def is not None


def test_run_tags_add_priority_but_cannot_override_sensor_tags(monkeypatch, chat_agent_asset):
    component = _component(run_tags={"dagster/priority": 10, "slack/channel": "spoofed"})
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("100.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)
    tags = sensor_def(_ctx({"last_ts": "100.000", "threads": {}})).run_requests[0].tags
    assert tags["dagster/priority"] == "10"
    assert tags["slack/channel"] != "spoofed" and tags["dagster/isolation"] == "disabled"
