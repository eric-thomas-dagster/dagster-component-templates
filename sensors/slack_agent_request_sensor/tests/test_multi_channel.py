"""`slack_channel_ids` (a list) lets one sensor instance poll multiple Slack channels instead
of requiring one sensor per channel -- the Hooli-reported gap. Each channel gets its own cursor
bucket (last-seen ts + tracked follow-up threads), so one channel's activity can never reset or
corrupt another's polling position; `launched_run_keys` now includes the channel id so the same
message timestamp in two different channels can never collide. A pre-existing single-channel
cursor (the old flat {"last_ts", "threads", "launched_run_keys"} shape) migrates cleanly onto
the first configured channel, so upgrading an existing sensor never replays history. Mocks only
the Slack client, same convention as test_slack_agent_request_sensor.py."""
import json

import dagster as dg
import pytest

from .test_slack_agent_request_sensor import SlackAgentRequestSensorComponent, _FakeClient, _ctx, _msg, mod


@pytest.fixture()
def chat_agent_asset():
    @dg.asset(key=dg.AssetKey(["chat_agent"]))
    def chat_agent():
        return "ok"
    return chat_agent


def _multi_component(**overrides):
    defaults = dict(
        sensor_name="ask_dagster", slack_channel_ids=["C1", "C2"], asset_selection=["chat_agent"],
        default_status="RUNNING",
    )
    defaults.update(overrides)
    return SlackAgentRequestSensorComponent(**defaults)


def test_exactly_one_of_channel_id_or_channel_ids_required(chat_agent_asset):
    with pytest.raises(ValueError, match="exactly one"):
        SlackAgentRequestSensorComponent(
            sensor_name="x", slack_channel_id="C1", slack_channel_ids=["C1", "C2"],
            asset_selection=["chat_agent"],
        )
    with pytest.raises(ValueError, match="exactly one"):
        SlackAgentRequestSensorComponent(sensor_name="x", asset_selection=["chat_agent"])


def test_first_tick_seeds_an_independent_cursor_bucket_per_channel(chat_agent_asset, monkeypatch):
    component = _multi_component()
    sensor_def = component.build_defs(context=None).sensors[0]
    client = _FakeClient(root_messages=[_msg("1.001", "U1", "<@UBOT> hi")])
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx(None))
    assert result.run_requests == []
    cursor = json.loads(result.cursor)
    assert set(cursor["channels"].keys()) == {"C1", "C2"}


def test_two_channels_each_get_their_own_mentions_this_tick(chat_agent_asset, monkeypatch):
    component = _multi_component()
    sensor_def = component.build_defs(context=None).sensors[0]

    class _PerChannelClient(_FakeClient):
        def conversations_history(self, channel, oldest, limit, cursor=None):
            self.calls["history"].append({"channel": channel, "oldest": oldest})
            by_channel = {
                "C1": [_msg("100.001", "U1", "<@UBOT> question in C1")],
                "C2": [_msg("200.001", "U2", "<@UBOT> question in C2")],
            }
            return {"ok": True, "messages": by_channel.get(channel, [])}

    client = _PerChannelClient()
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"channels": {
        "C1": {"last_ts": "100.000", "threads": {}}, "C2": {"last_ts": "200.000", "threads": {}},
    }, "launched_run_keys": []}))

    run_keys = sorted(r.run_key for r in result.run_requests)
    assert run_keys == ["ask_dagster:C1:100.001", "ask_dagster:C2:200.001"]
    channels = [r.tags["slack/channel"] for r in result.run_requests]
    assert sorted(channels) == ["C1", "C2"]


def test_one_channels_rate_limit_does_not_block_the_other_channel(chat_agent_asset, monkeypatch):
    """The core multi-channel correctness requirement: one bad channel's failure must never
    abort processing of the others, and must never corrupt or reset the other channel's cursor."""
    component = _multi_component()
    sensor_def = component.build_defs(context=None).sensors[0]

    class _OneChannelRateLimitedClient(_FakeClient):
        def conversations_history(self, channel, oldest, limit, cursor=None):
            self.calls["history"].append({"channel": channel, "oldest": oldest})
            if channel == "C1":
                return {"ok": False, "error": "ratelimited", "response_metadata": {"retry_after": 5}}
            return {"ok": True, "messages": [_msg("200.001", "U2", "<@UBOT> question in C2")]}

    client = _OneChannelRateLimitedClient()
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"channels": {
        "C1": {"last_ts": "100.000", "threads": {}}, "C2": {"last_ts": "200.000", "threads": {}},
    }, "launched_run_keys": []}))

    # Dagster's own SensorResult rejects setting both run_requests and skip_reason at once, so
    # a tick that produces run requests from the GOOD channel can't ALSO carry a skip_reason for
    # the bad one -- the note is logged via context.log instead (see the real sensor_fn's final
    # `for n in notes: context.log.info(n)`); what matters for correctness is that the bad
    # channel's own cursor was left untouched rather than silently corrupted or reset.
    assert [r.run_key for r in result.run_requests] == ["ask_dagster:C2:200.001"]
    cursor = json.loads(result.cursor)
    assert cursor["channels"]["C1"]["last_ts"] == "100.000"  # untouched -- retried next tick
    assert cursor["channels"]["C2"]["last_ts"] == "200.001"  # advanced normally


def test_follow_up_threads_are_isolated_per_channel_even_with_the_same_thread_ts(chat_agent_asset, monkeypatch):
    """Two different channels happening to track a thread_ts-shaped key must never bleed into
    each other's `threads` state -- a flat (non-nested) threads dict would risk exactly that."""
    # follow_up_window_minutes=None: same test-fixture workaround as
    # test_slack_agent_request_sensor.py's own test_follow_up_reply_in_a_tracked_thread_triggers_
    # without_a_mention -- these synthetic thread_ts values ("100.001") look billions of seconds
    # old against a REAL time.time() and would otherwise be excluded by the window filter.
    component = _multi_component(follow_up_window_minutes=None)
    sensor_def = component.build_defs(context=None).sensors[0]

    class _PerChannelRepliesClient(_FakeClient):
        def conversations_history(self, channel, oldest, limit, cursor=None):
            return {"ok": True, "messages": []}

        def conversations_replies(self, channel, ts, oldest, limit):
            self.calls["replies"].append({"channel": channel, "ts": ts, "oldest": oldest})
            if channel == "C1":
                return {"ok": True, "messages": [_msg("100.005", "U1", "reply in C1", thread_ts="100.001")]}
            return {"ok": True, "messages": [_msg("200.005", "U2", "reply in C2", thread_ts="100.001")]}

    client = _PerChannelRepliesClient()
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    result = sensor_def(_ctx({"channels": {
        "C1": {"last_ts": "100.000", "threads": {"100.001": "100.001"}},
        "C2": {"last_ts": "200.000", "threads": {"100.001": "100.001"}},
    }, "launched_run_keys": []}))

    run_keys = sorted(r.run_key for r in result.run_requests)
    assert run_keys == ["ask_dagster:C1:100.005", "ask_dagster:C2:200.005"]
    cursor = json.loads(result.cursor)
    assert cursor["channels"]["C1"]["threads"]["100.001"] == "100.005"
    assert cursor["channels"]["C2"]["threads"]["100.001"] == "200.005"


def test_legacy_single_channel_cursor_migrates_onto_the_first_configured_channel(chat_agent_asset, monkeypatch):
    """Upgrading an existing single-channel sensor straight to slack_channel_ids: [same_channel,
    new_channel] must not replay the already-polled channel's history -- only the newly added
    channel starts fresh (seeded to "now"), never a retroactive replay of its own full history."""
    component = _multi_component(slack_channel_ids=["C1", "C2"])
    sensor_def = component.build_defs(context=None).sensors[0]

    class _PerChannelClient(_FakeClient):
        def conversations_history(self, channel, oldest, limit, cursor=None):
            self.calls["history"].append({"channel": channel, "oldest": oldest})
            # C1: a real new message since the legacy cursor's last_ts. C2 is freshly seeded to
            # "now" this same tick, so a real Slack API would never return anything older than
            # that -- modeled here by C2 simply having no messages configured.
            if channel == "C1":
                return {"ok": True, "messages": [_msg("100.001", "U1", "<@UBOT> hi")]}
            return {"ok": True, "messages": []}

    client = _PerChannelClient()
    monkeypatch.setattr(mod, "_get_slack_client", lambda env: client)

    # legacy, pre-multi-channel cursor shape: this sensor used to be single-channel (C1 only)
    legacy_cursor = json.dumps({"last_ts": "100.000", "threads": {"99.0": "99.0"}, "launched_run_keys": ["ask_dagster:99.001"]})
    result = sensor_def(dg.build_sensor_context(cursor=legacy_cursor))

    assert [r.run_key for r in result.run_requests] == ["ask_dagster:C1:100.001"]
    cursor = json.loads(result.cursor)
    assert cursor["channels"]["C1"]["last_ts"] == "100.001"  # advanced from the migrated "100.000"
    assert "99.0" in cursor["channels"]["C1"]["threads"]  # the legacy thread survived the migration
    # C2 is new -- never replays backlog, seeded fresh (a real epoch-seconds ts, not "0")
    assert float(cursor["channels"]["C2"]["last_ts"]) > 1_000_000_000
    assert cursor["channels"]["C2"]["threads"] == {}
    assert "ask_dagster:99.001" in cursor["launched_run_keys"]  # the legacy dedup set survived too
