"""X sink through real Dagster materializations; only the HTTP call is faked."""
import json

import dagster as dg
import pandas as pd
import pytest

from .conftest import Resp


def run(mod, upstream_value, **attrs):
    @dg.asset(name="drafts")
    def drafts():
        return upstream_value

    c = mod.XPostPublishComponent(asset_name="x_posts", upstream_asset_key="drafts", **attrs)
    result = dg.materialize([drafts, *c.build_defs(None).assets], raise_on_error=False)
    return result


@pytest.fixture
def fake_x(mod, monkeypatch):
    calls = []

    def post(url, *, json_body, auth=None, headers=None):
        calls.append({"url": url, "body": json_body, "headers": headers, "auth": auth})
        return Resp(201, {"data": {"id": str(1000 + len(calls)), "text": json_body["text"]}})

    monkeypatch.setattr(mod, "_http_post", post)
    monkeypatch.setenv("X_USER_ACCESS_TOKEN", "tok")
    return calls


def test_dry_run_is_the_default_and_sends_nothing(mod, fake_x):
    result = run(mod, "Post one\n---\nPost two", post_separator="\n---\n", max_posts_per_run=5)
    assert result.success and fake_x == []
    df = result.output_for_node("x_posts")
    assert df["status"].tolist() == ["dry_run", "dry_run"]


def test_publishes_up_to_the_cap_with_oauth2(mod, fake_x):
    df_in = pd.DataFrame({"copy": ["a", "b", "c"]})
    result = run(mod, df_in, text_column="copy", dry_run=False, auth_mode="oauth2", max_posts_per_run=2)
    assert result.success
    df = result.output_for_node("x_posts")
    assert df["status"].tolist() == ["published", "published", "skipped_cap"]
    assert df["url"][0] == "https://x.com/i/web/status/1001"
    assert [c["body"] for c in fake_x] == [{"text": "a"}, {"text": "b"}]
    assert fake_x[0]["headers"]["Authorization"] == "Bearer tok"


def test_thread_parts_reply_to_each_other(mod, fake_x):
    result = run(mod, "1/ first\n\n2/ second\n\n3/ third", thread_separator="\n\n", dry_run=False, auth_mode="oauth2")
    assert result.success
    assert [c["body"].get("reply") for c in fake_x] == [None, {"in_reply_to_tweet_id": "1001"}, {"in_reply_to_tweet_id": "1002"}]
    assert result.output_for_node("x_posts")["parts"].tolist() == [3]


def test_too_long_fails_before_anything_is_sent(mod, fake_x):
    result = run(mod, ["fine", "x" * 281], dry_run=False, auth_mode="oauth2", max_posts_per_run=5)
    assert not result.success and fake_x == []
    # URLs count 23 whatever their length
    assert mod.x_weighted_length("see https://example.com/" + "a" * 300) == 4 + 23
    assert mod.x_weighted_length("日本") == 4


def test_ledger_prevents_double_posting_on_rerun(mod, fake_x, tmp_path):
    ledger = str(tmp_path / "x_ledger.jsonl")
    for _ in range(2):
        result = run(mod, {"text": "Launch day!"}, dry_run=False, auth_mode="oauth2", ledger_path=ledger)
        assert result.success
    assert len(fake_x) == 1
    assert result.output_for_node("x_posts")["status"].tolist() == ["skipped_duplicate"]
    assert json.loads(open(ledger, encoding="utf-8").read().splitlines()[0])["post_id"] == "1001"


def test_api_error_fails_the_run_with_a_hint(mod, monkeypatch):
    monkeypatch.setenv("X_USER_ACCESS_TOKEN", "tok")
    monkeypatch.setattr(mod, "_http_post", lambda *a, **k: Resp(403, {"detail": "You are not allowed to create a Tweet with duplicate content."}))
    result = run(mod, "hello", dry_run=False, auth_mode="oauth2")
    assert not result.success
    msg = result.get_step_failure_events()[0].event_specific_data.error.cause.message
    assert "duplicate" in msg and "Read and Write" in msg


def test_oauth1_needs_all_four_keys(mod, monkeypatch, fake_x):
    for v in ("X_API_KEY", "X_API_SECRET", "X_ACCESS_TOKEN", "X_ACCESS_TOKEN_SECRET"):
        monkeypatch.delenv(v, raising=False)
    result = run(mod, "hello", dry_run=False)
    msg = result.get_step_failure_events()[0].event_specific_data.error.cause.message
    assert "X_API_KEY" in msg and fake_x == []
