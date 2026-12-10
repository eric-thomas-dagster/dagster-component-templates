"""LinkedIn sink through real Dagster materializations; only the HTTP call is faked."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import Resp

AUTHOR = "urn:li:organization:12345"


def run(mod, upstream_value, **attrs):
    @dg.asset(name="drafts")
    def drafts():
        return upstream_value

    attrs.setdefault("author_urn", AUTHOR)
    c = mod.LinkedInPostPublishComponent(asset_name="li_posts", upstream_asset_key="drafts", **attrs)
    return dg.materialize([drafts, *c.build_defs(None).assets], raise_on_error=False)


@pytest.fixture
def fake_li(mod, monkeypatch):
    calls = []

    def post(url, *, json_body, headers):
        calls.append({"url": url, "body": json_body, "headers": headers})
        return Resp(201, headers={"x-restli-id": f"urn:li:share:{700 + len(calls)}"})

    monkeypatch.setattr(mod, "_http_post", post)
    monkeypatch.setenv("LINKEDIN_ACCESS_TOKEN", "tok")
    return calls


def test_little_text_escaping_and_hashtags(mod):
    assert mod.to_little_text("Q3 (record) @team #Data_Eng") == r"Q3 \(record\) \@team {hashtag|\#|Data_Eng}"
    assert mod.to_little_text("#tag", convert_hashtags=False) == r"\#tag"
    assert mod.to_little_text("a*b_c~d|e[f]") == r"a\*b\_c\~d\|e\[f\]"


def test_publishes_with_versioned_headers_and_escaped_commentary(mod, fake_li):
    result = run(mod, "Big news (really) #launch", dry_run=False)
    assert result.success
    (call,) = fake_li
    assert call["url"] == "https://api.linkedin.com/rest/posts"
    assert call["headers"]["LinkedIn-Version"] == "202610" and call["headers"]["X-Restli-Protocol-Version"] == "2.0.0"
    body = call["body"]
    assert body["author"] == AUTHOR and body["lifecycleState"] == "PUBLISHED" and body["visibility"] == "PUBLIC"
    assert body["commentary"] == r"Big news \(really\) {hashtag|\#|launch}"
    df = result.output_for_node("li_posts")
    assert df["url"][0] == "https://www.linkedin.com/feed/update/urn:li:share:701/"


def test_agent_output_split_into_posts_dry_run_default(mod, fake_li):
    agent_text = "Post A\n---\nPost B\n---\nPost C"
    result = run(mod, agent_text, post_separator="\n---\n", max_posts_per_run=2)
    assert result.success and fake_li == []
    assert result.output_for_node("li_posts")["status"].tolist() == ["dry_run", "dry_run", "skipped_cap"]


def test_link_column_attaches_an_article(mod, fake_li):
    df = pd.DataFrame({"copy": ["Read our report"], "url": ["https://acme.com/r"], "headline": ["The Report"]})
    result = run(mod, df, text_column="copy", link_column="url", link_title_column="headline", dry_run=False)
    assert result.success
    assert fake_li[0]["body"]["content"] == {"article": {"source": "https://acme.com/r", "title": "The Report"}}


def test_too_long_fails_before_sending_and_ledger_dedupes(mod, fake_li, tmp_path):
    assert not run(mod, ["ok", "x" * 3001], dry_run=False, max_posts_per_run=5).success
    assert fake_li == []
    ledger = str(tmp_path / "li.jsonl")
    for _ in range(2):
        assert run(mod, "Once only", dry_run=False, ledger_path=ledger).success
    assert len(fake_li) == 1


def test_errors_and_validation(mod, monkeypatch):
    monkeypatch.setenv("LINKEDIN_ACCESS_TOKEN", "tok")
    monkeypatch.setattr(mod, "_http_post", lambda *a, **k: Resp(426, {"message": "version not active"}))
    result = run(mod, "hi", dry_run=False)
    msg = result.get_step_failure_events()[0].event_specific_data.error.cause.message
    assert "426" in msg and "newer YYYYMM" in msg
    with pytest.raises(Exception, match="urn:li:person"):
        mod.LinkedInPostPublishComponent(asset_name="a", upstream_asset_key="b", author_urn="12345")


def test_cap_plus_ledger_drips_one_new_post_per_run(mod, fake_li, tmp_path):
    ledger = str(tmp_path / "li.jsonl")
    batch = "One\n---\nTwo\n---\nThree"
    for _ in range(4):
        assert run(mod, batch, post_separator="\n---\n", dry_run=False, ledger_path=ledger).success
    assert [c["body"]["commentary"] for c in fake_li] == ["One", "Two", "Three"]   # 4th run: nothing new
