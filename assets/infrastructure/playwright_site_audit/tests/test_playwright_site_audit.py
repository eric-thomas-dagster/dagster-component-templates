"""Real headless Chromium against a local site; nothing about the browser is mocked."""
import os

import dagster as dg
import pytest

pytest.importorskip("playwright")


@pytest.fixture(scope="module", autouse=True)
def _browser_available():
    from playwright.sync_api import sync_playwright
    try:
        with sync_playwright() as p:
            p.chromium.launch().close()
    except Exception as e:  # browser binary not installed on this machine
        pytest.skip(f"chromium not installed: {e}")


def _types(findings, type_):
    return set(findings.loc[findings["type"] == type_, "url"])


def test_crawl_finds_each_kind_of_problem(mod, site):
    url, other = site
    c = mod.PlaywrightSiteAuditComponent(asset_name="audit", start_urls=[url + "/index.html"], settle_ms=200)
    findings, pages = mod.SiteAuditor(c.config()).run()

    assert url + "/js-only.html" in set(pages["url"])               # only exists after JavaScript runs
    assert _types(findings, "broken_page") == {url + "/missing.html"}
    assert _types(findings, "dead_end") == {url + "/dead.html"}
    assert _types(findings, "broken_link") == {other + "/nope.html"}
    assert findings.loc[findings["type"] == "broken_link", "source_url"].tolist() == [url + "/index.html"]
    assert any("analytics failed" in d for d in findings.loc[findings["type"] == "console_error", "detail"])
    assert not any(u.startswith("mailto") for u in findings["url"].dropna())
    assert other + "/ok.html" not in set(pages["url"])               # other origins are checked, not crawled


def test_journeys_pass_and_fail_with_screenshot(mod, site, tmp_path, monkeypatch):
    url, _ = site
    monkeypatch.setenv("AUDIT_EMAIL", "qa@example.com")
    c = mod.PlaywrightSiteAuditComponent(
        asset_name="audit", start_urls=[url + "/index.html"], crawl=False, artifacts_dir=str(tmp_path / "shots"),
        page_timeout_ms=3000, settle_ms=100,
        journeys=[
            {"name": "signup", "steps": [{"goto": "/index.html"}, {"click_text": "Sign up"}, {"fill": "#email", "value_env": "AUDIT_EMAIL"},
                                         {"click": "#go"}, {"expect_url": "re:welcome\\.html\\?e=qa%40"}, {"expect_text": "Check your inbox"}]},
            {"name": "pricing", "steps": [{"goto": "/index.html"}, {"click_text": "Pricing"}]},
        ])
    findings, _ = mod.SiteAuditor(c.config()).run()
    by_journey = findings.set_index("journey")
    assert by_journey.loc["signup", "type"] == "journey_passed"
    failed = by_journey.loc["pricing"]
    assert failed["type"] == "journey_failed" and failed["step"].startswith("2: click_text 'Pricing'")
    assert os.path.getsize(failed["screenshot"]) > 1000


def test_asset_and_checks(mod, site):
    url, _ = site
    c = mod.PlaywrightSiteAuditComponent(asset_name="site_audit", start_urls=[url + "/index.html"], max_pages=10,
                                         exclude_patterns=["missing"], check_external_links=False,
                                         journeys=[{"name": "home", "steps": [{"goto": "/index.html"}, {"expect_text": "About"}]}])
    result = dg.materialize(c.build_defs(None).assets)
    assert result.success
    checks = {e.check_name: e for e in result.get_asset_check_evaluations()}
    assert checks["no_broken_links"].passed                          # the 404 is excluded, external not checked
    assert checks["journeys_pass"].passed
    assert not checks["no_js_errors"].passed and checks["no_js_errors"].severity == dg.AssetCheckSeverity.WARN
    md = result.asset_materializations_for_node("site_audit_audit")[0].metadata
    assert md["pages_crawled"].value >= 5


def test_config_validation(mod):
    with pytest.raises(Exception, match="exactly one of"):
        mod.PlaywrightSiteAuditComponent(asset_name="a", start_urls=["https://x.com"], journeys=[{"name": "j", "steps": [{"tap": "#x"}]}])
    with pytest.raises(Exception, match="value or value_env"):
        mod.PlaywrightSiteAuditComponent(asset_name="a", start_urls=["https://x.com"], journeys=[{"name": "j", "steps": [{"fill": "#x"}]}])
    with pytest.raises(Exception, match="nothing to do"):
        mod.PlaywrightSiteAuditComponent(asset_name="a", start_urls=["https://x.com"], crawl=False)
    assert mod.normalize_url("/a#top", "https://x.com/b/") == "https://x.com/a"
    assert mod.normalize_url("javascript:void(0)", "https://x.com") is None


def test_page_checks_and_pages_asset(mod, site):
    url, _ = site
    c = mod.PlaywrightSiteAuditComponent(asset_name="audit", pages_asset_name="audit_pages", start_urls=[url + "/index.html"],
                                         check_links=False, settle_ms=100)
    findings, pages = mod.SiteAuditor(c.config()).run()
    seo = findings[findings["type"] == "seo_issue"]
    assert any("meta description" in d for d in seo["detail"])
    a11y = findings[findings["type"] == "a11y_issue"]
    assert any("form fields without a label" in d for d in a11y.loc[a11y["url"] == url + "/signup.html", "detail"])
    assert any("lang" in d for d in a11y["detail"])
    assert pages["ttfb_ms"].notna().all() and {"lcp_ms", "transfer_kb"} <= set(pages.columns)
    result = dg.materialize(c.build_defs(None).assets)
    assert result.success
    assert len(result.output_for_node("audit_audit", "pages")) == len(pages)
    assert not {e.check_name: e for e in result.get_asset_check_evaluations()}["no_a11y_issues"].passed


def test_rich_journey_steps(mod, site, tmp_path):
    url, _ = site
    c = mod.PlaywrightSiteAuditComponent(
        asset_name="audit", start_urls=[url + "/index.html"], crawl=False, artifacts_dir=str(tmp_path / "art"),
        page_timeout_ms=3000, settle_ms=50, journey_devices=["iPhone 13"],
        journeys=[{"name": "rich", "steps": [
            {"goto": "/signup.html"}, {"expect_title": "signup"}, {"expect_count": "input", "count": 1},
            {"type": "#email", "value": "a@b.co"}, {"expect_value": "#email", "value": "a@b.co"},
            {"extract": "#go", "as": "label"}, {"expect_text": "${label}"},
            {"evaluate": "() => document.querySelectorAll('a').length", "equals": 1},
            {"click": "#nope", "optional": True, "timeout_ms": 300},
            {"click": "#go"}, {"wait_for_url": "welcome"}, {"go_back": True}, {"expect_url": "signup"},
            {"goto": "/missing.html", "allow_error_status": True}, {"expect_status": 404},
            {"screenshot": "end"},
        ]}, {"name": "breaks", "steps": [{"goto": "/index.html"}, {"expect_visible": "#never", "timeout_ms": 300}]}])
    findings, _ = mod.SiteAuditor(c.config()).run()
    rows = {(r["journey"], r["type"]) for _, r in findings.iterrows()}
    assert ("rich", "journey_passed") in rows and ("rich", "step_skipped") in rows, findings.to_dict("records")
    failed = findings[findings["type"] == "journey_failed"].iloc[0]
    assert failed["device"] == "iPhone 13" and failed["trace"].endswith(".zip") and os.path.exists(failed["trace"])
    assert os.path.exists(os.path.join(str(tmp_path / "art"), "journeys", "rich_iPhone_13_end.png"))
