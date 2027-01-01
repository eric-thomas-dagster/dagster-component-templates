"""site_type pages (several linked pages over the same rows) and site_type summary."""
import datetime as dt
import json
import re

import pandas as pd
import pytest

NOW = dt.datetime(2026, 12, 11, 12, tzinfo=dt.timezone.utc)


def _runs():
    t = [NOW - dt.timedelta(days=d, hours=1) for d in (0, 1, 2, 3, 8, 9, 10)]
    return pd.DataFrame({"runId": [f"r{i}" for i in range(7)], "job": ["etl", "etl", "ml", "ml", "etl", "etl", "etl"],
                         "status": ["FAILURE", "SUCCESS", "FAILURE", "FAILURE", "SUCCESS", "FAILURE", "SUCCESS"],
                         "started_at": pd.to_datetime(t, utc=True), "secs": [10.0, 20, 30, 40, 50, 60, 70]})


SUMMARY = {"time_column": "started_at", "period": "week",
           "metrics": [{"label": "Runs"}, {"label": "Failures", "where": {"status": "FAILURE"}, "good": "down"},
                       {"label": "Avg secs", "value": "secs", "agg": "avg", "format": "duration"}],
           "tops": [{"title": "Failing jobs", "by": "job", "where": {"status": "FAILURE"}}]}


def test_summary_compares_periods(mod, tmp_path):
    comp = mod.StaticSiteComponent(asset_name="s", site_type="summary", upstream_asset_key="runs", output_dir=str(tmp_path), summary=SUMMARY)
    sm = comp._summary(_runs(), NOW)
    runs, fails, secs = sm["metrics"]
    assert (runs["value"], runs["previous"]) == (4, 3) and runs["tone"] == "good" and runs["delta"] == "+33%"
    assert (fails["value"], fails["previous"]) == (3, 1) and fails["tone"] == "bad"  # good: down
    assert secs["text"] == "25s" and secs["prev_text"] == "1m 0s"
    assert sm["tops"][0]["rows"][0] == {"name": "ml", "text": "2", "prev_text": "–", "move": "new"}
    assert any("Failures rose from 1 to 3" in h for h in sm["highlights"])
    comp.write(_runs(), content={"body": "On-call **note**"}, now=NOW)
    html = (tmp_path / "index.html").read_text(encoding="utf-8")
    assert "What changed" in html and "<strong>note</strong>" in html and 'class="spk"' in html


def test_summary_rejects_unknown_columns(mod, tmp_path):
    bad = dict(SUMMARY, metrics=[{"label": "x", "value": "nope", "agg": "sum"}])
    with pytest.raises(ValueError, match="nope"):
        mod.StaticSiteComponent(asset_name="s", site_type="summary", upstream_asset_key="runs", output_dir=str(tmp_path), summary=bad).write(_runs(), now=NOW)


def _site(mod, tmp_path, pages):
    return mod.StaticSiteComponent(asset_name="site", site_type="pages", upstream_asset_key="runs", output_dir=str(tmp_path / "site"),
                                   site_title="Runs", pages=pages)


PAGES = [{"path": "", "label": "Summary", "site_type": "summary", "summary": SUMMARY},
         {"path": "dashboard", "label": "Dashboard", "site_type": "dashboard", "description": "Charts",
          "dashboard": {"tiles": [{"title": "Runs", "kind": "number"}]}},
         {"path": "workbook", "label": "Workbook", "site_type": "workbook", "description": "Spreadsheet"}]


def test_pages_build_one_linked_site(mod, tmp_path):
    pytest.importorskip("pyarrow")
    out = _site(mod, tmp_path, PAGES).write(_runs(), now=NOW)
    assert {"index.html", "dashboard/index.html", "workbook/index.html", "workbook/data.parquet"} <= set(out["files"])
    assert "workbook/data.parquet" in out["snapshot"]  # one folder, one publish
    home = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert 'href="dashboard/"' in home and 'class="golink" href="workbook/"' in home and 'href="./" class="on"' in home
    dash = (tmp_path / "site" / "dashboard" / "index.html").read_text(encoding="utf-8")
    cfg = json.loads(re.search(r'id="dashcfg">(.*?)</script>', dash, re.S).group(1))
    assert cfg["workbook_url"] == "../workbook/" and 'href="../"' in dash and 'href="./" class="on"' in dash


def test_single_pages_stay_standalone(mod, tmp_path):
    pytest.importorskip("pyarrow")
    mod.StaticSiteComponent(asset_name="w", site_type="workbook", upstream_asset_key="runs", output_dir=str(tmp_path / "w")).write(_runs())
    html = (tmp_path / "w" / "index.html").read_text(encoding="utf-8")
    assert 'aria-current="page"' not in html and 'class="golink"' not in html
    mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="runs", output_dir=str(tmp_path / "d"),
                            dashboard={"tiles": [{"title": "Runs", "kind": "number"}]}).write(_runs())
    cfg = json.loads(re.search(r'id="dashcfg">(.*?)</script>', (tmp_path / "d" / "index.html").read_text(encoding="utf-8"), re.S).group(1))
    assert "workbook_url" not in cfg


def test_pages_without_home_redirect(mod, tmp_path):
    pytest.importorskip("pyarrow")
    _site(mod, tmp_path, PAGES[1:]).write(_runs(), now=NOW)
    assert 'url=dashboard/' in (tmp_path / "site" / "index.html").read_text(encoding="utf-8")


@pytest.mark.parametrize("pages, msg", [
    ([], "pages list"),
    ([PAGES[1], dict(PAGES[1], label="Again")], "unique"),
    ([dict(PAGES[1], path="../up")], "lowercase"),
    ([{"path": "s", "label": "S", "site_type": "summary"}], "summary block"),
])
def test_pages_validate(mod, tmp_path, pages, msg):
    with pytest.raises(ValueError, match=msg):
        _site(mod, tmp_path, pages)


def test_workbook_url_must_be_safe(mod, tmp_path):
    with pytest.raises(ValueError, match="workbook_url"):
        mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="runs", output_dir=str(tmp_path),
                                dashboard={"tiles": [{"title": "Runs", "kind": "number"}], "workbook_url": "javascript:alert(1)"})


def test_workbook_links_carry_filters_before_click(mod):
    # The filtered href must be set on hover, focus and mousedown too, so middle-click and "Copy link address" keep the view.
    js = mod.DASHBOARD_JS
    for var in ("wbl", "wbt"):
        line = next(l for l in js.splitlines() if f"{var}.href = workbookHref(" in l)
        for e in ("mouseenter", "focus", "mousedown", "click"):
            assert f'"{e}"' in line, (var, e)


def test_url_state_writes_survive_sandboxed_previews(mod):
    # A srcdoc iframe (the DCC agent's preview) throws on history.replaceState; an unguarded call stopped every tile drawing.
    for js in (mod.DASHBOARD_JS, mod.WORKBOOK_JS):
        for line in js.splitlines():
            if "history.replaceState(" in line:
                assert "try {" in line, line.strip()


def test_filter_dropdown_checkboxes_keep_their_size(mod):
    # The full-width rule is for the Find box only: on every input it stretched the checkboxes and wrapped labels per letter.
    css = mod.SITE_TEMPLATE
    assert ".ddpanel input{" not in css
    assert ".ddpanel input[type=search]{width:100%" in css and ".ddopt input{width:auto" in css


def test_a_page_can_have_its_own_rows(mod, tmp_path):
    """A second workbook over another asset: the asset takes it as its own input, and that page gets those rows."""
    pq = pytest.importorskip("pyarrow.parquet")
    import dagster as dg

    pages = PAGES + [{"path": "answers", "label": "Answers", "site_type": "workbook", "upstream_asset_key": "answers"}]

    @dg.asset(name="runs")
    def runs():
        return _runs()

    @dg.asset(name="answers")
    def answers():
        return pd.DataFrame({"question": ["q1", "q2"], "score": [7, 9]})

    site = _site(mod, tmp_path, pages)
    result = dg.materialize([runs, answers, *site.build_defs(None).assets], resources={"io_manager": dg.mem_io_manager})
    assert result.success
    assert pq.read_table(tmp_path / "site" / "answers" / "data.parquet").column("question").to_pylist() == ["q1", "q2"]
    assert pq.read_table(tmp_path / "site" / "workbook" / "data.parquet").num_rows == 7
    nav = (tmp_path / "site" / "answers" / "index.html").read_text(encoding="utf-8")
    assert 'href="./" class="on"' in nav and 'href="../workbook/"' in nav


def test_summary_money_in_its_own_currency(mod, tmp_path):
    def first(currency, sign=1):
        money = {**SUMMARY, "metrics": [{"label": "Total", "value": "secs", "agg": "sum", "format": "currency"}], "tops": None, **currency}
        rows = _runs()
        rows["secs"] = sign * 2.5
        comp = mod.StaticSiteComponent(asset_name="s", site_type="summary", upstream_asset_key="runs", output_dir=str(tmp_path), summary=money)
        return comp._summary(rows, NOW)["metrics"][0]["text"]
    assert first({}) == "$10.00" and first({"currency": "eur"}) == "€10.00" and first({"currency": "CHF"}) == "CHF\u00a010.00"
    assert first({"currency": "GBP"}, -1) == "-£10.00"
