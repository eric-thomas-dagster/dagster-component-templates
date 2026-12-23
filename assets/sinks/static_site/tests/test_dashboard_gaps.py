"""Dashboard / pages gaps found building demo sites: median and percentile aggs, minute buckets, category axis order (x_sort),
where comparisons and date matching, a numeric bullet goal_value, the site intro on pages, directory one-column-name lists,
no-image detail pages and the pyarrow hint."""
import json
import re
import shutil
import subprocess

import pandas as pd
import pytest

node = shutil.which("node")


def _rows():
    return pd.DataFrame({
        "day": pd.date_range("2026-10-01", periods=40, freq="D", tz="UTC"),
        "slot": [f"{h}:00" for h in (9, 10, 11, 8)] * 10,
        "level": ["2-Med", "10-Low", "1-High", "2-Med"] * 10,
        "latency": [float(i) for i in range(40)],
        "status": ["ok", "fail"] * 20,
    })


def _build(mod, tmp_path, tiles, rows=None, **dash):
    dash.setdefault("time_column", "day")
    comp = mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                   dashboard={"tiles": tiles, **dash})
    comp.write(_rows() if rows is None else rows)
    html = (tmp_path / "s" / "index.html").read_text(encoding="utf-8")
    return comp, json.loads(re.search(r'id="dashcfg">(.*?)</script>', html, re.S).group(1))


# ---- the page's own functions, run in node over a small dataset

def _js(mod, tmp_path, body, data):
    js = mod.DASHBOARD_JS
    agg = js[js.index("  // ---- aggregation"):js.index("  // A tile's spec")]
    where = js[js.index("  // rows whose column equals"):js.index("  // {labels, keys, series")]
    series = js[js.index("  // {labels, keys, series"):js.index("  function fmtNum")]
    prelude = """
var D = %s, col = {}, T = D.types, N = D.rows.length, times = {}, S = {f: {}, from: "", to: ""}, C = {}, OTHERS = {};
D.columns.forEach(function (c, i) { col[c] = i; });
D.columns.forEach(function (c) { if (T[c] === "time") times[c] = D.rows.map(function (r) { return Date.parse(r[col[c]]); }); });
function cell(i, c) { return D.rows[i][col[c]]; }
function key(v) { return v == null || v === "" ? "(empty)" : String(v); }
function otherLabel(n) { var l = "Other (" + n + ")"; OTHERS[l] = 1; return l; }
var WD = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"], MO = ["Jan"], HOURS = [];
var DERIVED = {weekday: WD, hour_of_day: HOURS, month_of_year: MO};
var ALL = []; for (var q = 0; q < N; q++) ALL.push(q);
""" % json.dumps(data)
    script = tmp_path / "t.js"
    script.write_text(prelude + agg + where + series + "\nprocess.stdout.write(JSON.stringify((function () {" + body + "})()));\n",
                      encoding="utf-8")
    return json.loads(subprocess.run([node, str(script)], capture_output=True, text=True, timeout=60, check=True, encoding="utf-8").stdout)


_DATA = {"columns": ["t", "cat", "v"], "types": {"t": "time", "cat": "text", "v": "number"},
         "rows": [["2026-12-01T10:00:30Z", "10:00", 1], ["2026-12-01T10:04:00Z", "9:00", 2], ["2026-12-01T10:16:00Z", "10:00", 3],
                  ["2026-12-02T08:00:00Z", "11:00", 4], ["2026-12-02T09:00:00Z", "9:00", 10]]}


@pytest.mark.skipif(not node, reason="needs node")
def test_median_and_percentiles_match_pandas(mod, tmp_path):
    vals = [3, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5, 8, 9, 7]
    got = _js(mod, tmp_path, """
      var out = {}, vals = %s;
      ["median", "p5", "p10", "p25", "p75", "p90", "p95", "p99"].forEach(function (agg) {
        var a = acc(), b = acc(); vals.forEach(function (x, n) { add(n %% 2 ? a : b, x, agg); });
        out[agg] = result(merge(a, b), agg);  // merged halves read the same as one accumulator
      });
      out.empty = result(acc(), "median"); out.none = result(null, "p90");
      return out;""" % json.dumps(vals), _DATA)
    sr = pd.Series(vals, dtype=float)
    for agg, q in {"median": .5, "p5": .05, "p10": .1, "p25": .25, "p75": .75, "p90": .9, "p95": .95, "p99": .99}.items():
        assert got[agg] == pytest.approx(sr.quantile(q)), agg
    assert got["empty"] is None and got["none"] is None


@pytest.mark.skipif(not node, reason="needs node")
def test_minute_buckets(mod, tmp_path):
    got = _js(mod, tmp_path, """
      var t = Date.parse("2026-12-01T10:07:42Z");
      return {m: fmtT(floorT(t, "minute"), "minute"), m5: fmtT(floorT(t, "5min"), "5min"), m15: fmtT(floorT(t, "15min"), "15min"),
              next: fmtT(nextT(floorT(t, "15min"), "15min"), "15min"), hour: fmtT(floorT(t, "hour"), "hour"),
              s: series({x: "t", bucket: "5min", value: "v", agg: "sum"}, [0, 1, 2]).labels};""", _DATA)
    assert got == {"m": "2026-12-01 10:07", "m5": "2026-12-01 10:05", "m15": "2026-12-01 10:00", "next": "2026-12-01 10:15",
                   "hour": "2026-12-01 10:00", "s": ["2026-12-01 10:00", "2026-12-01 10:05", "2026-12-01 10:10", "2026-12-01 10:15"]}


@pytest.mark.skipif(not node, reason="needs node")
def test_x_sort(mod, tmp_path):
    got = _js(mod, tmp_path, """
      var f = function (s) { s.x = "cat"; return series(s, ALL).labels; };
      return {dflt: f({}), value: f({x_sort: "value"}), label: f({x_sort: "label"}), desc: f({x_sort: "label", sort: "desc"}),
              none: f({x_sort: "none"}), top: f({x_sort: "label", top_n: 1, value: "v"}),
              cats: axisOrder("cat", "day", ["10:00", "9:00", "11:00"], {}, {x_sort: "label"})};""", _DATA)
    assert got["dflt"] == ["10:00", "9:00", "11:00"] or got["dflt"][2] == "11:00"  # biggest first (ties by label)
    assert got["value"] == got["dflt"]
    assert got["label"] == ["9:00", "10:00", "11:00"]
    assert got["desc"] == ["11:00", "10:00", "9:00"]
    assert got["none"] == ["10:00", "9:00", "11:00"]  # the order rows first appear in
    assert got["top"] == ["9:00", "Other (2)"]  # top_n keeps the biggest (9:00 sums 12), then label order
    assert got["cats"] == ["9:00", "10:00", "11:00"]


@pytest.mark.skipif(not node, reason="needs node")
def test_where_lists_comparisons_and_dates(mod, tmp_path):
    got = _js(mod, tmp_path, """
      var w = function (x) { return whereFilter(ALL, x); };
      return {inn: w({cat: ["9:00", "11:00"]}), gt: w({v: {">": 2}}), range: w({v: {">=": 2, "<": 10}}), ne: w({cat: {"!=": ["9:00"]}}),
              day: w({t: "2026-12-01"}), inst: w({t: "2026-12-02T08:00:00Z"}), before: w({t: {"<=": "2026-12-01"}}),
              after: w({t: {">": "2026-12-01"}}), both: w({cat: "9:00", v: {">": 5}})};""", _DATA)
    assert got == {"inn": [1, 3, 4], "gt": [2, 3, 4], "range": [1, 2, 3], "ne": [0, 2, 3], "day": [0, 1, 2], "inst": [3],
                   "before": [0, 1, 2], "after": [3, 4], "both": [4]}


# ---- config and build

def test_new_settings_reach_the_page_and_old_tiles_stay_the_same(mod, tmp_path):
    _, cfg = _build(mod, tmp_path, [{"title": "p95", "kind": "number", "value": "latency", "agg": "p95", "where": {"latency": {">=": 10}}},
                                    {"title": "By slot", "kind": "bar", "x": "slot", "x_sort": "label"},
                                    {"title": "Per 5 min", "kind": "line", "x": "day", "bucket": "5min", "value": "latency", "agg": "median"}])
    assert cfg["tiles"][0]["agg"] == "p95" and cfg["tiles"][0]["where"] == {"latency": {">=": 10}}
    assert cfg["tiles"][1]["x_sort"] == "label" and cfg["tiles"][2]["bucket"] == "5min"
    _, plain = _build(mod, tmp_path, [{"title": "By slot", "kind": "bar", "x": "slot"}])
    assert "x_sort" not in plain["tiles"][0]


@pytest.mark.parametrize("tile, msg", [
    ({"title": "T", "kind": "number", "agg": "p50"}, "agg"),
    ({"title": "T", "kind": "number", "where": {"latency": {"~": 3}}}, "op one of"),
    ({"title": "T", "kind": "number", "where": {"latency": {">": [1, 2]}}}, "needs one number or date"),
    ({"title": "T", "kind": "bullet", "goal_value": 200, "goal": 100}, "goal"),
])
def test_bad_settings_are_refused(mod, tmp_path, tile, msg):
    with pytest.raises(ValueError, match=msg):
        _build(mod, tmp_path, [tile])


def test_numeric_goal_value_is_a_fixed_goal(mod, tmp_path):
    comp, cfg = _build(mod, tmp_path, [{"title": "Goal", "kind": "bullet", "x": "status", "goal_value": 200}])
    t = cfg["tiles"][0]
    assert t["goal"] == 200 and "goal_value" not in t
    _, cfg2 = _build(mod, tmp_path, [{"title": "Goal", "kind": "bullet", "x": "status", "goal_value": "latency"}])
    assert cfg2["tiles"][0]["goal_value"] == "latency"


def test_where_that_matches_nothing_is_reported(mod, tmp_path):
    comp, _ = _build(mod, tmp_path, [{"title": "Oct 3", "kind": "number", "where": {"day": "2026-10-03"}},
                                     {"title": "Nope", "kind": "number", "where": {"status": "missing"}}])
    assert len(comp._where_warnings) == 1 and "'Nope'" in comp._where_warnings[0]


def test_summary_median_percentile_and_where(mod, tmp_path):
    rows = pd.DataFrame({"at": pd.date_range("2026-12-10", periods=6, freq="D", tz="UTC"), "ms": [10.0, 20, 30, 40, 50, 60],
                         "job": ["a", "a", "b", "b", "b", "a"]})
    comp = mod.StaticSiteComponent(asset_name="s", site_type="summary", upstream_asset_key="r", output_dir=str(tmp_path / "s"),
                                   summary={"time_column": "at", "period": "week", "anchor": "latest",
                                            "metrics": [{"label": "Median", "value": "ms", "agg": "median"},
                                                        {"label": "p90 slow", "value": "ms", "agg": "p90", "where": {"ms": {">": 15}}},
                                                        {"label": "Dec 12", "where": {"at": "2026-12-12"}}],
                                            "tops": [{"title": "Slowest", "by": "job", "value": "ms", "agg": "median"},
                                                     {"title": "Most ms", "by": "job", "value": "ms", "agg": "sum"}]})
    out = comp.build_pages(rows)
    data = out["data"]["summary"]["metrics"]
    assert data[0]["value"] == pytest.approx(35.0)
    assert data[1]["value"] == pytest.approx(pd.Series([20.0, 30, 40, 50, 60]).quantile(.9))
    assert data[2]["value"] == 1.0
    ctx = out["pages"][0][1]["summary"]
    tops = {t["title"]: [(r["name"], r["text"]) for r in t["rows"]] for t in ctx["tops"]}
    assert tops["Slowest"] == [("b", "40"), ("a", "20")]
    assert tops["Most ms"] == [("b", "120"), ("a", "90")]


# ---- pages: the site-level intro and page_title go to the home page when it sets none

def _pages(mod, tmp_path, pages, **kw):
    comp = mod.StaticSiteComponent(asset_name="p", site_type="pages", upstream_asset_key="r", output_dir=str(tmp_path / "s"),
                                   pages=pages, **kw)
    return {pth: c for pth, c in comp._page_components()}


def test_site_intro_shows_on_the_home_page(mod, tmp_path):
    tiles = {"tiles": [{"title": "N", "kind": "number"}]}
    pages = [{"path": "dash", "label": "Dash", "site_type": "dashboard", "dashboard": tiles},
             {"path": "", "label": "Home", "site_type": "dashboard", "dashboard": tiles}]
    got = _pages(mod, tmp_path, pages, intro="Hello **all**", page_title="Ops")
    home, dash = got[""] if "" in got else None, got["dash"]
    assert home.intro == "Hello **all**" and home.page_title == "Ops"
    assert dash.intro is None and dash.page_title == "Dash"
    # a page that sets its own keeps it; without a '' page the first page is home
    own = [{"path": "a", "label": "A", "site_type": "dashboard", "dashboard": tiles, "intro": "Mine", "page_title": "Mine"},
           {"path": "b", "label": "B", "site_type": "dashboard", "dashboard": tiles}]
    got = _pages(mod, tmp_path, own, intro="Site", page_title="Ops")
    assert (got["a"].intro, got["a"].page_title, got["b"].intro, got["b"].page_title) == ("Mine", "Mine", None, "B")
    got = _pages(mod, tmp_path, own[1:], intro="Site")
    assert got["b"].intro == "Site" and got["b"].page_title == "B"


# ---- directory: one column name where a list goes; detail pages without an image

def test_directory_single_column_names_and_imageless_detail(mod, tmp_path):
    rows = pd.DataFrame({"title": ["Camp A", "Camp B"], "city": ["X", "Y"], "score": [3, 5], "body": ["Body A", "Body B"],
                         "image": ["https://img.example/a.png", None]})
    comp = mod.StaticSiteComponent(asset_name="d", site_type="directory", upstream_asset_key="r", output_dir=str(tmp_path / "s"),
                                   filters="city", sort_by="score", fields="city", detail_pages=True)
    assert comp.filters == ["city"] and comp.sort_by == ["score"] and comp.fields == ["city"]
    comp.write(rows)
    pages = sorted((tmp_path / "s" / "items").glob("*.html"))
    html = {p.name: p.read_text(encoding="utf-8") for p in pages}
    with_img = next(h for h in html.values() if "img.example" in h)
    without = next(h for h in html.values() if "img.example" not in h)
    assert 'class="detail noimg"' in without and 'class="detail noimg"' not in with_img
    assert without.index("<h1") < without.index("Body B")  # title first, then the text, in one column


def test_pyarrow_hint_says_what_to_add(mod, monkeypatch):
    import builtins
    real = builtins.__import__

    def fake(name, *a, **k):
        if name == "pyarrow":
            raise ImportError("no pyarrow")
        return real(name, *a, **k)
    monkeypatch.setattr(builtins, "__import__", fake)
    with pytest.raises(ImportError, match="uv add pyarrow"):
        mod._parquet_bytes(pd.DataFrame({"a": [1]}))


def test_new_shapes_pass_dg_check_schema(mod, tmp_path):
    """dg check defs validates YAML against the JSON schema before the model validators run: the new shapes must pass there."""
    from jsonschema import Draft202012Validator
    schema = Draft202012Validator(mod.StaticSiteComponent.get_model_cls().model_json_schema())
    tiles = [{"title": "G", "kind": "bullet", "x": "status", "goal_value": 200},
             {"title": "P", "kind": "line", "x": "day", "bucket": "15min", "value": "latency", "agg": "p99", "x_sort": "label",
              "where": {"latency": {">=": 1}, "status": ["ok", "fail"]}}]
    dash = {"asset_name": "d", "site_type": "dashboard", "upstream_asset_key": "r", "output_dir": str(tmp_path), "dashboard": {"tiles": tiles}}
    dirs = {"asset_name": "d", "site_type": "directory", "upstream_asset_key": "r", "output_dir": str(tmp_path),
            "sort_by": "score", "filters": "city", "fields": "city"}
    for attrs in (dash, dirs):
        assert list(schema.iter_errors(attrs)) == []


def test_mapped_badge_beats_a_column_named_score(mod, tmp_path):
    rows = [{"title": "A", "score": 7, "status": "new"}]
    def card(**kw):
        comp = mod.StaticSiteComponent(asset_name="d", site_type="directory", upstream_asset_key="r", output_dir=str(tmp_path / "s"), **kw)
        return comp._item(rows[0], set())
    assert card(columns={"badge": "status"})["score_label"] == "" and card(columns={"badge": "status"})["badge"] == "new"
    assert card()["score_label"] == "7"  # unmapped: the score column shows, as before
    assert card(columns={"badge": "status", "score": "score"})["score_label"] == "7"  # both mapped: score wins, as before


@pytest.mark.skipif(not node, reason="needs node")
def test_grouped_table_sort_by(mod, tmp_path):
    js = mod.DASHBOARD_JS
    block = js[js.index("        var sc = s.sort_by ? head.indexOf(s.sort_by)"):js.index("      } else {\n        var cols = s.columns")]
    got = _js(mod, tmp_path, """
      var run = function (s) { var r = series(s, ALL), head = [s.x].concat(r.series.map(function (x) { return x.name; })), rows;
        rows = r.labels.map(function (l, n) { return [l].concat(r.series.map(function (x) { return x.values[n]; })); });
        %s
        return rows.map(function (r) { return r[0]; }); };
      return {asc: run({x: "cat", value: "v", sort_by: "v", sort: "asc"}), desc: run({x: "cat", value: "v", sort_by: "v"}),
              label: run({x: "cat", value: "v", sort_by: "cat", sort: "asc"})};""" % block, _DATA)
    assert got["asc"][-1] == "9:00" and got["desc"][0] == "9:00"  # 9:00 sums 12; 10:00 and 11:00 tie at 4
    assert got["label"] == ["9:00", "10:00", "11:00"]


def test_timezone_buckets_in_that_zone(mod, tmp_path):
    rows = pd.DataFrame({"at": pd.to_datetime(["2026-12-01T03:30:00Z", "2026-12-01T12:00:00Z"], utc=True), "n": [1, 2],
                         "local": ["2026-12-01 23:30:00", "2026-12-02 00:10:00"]})
    def data(**dash):
        comp = mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="r", output_dir=str(tmp_path / "s"),
                                       dashboard={"tiles": [{"title": "T", "kind": "bar", "x": "at", "value": "n"},
                                                            {"title": "L", "kind": "bar", "x": "local"}], **dash})
        comp.write(rows)
        html = (tmp_path / "s" / "index.html").read_text(encoding="utf-8")
        d = json.loads(re.search(r'id="dashdata">(.*?)</script>', html, re.S).group(1))
        return [dict(zip(d["columns"], r)) for r in d["rows"]]
    plain = data()
    assert plain[0]["at"] == "2026-12-01T03:30:00Z" and plain[0]["local"] == "2026-12-01 23:30:00"  # default unchanged
    ny = data(timezone="America/New_York")
    assert ny[0]["at"] == "2026-11-30T22:30:00Z" and ny[1]["at"] == "2026-12-01T07:00:00Z"
    utc = data(timezone="UTC")
    assert utc[0]["local"] == "2026-12-01T23:30:00Z"  # a zone-less string is read as UTC, not the viewer's local time
    with pytest.raises(ValueError, match="IANA"):
        data(timezone="Mars/Olympus")
