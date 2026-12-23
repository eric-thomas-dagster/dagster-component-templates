"""site_type workbook: data.parquet beside the page, config checks, and the page itself."""
import json
import re
import shutil
import subprocess

import pandas as pd
import pytest

pytest.importorskip("pyarrow")


def _runs(n=4):
    return pd.DataFrame({
        "runId": [f"r{i}" for i in range(n)],
        "jobName": (["etl", "ml"] * n)[:n],
        "status": (["SUCCESS", "FAILURE"] * n)[:n],
        "started_at": pd.date_range("2026-12-01", periods=n, freq="h", tz="US/Eastern"),
        "duration_seconds": [float(i) for i in range(n)],
        "tags": [[{"key": "a", "value": str(i)}] for i in range(n)],
        "secret": ["x"] * n,
    })


def _wb(mod, tmp_path, **workbook):
    return mod.StaticSiteComponent(asset_name="wb", site_type="workbook", upstream_asset_key="runs", output_dir=str(tmp_path / "site"),
                                   workbook=workbook or None)


def _cfg(tmp_path):
    html = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    return html, json.loads(re.search(r'id="wbcfg">(.*?)</script>', html, re.S).group(1))


def test_writes_parquet_and_page(mod, tmp_path):
    out = _wb(mod, tmp_path, exclude=["secret"], labels={"jobName": "Job"}, group_by=["jobName", "started_at:month"],
              formulas=[{"name": "failed", "formula": 'If([status] = "FAILURE", 1, 0)'}], summarize={"failed": "sum"},
              chart={"x": "started_at", "group": "status"}, links={"runId": "https://x.dagster.cloud/prod/runs/{runId}"}).write(_runs())
    assert set(out["files"]) >= {"index.html", "data.json", "data.parquet"}
    df = pd.read_parquet(tmp_path / "site" / "data.parquet")
    assert "secret" not in df.columns and len(df) == 4
    assert df["started_at"].dt.tz is None and df["started_at"].iloc[0] == pd.Timestamp("2026-12-01 05:00")  # naive UTC
    assert json.loads(df["tags"].iloc[1]) == [{"key": "a", "value": "1"}]  # lists become JSON text
    html, cfg = _cfg(tmp_path)
    assert cfg["rows"] == 4 and cfg["group_by"] == ["jobName", "started_at:month"] and "max_rows" not in cfg and "exclude" not in cfg
    assert "duckdb-wasm" in html and "function compile" in html and "FN_DOC" in html
    data = json.loads((tmp_path / "site" / "data.json").read_text(encoding="utf-8"))
    assert data["workbook"]["rows"] == 4 and data["workbook"]["data"] == "data.parquet"


@pytest.mark.parametrize("workbook, msg", [
    ({"formulas": [{"name": "x", "formula": "[nope] + 1"}]}, "nope"),
    ({"formulas": [{"name": "status", "formula": "1"}]}, "already exist"),
    ({"formulas": [{"name": "a", "formula": "1"}, {"name": "a", "formula": "2"}]}, "unique"),
    ({"group_by": ["team"]}, "team"),
    ({"chart": {"x": "missing"}}, "missing"),
    ({"links": {"runId": "javascript:alert(1)"}}, "http"),
    ({"links": {"runId": "https://x/{nope}"}}, "nope"),
    ({"links": {"runId": "{nope}"}}, "nope"),
    ({"max_rows": 3}, "max_rows"),
])
def test_rejects_bad_config(mod, tmp_path, workbook, msg):
    with pytest.raises(ValueError, match=msg):
        _wb(mod, tmp_path, **workbook).write(_runs())


def test_link_to_a_column_of_urls(mod, tmp_path):
    """links: {title: '{url}'} links each cell to that row's URL as it is (not URL-encoded into a template)."""
    _wb(mod, tmp_path, links={"jobName": "{runId}"}).write(_runs())
    html, cfg = _cfg(tmp_path)
    assert cfg["links"] == {"jobName": "{runId}"} and "the column already holds the link" in html


def test_formula_may_use_another_formula(mod, tmp_path):
    _wb(mod, tmp_path, formulas=[{"name": "mins", "formula": "[duration_seconds] / 60"}, {"name": "long", "formula": "If([mins] > 1, 1, 0)"}]).write(_runs())


def test_needs_upstream(mod, tmp_path):
    with pytest.raises(ValueError, match="upstream_asset_key"):
        mod.StaticSiteComponent(asset_name="wb", site_type="workbook", output_dir=str(tmp_path))


def test_page_script_parses(mod, tmp_path):
    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    js = tmp_path / "workbook.js"
    js.write_text(mod.WORKBOOK_JS, encoding="utf-8")
    r = subprocess.run([node, "--check", str(js)], capture_output=True, text=True, encoding="utf-8", errors="replace")
    assert r.returncode == 0, r.stderr


def test_new_options_leave_the_page_config_as_it_was(mod, tmp_path):
    """A workbook without the newer options gets the same page config as before (no mode, pivot, ... keys)."""
    _wb(mod, tmp_path, group_by=["jobName"]).write(_runs())
    _, cfg = _cfg(tmp_path)
    assert set(cfg) == {"group_by", "sort", "profile", "rows"}


# ---------------------------------------------------------------- the page's pure SQL builders, run under node, the SQL in DuckDB

def _sqlgen(mod, tmp_path, expr):
    """Evaluate a JS expression with the page script's sqlgen block in scope; returns its JSON value."""
    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    block = re.search(r"// ---- sqlgen:begin.*?// ---- sqlgen:end", mod.WORKBOOK_JS, re.S).group(0)
    js = tmp_path / "sqlgen.js"
    js.write_text(block + "\nprocess.stdout.write(JSON.stringify(" + expr + "));\n", encoding="utf-8")
    r = subprocess.run([node, str(js)], capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout)


def _duck(df, sql):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.register("base", df)
    return con.execute(sql).fetchdf()


_SRC = 'WITH d AS (SELECT * FROM base) '


def _pivot_frame():
    return pd.DataFrame({"job": ["a", "a", "b", "b", "b", None], "status": ["ok", "bad", "ok", "ok", "bad", "ok"],
                         "cost": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0], "user": ["u1", "u2", "u1", "u1", "u3", "u1"]})


def test_pivot_config(mod, tmp_path):
    _wb(mod, tmp_path, pivot={"rows": ["jobName"], "columns": ["started_at:month"], "values": [{"column": "duration_seconds", "agg": "sum"}]},
        mode="pivot").write(_runs())
    _, cfg = _cfg(tmp_path)
    assert cfg["mode"] == "pivot" and cfg["pivot"]["rows"] == ["jobName"] and cfg["pivot"]["max_columns"] == 50
    assert cfg["pivot"]["values"] == [{"column": "duration_seconds", "agg": "sum"}]


@pytest.mark.parametrize("workbook, msg", [
    ({"mode": "pivot"}, "pivot block"),
    ({"pivot": {"rows": ["team"]}}, "team"),
    ({"pivot": {"values": [{"column": "nope", "agg": "sum"}]}}, "nope"),
    ({"pivot": {"values": [{"agg": "sum"}]}}, "needs a column"),
    ({"pivot": {"max_columns": 0}}, "1-500"),
])
def test_pivot_rejects_bad_config(mod, tmp_path, workbook, msg):
    with pytest.raises(ValueError, match=msg):
        _wb(mod, tmp_path, **workbook).write(_runs())


def test_pivot_sql_matches_pandas(mod, tmp_path):
    """Rows x columns x values with ROLLUP subtotals, row totals per value and the grand total, against pandas."""
    df = _pivot_frame()
    o = {"src": _SRC, "where": "", "rows": [{"expr": '"job"'}], "cols": [{"expr": '"status"'}], "maxCols": 50, "maxRows": 5000,
         "vals": [{"c": "cost", "a": "sum", "kind": "num"}, {"c": "user", "a": "count_distinct", "kind": "num"}, {"c": "", "a": "count", "kind": "num"}]}
    keys_sql = _sqlgen(mod, tmp_path, "pivotKeysSql(%s)" % json.dumps(o))
    keys = _duck(df, keys_sql)
    assert list(keys["__k0"]) == ["bad", "ok"] and int(keys["__total"].iloc[0]) == 2
    sql = _sqlgen(mod, tmp_path, "pivotSql(%s, %s)" % (json.dumps(o), json.dumps([["bad"], ["ok"]])))
    assert "ROLLUP" in sql and "LIMIT 5001" in sql
    out = _duck(df, sql)
    grand = out[out["__g0"] == 1].iloc[0]
    assert grand["__x1_0"] == 14.0 and grand["__x0_0"] == 7.0 and grand["__t0"] == 21.0 and grand["__t1"] == 3 and grand["__t2"] == 6
    b = out[(out["__g0"] == 0) & (out["__r0"] == "b")].iloc[0]
    want = df[df.job == "b"].pivot_table(index="job", columns="status", values="cost", aggfunc="sum")
    assert b["__x0_0"] == want.loc["b", "bad"] and b["__x1_0"] == want.loc["b", "ok"] and b["__x1_1"] == 1 and b["__x0_2"] == 1
    empty = out[(out["__g0"] == 0) & out["__r0"].isna()].iloc[0]  # missing row keys are a row of their own, not dropped
    assert empty["__t0"] == 6.0
    assert list(out["__g0"])[0] == 1  # the grand total first, so a row cap drops leaves before totals


def test_pivot_sql_caps_columns_and_handles_time_keys(mod, tmp_path):
    df = pd.DataFrame({"t": pd.to_datetime(["2026-01-05", "2026-01-20", "2026-02-03", "2026-03-09", "2026-03-10", "2026-03-11"]),
                       "v": [1, 2, 3, 4, 5, 6]})
    dm = {"expr": "DATE_TRUNC('month', CAST(\"t\" AS TIMESTAMP))", "time": True}
    o = {"src": _SRC, "where": "", "rows": [], "cols": [dm], "maxCols": 2, "maxRows": 10, "vals": [{"c": "v", "a": "max", "kind": "num"}]}
    keys = _duck(df, _sqlgen(mod, tmp_path, "pivotKeysSql(%s)" % json.dumps(o)))
    assert len(keys) == 2 and int(keys["__total"].iloc[0]) == 3  # the 2 most common months (Mar, Jan) of 3, in time order
    ms = [int(k) for k in keys["__k0"]]
    assert ms == sorted(ms) and pd.to_datetime(ms[1], unit="ms") == pd.Timestamp("2026-03-01")
    out = _duck(df, _sqlgen(mod, tmp_path, "pivotSql(%s, %s)" % (json.dumps(o), json.dumps([[m] for m in ms]))))
    assert len(out) == 1 and out["__x0_0"].iloc[0] == 2 and out["__x1_0"].iloc[0] == 6 and out["__t0"].iloc[0] == 6  # no row levels: one row


def test_formatting_config(mod, tmp_path):
    rules = {"duration_seconds": [{"bar": "accent"}, {"op": ">", "value": 2, "background": "bad"}], "status": [{"op": "=", "value": "FAILURE", "color": "#b42318"}],
             "started_at": [{"op": "empty", "background": "warn"}]}
    _wb(mod, tmp_path, formatting=rules).write(_runs())
    _, cfg = _cfg(tmp_path)
    assert cfg["formatting"]["duration_seconds"] == [{"bar": "accent"}, {"op": ">", "value": 2.0, "background": "bad"}]


@pytest.mark.parametrize("rule, msg", [
    ({"op": ">", "value": 1}, "color or background"),
    ({"op": ">", "background": "bad"}, "needs a value"),
    ({"op": "between", "value": 1, "background": "bad"}, "value2"),
    ({"scale": ["white"]}, "2 or 3"),
    ({"scale": ["white", "good"], "bar": "accent"}, "one of"),
    ({"bar": "url(x)"}, "hex"),
])
def test_formatting_rejects_bad_rules(mod, tmp_path, rule, msg):
    with pytest.raises(ValueError, match=msg):
        _wb(mod, tmp_path, formatting={"duration_seconds": [rule]}).write(_runs())
    with pytest.raises(ValueError, match="nope"):
        _wb(mod, tmp_path, formatting={"nope": [{"bar": "accent"}]}).write(_runs())


def test_formatting_styles(mod, tmp_path):
    got = _sqlgen(mod, tmp_path, """[
      cfStyle([{op: ">", value: 10, background: "bad"}], 11, null), cfStyle([{op: ">", value: 10, background: "bad"}], 10, null),
      cfStyle([{op: "between", value: 1, value2: 3, color: "good"}], 3, null), cfStyle([{op: "=", value: "FAILURE", color: "bad"}], "FAILURE", null),
      cfStyle([{op: "contains", value: "fail", background: "warn"}], "FAILURE", null), cfStyle([{op: "empty", background: "muted"}], null, null),
      cfStyle([{scale: ["white", "good"]}], 0, {lo: 0, hi: 10}), cfStyle([{scale: ["white", "good"]}], 10, {lo: 0, hi: 10}),
      cfStyle([{scale: ["bad", "white", "good"]}], 5, {lo: 0, hi: 10}), cfStyle([{bar: "good"}], 5, {lo: 0, hi: 10}),
      cfStyle([{op: ">", value: 1, background: "bad"}, {op: ">", value: 0, background: "good"}], 2, null),
      cfStyle([{scale: ["white", "good"]}, {op: ">", value: 8, background: "#123456"}], 9, {lo: 0, hi: 10})
    ]""")
    assert got[0] == "background-color:#fde2e1;" and got[1] == ""
    assert "color:#17803d" in got[2] and "color:#b42318" in got[3] and got[4] == "background-color:#fef3c7;" and "rgba" in got[5]
    assert got[6] == "background-color:rgb(255,255,255);" and got[7] == "background-color:rgb(87,187,138);" and got[8] == "background-color:rgb(255,255,255);"
    assert "linear-gradient" in got[9] and "50.0%" in got[9]
    assert got[10] == "background-color:#fde2e1;"  # the first rule that matches wins
    assert got[11] == "background-color:#123456;"  # a matching rule beats the scale


def test_sql_mode_config(mod, tmp_path):
    _wb(mod, tmp_path, sql={"query": "SELECT jobName, COUNT(*) AS n FROM data GROUP BY 1"}, mode="sql").write(_runs())
    _, cfg = _cfg(tmp_path)
    assert cfg["mode"] == "sql" and cfg["sql"] == {"query": "SELECT jobName, COUNT(*) AS n FROM data GROUP BY 1", "max_rows": 100000}
    with pytest.raises(ValueError, match="sql block"):
        _wb(mod, tmp_path, mode="sql").write(_runs())


def test_sql_mode_is_read_only(mod, tmp_path):
    cases = ["SELECT 1", "with x as (select 1) select * from x", "FROM data", "  -- note\nSELECT 'drop table x; delete' AS s;",
             'SELECT "update" FROM data', "SUMMARIZE data", "PIVOT data ON status USING count(*)",
             "DROP TABLE base", "SELECT 1; DROP TABLE base", "CREATE TABLE x AS SELECT 1", "INSERT INTO base VALUES (1)",
             "SELECT * FROM data; SELECT 2", "ATTACH 'x.db'", "SELECT 1 /* ok */ ; ", "COPY base TO 'x.csv'", "", "SET threads = 1"]
    got = _sqlgen(mod, tmp_path, "%s.map(sqlCheck)" % json.dumps(cases))
    assert got[:7] == [None] * 7, got[:7]
    assert all(got[7:13]) and got[13] is None and got[14] and got[15] and got[16], got


def test_sql_mode_result_table(mod, tmp_path):
    """The query is kept as the temp table wbsql (capped), which the grid then reads like the rows."""
    df = _pivot_frame()
    sql = _sqlgen(mod, tmp_path, 'sqlWrap("SELECT job, SUM(cost) AS cost FROM data GROUP BY 1 ORDER BY 2 DESC;", 2)')
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.register("base", df)
    con.execute("CREATE VIEW data AS SELECT * FROM base")
    con.execute(sql)
    assert con.execute("SELECT * FROM wbsql").fetchall() == [("b", 12.0), (None, 6.0)]


def _teams():
    return pd.DataFrame({"id": [1, 2], "team": ["data", "ml"], "secret": ["s", "s"],
                         "since": pd.to_datetime(["2026-01-01", "2026-02-01"]).tz_localize("UTC")})


def _wb_tables(mod, tmp_path, **workbook):
    runs = _runs().assign(team_id=[1, 2, 1, 3])
    workbook = {"tables": [{"name": "teams", "upstream_asset_key": "team_table", "exclude": ["secret"]}], **workbook}
    return _wb(mod, tmp_path, **workbook).write(runs, page_rows={"team_table": _teams()})


def test_tables_are_written_as_their_own_parquet(mod, tmp_path):
    out = _wb_tables(mod, tmp_path, joins=[{"table": "teams", "on": {"team_id": "id"}}], group_by=["teams.team"],
                     formulas=[{"name": "is_ml", "formula": 'If([teams.team] = "ml", 1, 0)'}])
    assert "table_teams.parquet" in out["files"]
    t = pd.read_parquet(tmp_path / "site" / "table_teams.parquet")
    assert list(t.columns) == ["id", "team", "since"] and t["since"].dt.tz is None  # excluded, times naive UTC like the rows
    _, cfg = _cfg(tmp_path)
    assert cfg["tables"] == [{"name": "teams", "label": "teams", "data": "table_teams.parquet", "columns": ["id", "team", "since"], "rows": 2}]
    assert cfg["joins"] == [{"table": "teams", "on": {"team_id": "id"}, "how": "left"}]
    assert "team_table" not in json.dumps(cfg)  # asset keys stay out of the page
    data = json.loads((tmp_path / "site" / "data.json").read_text(encoding="utf-8"))
    assert data["workbook"]["tables"][0]["data"] == "table_teams.parquet"


@pytest.mark.parametrize("workbook, msg", [
    ({"joins": [{"table": "users", "on": {"team_id": "id"}}]}, "isn't in workbook.tables"),
    ({"joins": [{"table": "teams", "on": {"nope": "id"}}]}, "nope"),
    ({"joins": [{"table": "teams", "on": {"team_id": "nope"}}]}, "nope"),
    ({"joins": [{"table": "teams", "on": {}}]}, "needs on"),
    ({"group_by": ["teams.team"]}, "teams.team"),  # joined columns only exist with the join
])
def test_tables_reject_bad_config(mod, tmp_path, workbook, msg):
    with pytest.raises(ValueError, match=msg):
        _wb_tables(mod, tmp_path, **workbook)


def test_tables_need_names_and_rows(mod, tmp_path):
    with pytest.raises(ValueError, match="lowercase"):
        _wb(mod, tmp_path, tables=[{"name": "data", "upstream_asset_key": "x"}]).write(_runs())
    with pytest.raises(ValueError, match="no rows for teams"):
        _wb(mod, tmp_path, tables=[{"name": "teams", "upstream_asset_key": "x"}]).write(_runs())


def test_tables_become_asset_inputs(mod, tmp_path):
    comp = _wb(mod, tmp_path, tables=[{"name": "teams", "upstream_asset_key": "team_table"}])
    asset = list(comp.build_defs(None).assets)[0]
    keys = {k.to_user_string() for k in asset.keys_by_input_name.values()}
    assert keys == {"runs", "team_table"}


def test_join_sql(mod, tmp_path):
    """Left and inner joins, a key of another type compared as text, and a second join keyed on the first's column."""
    runs = pd.DataFrame({"run": ["a", "b", "c", "d"], "team_id": [1, 2, 1, 9]})
    teams = pd.DataFrame({"id": ["1", "2"], "team": ["data", "ml"], "region_id": [10, 20]})
    regions = pd.DataFrame({"id": [10, 20], "region": ["us", "eu"]})
    cols = {"base": [{"name": "run", "type": "VARCHAR"}, {"name": "team_id", "type": "BIGINT"}],
            "teams": [{"name": "id", "type": "VARCHAR"}, {"name": "team", "type": "VARCHAR"}, {"name": "region_id", "type": "BIGINT"}],
            "regions": [{"name": "id", "type": "BIGINT"}, {"name": "region", "type": "VARCHAR"}]}
    js = [{"t": "teams", "on": [["team_id", "id"]], "h": "left"}, {"t": "regions", "on": [["teams.region_id", "id"]], "h": "left"}]
    sql = _sqlgen(mod, tmp_path, "joinSql(%s, %s)" % (json.dumps(js), json.dumps(cols)))
    assert "CAST(b.\"team_id\" AS VARCHAR) = CAST(t1.\"id\" AS VARCHAR)" in sql and 't1."region_id" = t2."id"' in sql
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    for n, f in (("base", runs), ("teams", teams), ("regions", regions)):
        con.register(n, f)
    out = con.execute(sql + " ORDER BY run").fetchdf()
    assert list(out.columns) == ["run", "team_id", "teams.id", "teams.team", "teams.region_id", "regions.id", "regions.region"]
    assert list(out["regions.region"].fillna("-")) == ["us", "eu", "us", "-"]  # left join keeps the run without a team
    js[0]["h"] = "inner"
    inner = _sqlgen(mod, tmp_path, "joinSql(%s, %s)" % (json.dumps(js), json.dumps(cols)))
    assert len(con.execute(inner).fetchall()) == 3


def test_views_config(mod, tmp_path):
    views = [{"name": "Failures", "description": "failed runs", "filters": {"status": "FAILURE", "duration_seconds": {"min": 1}}, "sort_by": "started_at"},
             {"name": "By job", "pivot": {"rows": ["jobName"]}, "mode": "pivot", "formulas": [{"name": "mins", "formula": "[duration_seconds] / 60"}],
              "formatting": {"mins": [{"bar": "accent"}]}},
             {"name": "SQL", "query": "SELECT 1 AS x"}]
    _wb(mod, tmp_path, views=views, saved_views=True, pivot={}, sql={}).write(_runs())
    html, cfg = _cfg(tmp_path)
    assert [v["name"] for v in cfg["views"]] == ["Failures", "By job", "SQL"] and cfg["saved_views"] is True
    assert cfg["views"][0]["filters"] == {"status": "FAILURE", "duration_seconds": {"min": 1}}
    assert "wbviews:" in html and "#view=" in html


@pytest.mark.parametrize("workbook, msg", [
    ({"views": [{"name": "a"}, {"name": "a"}]}, "unique"),
    ({"views": [{"name": " "}]}, "needs a name"),
    ({"views": [{"name": "a", "mode": "pivot"}]}, "needs workbook.pivot"),
    ({"views": [{"name": "a", "query": "SELECT 1"}]}, "needs workbook.sql"),
    ({"views": [{"name": "a", "group_by": ["team"]}]}, "'a'.*team"),
    ({"views": [{"name": "a", "filters": {"nope": 1}}]}, "nope"),
    ({"views": [{"name": "a", "joins": [{"table": "x", "on": {"a": "b"}}]}]}, "isn't in workbook.tables"),
])
def test_views_reject_bad_config(mod, tmp_path, workbook, msg):
    with pytest.raises(ValueError, match=msg):
        _wb(mod, tmp_path, **workbook).write(_runs())


def test_view_may_use_its_own_join_and_formulas(mod, tmp_path):
    _wb_tables(mod, tmp_path, views=[{"name": "teams", "joins": [{"table": "teams", "on": {"team_id": "id"}}], "group_by": ["teams.team"],
                                      "formulas": [{"name": "ml", "formula": 'If([teams.team] = "ml", 1, 0)'}], "summarize": {"ml": "sum"}}])
