"""asset_check_monitor_site: a monitoring site for the asset checks of a Dagster+ deployment, built around what
enhanced_data_quality_checks records (thresholds, observed values, history, blocking vs warning outcomes).

The asset writes a folder (index.html + Vercel functions) that static_site_publish (target: vercel) deploys:

  /                       Overview: checks, passing vs failing vs warning, blocking failures, pass rate, evaluations per day.
  /#/checks               Every check with its asset, type, severity, blocking flag, last outcome, history and observed value.
  /#/check/<asset>::<n>   One check: the latest evaluation's thresholds and observed value, its trend against those thresholds,
                          every evaluation in the window (outcome, severity, value, run), all recorded metadata, and Run now.

The page reads live data on open through its own functions (api/state.js, api/check.js), which query the Dagster+ GraphQL API
with a token from the host's env var (token_env_var). Run now (api/run.js) executes just that check through the same API.
No token is written into the files, and none reaches the browser. Deploy it behind Vercel protection (vercel_protection: all).
"""
import json
import os
import re
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator

SNAPSHOT_MAX_BYTES = 20 * 1024 * 1024
ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def folder_snapshot(folder: str) -> Optional[Dict[str, str]]:
    """Every file under folder as {relative path: base64}, so the asset value carries the site itself (Dagster+ Serverless
    runs start in a fresh container, so a later static_site_publish run can't rely on the folder). None past 20 MB."""
    import base64 as _b64
    out, total = {}, 0
    for root, _, names in os.walk(folder):
        for n in names:
            p = os.path.join(root, n)
            total += os.path.getsize(p)
            if total > SNAPSHOT_MAX_BYTES:
                return None
            with open(p, "rb") as f:
                out[os.path.relpath(p, folder).replace("\\", "/")] = _b64.b64encode(f.read()).decode("ascii")
    return out


class CheckSelection(dg.Model):
    """Which checks the site shows. A check matches when its asset passes every asset filter you set and its name matches
    name_patterns (if set). With nothing set, every asset check in the deployment is shown."""
    groups: Optional[List[str]] = Field(default=None, description="Groups of the checked assets, e.g. [ingestion, marts].")
    kinds: Optional[List[str]] = Field(default=None, description="Kinds of the checked assets (any of).")
    key_prefixes: Optional[List[str]] = Field(default=None, description="Asset key prefixes (any of), e.g. [marts].")
    keys: Optional[List[str]] = Field(default=None, description="Exact asset keys whose checks to show.")
    tags: Optional[Dict[str, str]] = Field(default=None, description="Asset tags that must all match (empty value: any value).")
    name_patterns: Optional[List[str]] = Field(default=None, description="Regexes; a check is shown if its name matches any, "
                                               "e.g. ['_row_count$', '_null_check$'].")
    exclude_checks: Optional[List[str]] = Field(default=None, description="Checks never to show, as <asset key>:<check name>.")


class NavLink(dg.Model):
    label: str = Field(description="Link text.")
    href: str = Field(description="URL, e.g. the ingestion monitor site.")


class AssetCheckMonitorSiteComponent(dg.Component, dg.Model, dg.Resolvable):
    """Asset check monitoring site for a Dagster+ deployment: overview, every check with its status, severity and blocking flag,
    a page per check with its thresholds, observed values and history, and a Run now button. Built around
    enhanced_data_quality_checks' metadata. Live data through its own Vercel functions; the token stays in the host's env."""

    asset_name: str = Field(description="Name of the asset that writes the site folder.")
    output_dir: str = Field(description="Folder to write the site into (index.html, api/*.js, package.json, vercel.json).")
    graphql_url: str = Field(description="Dagster+ GraphQL endpoint of the deployment, e.g. https://my-org.dagster.cloud/prod/graphql.")
    token_env_var: str = Field(default="DAGSTER_CLOUD_API_TOKEN", description="Env var on the host (Vercel) holding a Dagster+ user "
                               "token. Read by the functions only; it never reaches the page.")
    ui_url: Optional[str] = Field(default=None, description="Dagster+ UI base for links (default: graphql_url without /graphql).")
    selection: CheckSelection = Field(default_factory=CheckSelection, description="Which checks to show.")
    run_now: bool = Field(default=True, description="Show a Run now button on each check (runs only checks in selection).")
    history: int = Field(default=20, ge=2, le=100, description="Evaluations read per check (history table, trend and pass rate).")
    lookback_days: int = Field(default=7, ge=1, le=90, description="Window for the evaluations-per-day chart and the pass rate.")
    refresh_seconds: int = Field(default=60, ge=0, description="Reload the data this often while the page is open (0: never).")
    site_title: str = Field(default="Data quality", description="Page title.")
    tagline: Optional[str] = Field(default=None, description="Line under the title, e.g. the deployment name.")
    accent: str = Field(default="#0e9384", description="Accent color.")
    theme: Literal["auto", "light", "dark"] = Field(default="auto", description="Color theme (auto follows the system; the page has a toggle).")
    links: Optional[List[NavLink]] = Field(default=None, description="Extra header links, e.g. to the ingestion monitor site.")
    max_duration_seconds: int = Field(default=60, description="Vercel function time limit.")
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="after")
    def _check(self):
        if not re.match(r"^https?://", self.graphql_url):
            raise ValueError("graphql_url must be an http(s) URL, e.g. https://my-org.dagster.cloud/prod/graphql")
        if not ENV_NAME.match(self.token_env_var):
            raise ValueError(f"token_env_var must name an environment variable (letters, digits, _), not hold a secret: got {self.token_env_var[:4]}...")
        for p in self.selection.name_patterns or []:
            re.compile(p)
        return self

    def config(self) -> Dict[str, Any]:
        """What the functions read (api/_config.json). Env var names only, never their values."""
        ui = (self.ui_url or re.sub(r"/graphql/?$", "", self.graphql_url)).rstrip("/")
        return {"graphql_url": self.graphql_url, "token_env_var": self.token_env_var, "ui_url": ui,
                "selection": self.selection.model_dump(), "run_now": self.run_now, "history": self.history,
                "lookback_days": self.lookback_days}

    def page_config(self) -> Dict[str, Any]:
        return {"title": self.site_title, "tagline": self.tagline, "accent": self.accent, "theme": self.theme,
                "run_now": self.run_now, "refresh_seconds": self.refresh_seconds, "lookback_days": self.lookback_days,
                "links": [link.model_dump() for link in (self.links or [])]}

    def site_files(self) -> Dict[str, str]:
        fns = {"api/state.js": self.max_duration_seconds, "api/check.js": self.max_duration_seconds, "api/run.js": 30}
        return {
            "index.html": PAGE_HTML.replace("__TITLE__", _esc(self.site_title))
                                   .replace("__PAGECFG__", json.dumps(self.page_config()).replace("</", "<\\/")),
            "api/_config.json": json.dumps(self.config(), indent=2) + "\n",
            "api/_dagster.js": DAGSTER_JS,
            "api/state.js": STATE_JS,
            "api/check.js": CHECK_JS,
            "api/run.js": RUN_JS,
            "package.json": json.dumps({"private": True, "dependencies": {}}, indent=2) + "\n",
            "vercel.json": json.dumps({"functions": {k: {"maxDuration": v} for k, v in fns.items()}}, indent=2) + "\n",
        }

    def write(self) -> Dict[str, Any]:
        """Write every file; returns {output_dir, index_path, files, snapshot} (the shape static_site_publish takes)."""
        os.makedirs(self.output_dir, exist_ok=True)
        written = []
        for rel, text in self.site_files().items():
            path = os.path.join(self.output_dir, *rel.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
            written.append(rel)
        return {"output_dir": os.path.abspath(self.output_dir), "index_path": os.path.abspath(os.path.join(self.output_dir, "index.html")),
                "files": written, "pages": 1, "snapshot": folder_snapshot(self.output_dir)}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        @dg.asset(name=self.asset_name, group_name=self.group_name, kinds={"html", "vercel"},
                  description=self.description or f"Asset check monitor site for {self.graphql_url}, written to {self.output_dir}.")
        def _site(context: dg.AssetExecutionContext):
            result = component.write()
            context.add_output_metadata({"index_path": dg.MetadataValue.path(result["index_path"]),
                                         "files": dg.MetadataValue.json(result["files"])})
            return result

        return dg.Definitions(assets=[_site])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""


def _esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


# =====================================================================================================================
# Vercel functions (Node 18+). Files starting with _ are not routes.
# =====================================================================================================================

DAGSTER_JS = r"""// api/_dagster.js -- written by the asset_check_monitor_site component. Shared by api/state.js, api/check.js and api/run.js.
// The Dagster+ token comes from the host's env var (CFG.token_env_var) and is only ever sent to CFG.graphql_url.
const CFG = require("./_config.json");

async function gql(query, variables) {
  const headers = { "Content-Type": "application/json" };
  const token = process.env[CFG.token_env_var];
  if (token) headers["Dagster-Cloud-Api-Token"] = token;
  const r = await fetch(CFG.graphql_url, { method: "POST", headers, body: JSON.stringify({ query, variables: variables || {} }) });
  const text = await r.text();
  let body;
  try { body = JSON.parse(text); } catch (e) { throw new Error(`Dagster API HTTP ${r.status}: ${text.slice(0, 200)}`); }
  if (body.errors && body.errors.length) throw new Error(body.errors[0].message);
  if (!r.ok) throw new Error(`Dagster API HTTP ${r.status}`);
  return body.data;
}

const keyStr = (path) => path.join("/");
const keyPath = (s) => String(s || "").split("/").map((p) => p.trim()).filter(Boolean);
const checkId = (key, name) => `${key}:${name}`;

const META = `metadataEntries { label description __typename
  ... on TextMetadataEntry { text } ... on IntMetadataEntry { intValue intRepr } ... on FloatMetadataEntry { floatValue }
  ... on BoolMetadataEntry { boolValue } ... on JsonMetadataEntry { jsonString } ... on MarkdownMetadataEntry { mdStr }
  ... on UrlMetadataEntry { url } ... on PathMetadataEntry { path } ... on TimestampMetadataEntry { timestamp } }`;

const NODES = `query CheckNodes { assetNodes {
  assetKey { path } groupName kinds tags { key value } jobNames isMaterializable
  repository { name location { name } }
  assetChecksOrError { __typename ... on AssetChecks { checks { name description blocking jobNames canExecuteIndividually } } }
} }`;

const EXEC = `id runId status timestamp stepKey
  evaluation { severity success timestamp description targetMaterialization { runId timestamp } ${META} }`;

function matchesAsset(node, sel) {
  sel = sel || {};
  const key = keyStr(node.assetKey.path);
  if ((sel.keys || []).length && !sel.keys.includes(key)) return false;
  const any = (want, have) => !want || !want.length || want.some((w) => have.includes(w));
  if (sel.groups && sel.groups.length && !sel.groups.includes(node.groupName)) return false;
  if (!any(sel.kinds, node.kinds || [])) return false;
  if (sel.key_prefixes && sel.key_prefixes.length && !sel.key_prefixes.some((p) => key === p || key.startsWith(p.replace(/\/$/, "") + "/"))) return false;
  const tags = Object.fromEntries((node.tags || []).map((t) => [t.key, t.value]));
  for (const [k, v] of Object.entries(sel.tags || {})) {
    if (!(k in tags) || (v && tags[k] !== v)) return false;
  }
  return true;
}

function matchesCheck(node, check, sel) {
  sel = sel || {};
  if (!matchesAsset(node, sel)) return false;
  if ((sel.exclude_checks || []).includes(checkId(keyStr(node.assetKey.path), check.name))) return false;
  const pats = sel.name_patterns || [];
  return !pats.length || pats.some((p) => new RegExp(p).test(check.name));
}

// Every check in the selection, with its asset node.
async function selectedChecks() {
  const nodes = (await gql(NODES)).assetNodes || [];
  const out = [];
  for (const n of nodes) {
    const checks = (n.assetChecksOrError && n.assetChecksOrError.checks) || [];
    for (const c of checks) if (matchesCheck(n, c, CFG.selection)) out.push({ node: n, check: c });
  }
  return out;
}

// History for many checks at once: one aliased assetCheckExecutions field per check, 25 checks per request.
async function histories(items, limit) {
  const out = {};
  for (let i = 0; i < items.length; i += 25) {
    const chunk = items.slice(i, i + 25);
    const fields = chunk.map((it, j) => `c${j}: assetCheckExecutions(assetKey: { path: ${JSON.stringify(it.node.assetKey.path)} }, checkName: ${JSON.stringify(it.check.name)}, limit: ${limit}) { ${EXEC} }`);
    const data = await gql(`query CheckHistory { ${fields.join("\n")} }`);
    chunk.forEach((it, j) => { out[checkId(keyStr(it.node.assetKey.path), it.check.name)] = data[`c${j}`] || []; });
  }
  return out;
}

// Check types enhanced_data_quality_checks creates; its default check names end in the type (<asset>_<type>).
const TYPES = ["anomaly_detection", "benford_law", "correlation", "cross_table", "distinct", "distribution_change", "duration_anomaly",
  "entropy", "null_check", "pattern", "percent_delta", "predicted_range", "range_check", "row_count", "static_threshold",
  "uniqueness", "value_set", "data_type", "custom_sql", "dataframe_query", "custom_dataframe", "freshness", "schema"];
function checkType(name, description) {
  const s = `${name} ${description || ""}`.toLowerCase();
  const t = TYPES.find((x) => s.includes(x));
  return t || "custom";
}

// Metadata keys enhanced_data_quality_checks records: the observed value and the thresholds it was compared with.
const VALUE_KEYS = ["current_value", "metric_value", "row_count", "observed_value", "value", "valid_percentage", "anomaly_score",
  "max_anomaly_score", "max_deviation", "max_delta", "entropy_value", "correlation", "total_nulls", "null_percentage", "p_value",
  "duplicate_count", "distinct_count", "query_result"];
const THRESHOLD_KEYS = ["threshold", "expected_min", "expected_max", "min_value", "max_value", "min_rows", "max_rows", "lower_bound",
  "upper_bound", "expected", "required_percentage", "tolerance_pct", "allowed_failures", "significance_level", "max_null_percentage"];

function metaValue(e) {
  if (!e) return null;
  if (e.intValue != null) return Number(e.intValue);
  if (e.intRepr != null && !isNaN(Number(e.intRepr))) return Number(e.intRepr);
  if (e.floatValue != null) return Number(e.floatValue);
  if (e.boolValue != null) return e.boolValue;
  if (e.text != null) return isNaN(Number(e.text)) || e.text === "" ? e.text : Number(e.text);
  if (e.jsonString != null) { try { return JSON.parse(e.jsonString); } catch (x) { return e.jsonString; } }
  return e.url || e.path || e.mdStr || (e.timestamp != null ? e.timestamp : null);
}

function metaMap(evaluation) {
  const m = {};
  for (const e of (evaluation && evaluation.metadataEntries) || []) m[e.label] = metaValue(e);
  return m;
}

function observed(m) {
  for (const k of VALUE_KEYS) if (typeof m[k] === "number") return { key: k, value: m[k] };
  return null;
}

function thresholds(m) {
  const out = {};
  for (const k of THRESHOLD_KEYS) if (m[k] != null && typeof m[k] !== "object") out[k] = m[k];
  return out;
}

// passing | failing (ERROR) | warning (WARN) | errored (the check itself crashed) | running | skipped | never
function outcome(x) {
  if (!x) return "never";
  if (x.status === "IN_PROGRESS") return "running";
  if (x.status === "EXECUTION_FAILED") return "errored";
  if (x.status === "SKIPPED") return "skipped";
  const ev = x.evaluation;
  if (!ev) return x.status === "SUCCEEDED" ? "passing" : x.status === "FAILED" ? "failing" : "never";
  if (ev.success) return "passing";
  return ev.severity === "WARN" ? "warning" : "failing";
}

function execRow(x) {
  const m = metaMap(x.evaluation);
  const ob = observed(m);
  return { id: x.id, run_id: x.runId, status: x.status, outcome: outcome(x), timestamp: (x.evaluation && x.evaluation.timestamp) || x.timestamp,
           severity: x.evaluation ? x.evaluation.severity : null, description: x.evaluation ? x.evaluation.description : null,
           value: ob ? ob.value : null, value_key: ob ? ob.key : null, thresholds: thresholds(m),
           target_materialization: x.evaluation && x.evaluation.targetMaterialization ? x.evaluation.targetMaterialization.timestamp : null };
}

function summarizeCheck(item, execs, now) {
  const key = keyStr(item.node.assetKey.path);
  const rows = (execs || []).map(execRow);
  const last = rows[0] || null;
  const since = now - CFG.lookback_days * 86400;
  const evald = rows.filter((r) => ["passing", "failing", "warning"].includes(r.outcome));
  const recent = evald.filter((r) => (r.timestamp || 0) >= since);
  const lastMeta = execs && execs[0] ? metaMap(execs[0].evaluation) : {};
  return {
    id: checkId(key, item.check.name), asset: key, asset_path: item.node.assetKey.path, name: item.check.name,
    description: item.check.description, type: checkType(item.check.name, item.check.description), blocking: !!item.check.blocking,
    group: item.node.groupName, kinds: item.node.kinds || [], status: last ? last.outcome : "never", last,
    severity: last && last.severity ? last.severity : null,
    value: last ? last.value : null, value_key: last ? last.value_key : null, thresholds: last ? last.thresholds : {},
    failed_groups: Array.isArray(lastMeta.failed_groups) ? lastMeta.failed_groups.length : null,
    pass_rate: evald.length ? evald.filter((r) => r.outcome === "passing").length / evald.length : null,
    evaluations: rows.length, recent_evaluations: recent.length,
    history: rows.map((r) => ({ id: r.id, run_id: r.run_id, outcome: r.outcome, timestamp: r.timestamp, value: r.value })),
    can_run: CFG.run_now && (item.check.jobNames || []).length > 0,
    individually: item.check.canExecuteIndividually !== "REQUIRES_MATERIALIZATION",
  };
}

async function loadState(now) {
  now = now || Date.now() / 1000;
  const items = await selectedChecks();
  const hist = await histories(items, CFG.history);
  const checks = items.map((it) => summarizeCheck(it, hist[checkId(keyStr(it.node.assetKey.path), it.check.name)], now))
    .sort((a, b) => a.asset.localeCompare(b.asset) || a.name.localeCompare(b.name));
  const count = (s) => checks.filter((c) => c.status === s).length;
  const since = now - CFG.lookback_days * 86400;
  const days = {};
  for (let i = CFG.lookback_days - 1; i >= 0; i--) {
    const d = new Date((now - i * 86400) * 1000).toISOString().slice(0, 10);
    days[d] = { day: d, passing: 0, failing: 0, warning: 0 };
  }
  let evals = 0, passed = 0;
  const recentFailures = [];
  for (const c of checks) {
    for (const h of c.history) {
      if (!["passing", "failing", "warning"].includes(h.outcome) || (h.timestamp || 0) < since) continue;
      evals += 1; if (h.outcome === "passing") passed += 1;
      const d = new Date(h.timestamp * 1000).toISOString().slice(0, 10);
      if (days[d]) days[d][h.outcome] += 1;
      if (h.outcome !== "passing") recentFailures.push({ check: c.id, asset: c.asset, name: c.name, outcome: h.outcome, timestamp: h.timestamp,
                                                        run_id: h.run_id, blocking: c.blocking, value: h.value });
    }
  }
  recentFailures.sort((a, b) => b.timestamp - a.timestamp);
  const types = {};
  for (const c of checks) {
    const t = (types[c.type] = types[c.type] || { type: c.type, checks: 0, passing: 0, failing: 0, warning: 0 });
    t.checks += 1; if (t[c.status] != null) t[c.status] += 1;
  }
  return {
    generated_at: now, ui_url: CFG.ui_url, lookback_days: CFG.lookback_days, run_now: CFG.run_now,
    summary: {
      checks: checks.length, assets: new Set(checks.map((c) => c.asset)).size,
      passing: count("passing"), failing: count("failing"), warning: count("warning"), errored: count("errored"),
      running: count("running"), never: count("never"), skipped: count("skipped"),
      blocking: checks.filter((c) => c.blocking).length,
      blocking_failures: checks.filter((c) => c.blocking && c.status === "failing").length,
      evaluations: evals, pass_rate: evals ? passed / evals : null,
      last_evaluation: checks.reduce((m, c) => Math.max(m, (c.last && c.last.timestamp) || 0), 0) || null,
    },
    per_day: Object.values(days), by_type: Object.values(types).sort((a, b) => b.checks - a.checks),
    recent_failures: recentFailures.slice(0, 15), checks,
  };
}

function readBody(req) {
  if (req.body && typeof req.body === "object") return req.body;
  try { return JSON.parse(req.body || "{}"); } catch (e) { return {}; }
}

// POSTs must come from the page itself (same origin): a form or script on another site can't launch runs.
function sameOrigin(req) {
  const origin = req.headers && (req.headers.origin || req.headers.referer);
  const host = req.headers && (req.headers["x-forwarded-host"] || req.headers.host);
  if (!origin || !host) return false;
  try { return new URL(origin).host === host; } catch (e) { return false; }
}

function send(res, status, body) {
  res.setHeader("Cache-Control", "no-store");
  res.status(status).json(body);
}

const errMsg = (e) => String((e && e.message) || e).slice(0, 300);

module.exports = { CFG, gql, keyStr, keyPath, checkId, META, NODES, EXEC, matchesAsset, matchesCheck, selectedChecks, histories,
                   checkType, metaValue, metaMap, observed, thresholds, outcome, execRow, summarizeCheck, loadState,
                   readBody, sameOrigin, send, errMsg };
"""

STATE_JS = r"""// api/state.js -- written by the asset_check_monitor_site component. GET -> overview + every check (live).
const D = require("./_dagster.js");

module.exports = async function handler(req, res) {
  if (req.method !== "GET") { res.setHeader("Allow", "GET"); return D.send(res, 405, { error: "method not allowed" }); }
  try {
    D.send(res, 200, await D.loadState());
  } catch (e) {
    D.send(res, 502, { error: D.errMsg(e) });
  }
};
"""

CHECK_JS = r"""// api/check.js -- written by the asset_check_monitor_site component.
// GET ?asset=a/b&name=c -> one check in detail: every evaluation in its history with all recorded metadata.
const D = require("./_dagster.js");

module.exports = async function handler(req, res) {
  if (req.method !== "GET") { res.setHeader("Allow", "GET"); return D.send(res, 405, { error: "method not allowed" }); }
  const q = req.query || {};
  const asset = D.keyStr(D.keyPath(q.asset));
  const name = String(q.name || "");
  if (!asset || !name) return D.send(res, 400, { error: "asset and name are required" });
  try {
    const items = await D.selectedChecks();
    const item = items.find((it) => D.keyStr(it.node.assetKey.path) === asset && it.check.name === name);
    if (!item) return D.send(res, 404, { error: `${asset}:${name} is not one of the monitored checks` });
    const hist = (await D.histories([item], D.CFG.history))[D.checkId(asset, name)] || [];
    const now = Date.now() / 1000;
    D.send(res, 200, {
      generated_at: now, ui_url: D.CFG.ui_url, lookback_days: D.CFG.lookback_days,
      check: D.summarizeCheck(item, hist, now),
      evaluations: hist.map((x) => Object.assign(D.execRow(x), { metadata: (x.evaluation && x.evaluation.metadataEntries) || [] })),
    });
  } catch (e) {
    D.send(res, 502, { error: D.errMsg(e) });
  }
};
"""

RUN_JS = r"""// api/run.js -- written by the asset_check_monitor_site component.
// POST {asset_key, check_name} -> executes that one check (only checks the page monitors), returns {run_id, run_url}.
// GET  ?run_id=...             -> {status} of a run, so the page can follow the run it launched.
const D = require("./_dagster.js");

const LAUNCH = `mutation CheckLaunch($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename
  ... on LaunchRunSuccess { run { runId status } }
  ... on RunConfigValidationInvalid { errors { message } }
  ... on Error { message } } }`;
const STATUS = `query CheckRunStatus($id: ID!) { runOrError(runId: $id) { __typename ... on Run { status startTime endTime } ... on Error { message } } }`;

function selector(node, check) {
  const jobs = check.jobNames || [];
  const job = jobs.find((j) => j.startsWith("__ASSET_JOB")) || jobs[0];
  if (!job) throw new Error(`no job can execute ${check.name}`);
  // A check that can't run on its own (it is computed in the same step as its asset) runs with its asset.
  const alone = check.canExecuteIndividually !== "REQUIRES_MATERIALIZATION";
  return { repositoryLocationName: node.repository.location.name, repositoryName: node.repository.name, jobName: job,
           assetSelection: alone ? [] : [{ path: node.assetKey.path }],
           assetCheckSelection: [{ assetKey: { path: node.assetKey.path }, name: check.name }] };
}

async function launch(body) {
  if (!D.CFG.run_now) return [403, { error: "Run now is turned off for this page." }];
  const asset = D.keyStr(D.keyPath(body.asset_key));
  const name = String(body.check_name || "");
  if (!asset || !name) return [400, { error: "asset_key and check_name are required" }];
  const items = await D.selectedChecks();
  const item = items.find((it) => D.keyStr(it.node.assetKey.path) === asset && it.check.name === name);
  if (!item) return [403, { error: `${asset}:${name} is not one of the monitored checks` }];
  const p = { selector: selector(item.node, item.check), mode: "default",
              executionMetadata: { tags: [{ key: "dagster/from_ui", value: "true" }, { key: "monitor/launched_by", value: "asset_check_monitor_site" }] } };
  const data = await D.gql(LAUNCH, { p });
  const out = data.launchRun || {};
  if (out.__typename !== "LaunchRunSuccess") {
    const msg = out.message || (out.errors || []).map((e) => e.message).join("; ") || out.__typename;
    return [502, { error: `Dagster+ did not launch the run: ${msg}` }];
  }
  return [200, { run_id: out.run.runId, status: out.run.status, run_url: `${D.CFG.ui_url}/runs/${out.run.runId}`,
                 with_asset: p.selector.assetSelection.length > 0 }];
}

async function status(id) {
  if (!/^[0-9a-f-]{8,64}$/i.test(id)) return [400, { error: "run_id is required" }];
  const data = await D.gql(STATUS, { id });
  const r = data.runOrError || {};
  if (r.__typename !== "Run") return [404, { error: r.message || "run not found" }];
  return [200, { status: r.status, start: r.startTime, end: r.endTime, run_url: `${D.CFG.ui_url}/runs/${id}` }];
}

module.exports = async function handler(req, res) {
  try {
    let out;
    if (req.method === "POST") out = D.sameOrigin(req) ? await launch(D.readBody(req)) : [403, { error: "cross-origin request refused" }];
    else if (req.method === "GET") out = await status(String((req.query || {}).run_id || ""));
    else { res.setHeader("Allow", "GET, POST"); out = [405, { error: "method not allowed" }]; }
    D.send(res, out[0], out[1]);
  } catch (e) {
    D.send(res, 502, { error: D.errMsg(e) });
  }
};
module.exports.launch = launch;
module.exports.selector = selector;
"""


# =====================================================================================================================
# The page: one index.html, hash routes, live data from the functions above.
# =====================================================================================================================

PAGE_HTML = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>__TITLE__</title>
<script type="application/json" id="cfg">__PAGECFG__</script>
<style>
:root{--accent:#4f46e5;--bg:#f7f8fa;--card:#fff;--border:#e4e7ec;--text:#101828;--muted:#667085;--soft:#f2f4f7;
--ok:#12b76a;--okbg:#ecfdf3;--bad:#f04438;--badbg:#fef3f2;--warn:#f79009;--warnbg:#fffaeb;--run:#2e90fa;--runbg:#eff8ff;--none:#98a2b3}
html[data-theme=dark]{--bg:#0c111d;--card:#161b26;--border:#2a3242;--text:#f5f5f6;--muted:#94969c;--soft:#1f242f;
--okbg:#053321;--badbg:#55160c;--warnbg:#4e1d09;--runbg:#102a56}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 Inter,-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif}
a{color:var(--accent);text-decoration:none}a:hover{text-decoration:underline}
header{background:var(--card);border-bottom:1px solid var(--border);position:sticky;top:0;z-index:5}
.bar{max-width:1280px;margin:0 auto;padding:0 24px;display:flex;align-items:center;gap:22px;height:58px}
.brand{font-weight:700;font-size:16px;display:flex;align-items:center;gap:10px}.brand i{width:10px;height:10px;border-radius:3px;background:var(--accent);display:inline-block}
.brand small{color:var(--muted);font-weight:500;font-size:13px}
nav{display:flex;gap:4px;height:100%}nav a{display:flex;align-items:center;padding:0 12px;color:var(--muted);font-weight:600;border-bottom:2px solid transparent}
nav a:hover{color:var(--text);text-decoration:none}nav a.on{color:var(--text);border-bottom-color:var(--accent)}
.right{margin-left:auto;display:flex;gap:10px;align-items:center;color:var(--muted);font-size:13px}
main{max-width:1280px;margin:0 auto;padding:24px}
h1{font-size:22px;margin:0 0 4px}h2{font-size:16px;margin:0 0 12px}.sub{color:var(--muted);margin:0 0 20px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin-bottom:18px}
.kpi{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:14px 16px}.kpi .l{color:var(--muted);font-size:12.5px;font-weight:600}
.kpi .v{font-size:26px;font-weight:750;letter-spacing:-.02em;margin-top:2px}.kpi .s{color:var(--muted);font-size:12.5px}
.kpi.bad .v{color:var(--bad)}.kpi.ok .v{color:var(--ok)}
.grid2{display:grid;grid-template-columns:2fr 1fr;gap:14px;margin-bottom:14px}@media(max-width:900px){.grid2{grid-template-columns:1fr!important}}
.card{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:14px;min-width:0}
.grid2>.card{margin-bottom:0}
table{width:100%;border-collapse:collapse}th{text-align:left;color:var(--muted);font-size:12px;font-weight:600;text-transform:uppercase;letter-spacing:.04em;padding:8px 10px;border-bottom:1px solid var(--border);white-space:nowrap}
td{padding:10px;border-bottom:1px solid var(--border);vertical-align:middle}tr:last-child td{border-bottom:0}tr.click{cursor:pointer}tr.click:hover td{background:var(--soft)}
.pill{display:inline-flex;align-items:center;gap:6px;padding:2px 9px;border-radius:999px;font-size:12px;font-weight:650;white-space:nowrap}
.pill::before{content:"";width:7px;height:7px;border-radius:50%;background:currentColor}
.healthy,.SUCCESS,.passing{background:var(--okbg);color:var(--ok)}.failing,.FAILURE,.CANCELED,.error{background:var(--badbg);color:var(--bad)}
.syncing,.running,.STARTED,.STARTING,.QUEUED,.NOT_STARTED,.CANCELING{background:var(--runbg);color:var(--run)}.never{background:var(--soft);color:var(--none)}
.paused,.warning{background:var(--warnbg);color:var(--warn)}
.tag{display:inline-block;font-size:11.5px;padding:1px 7px;border-radius:6px;background:var(--soft);color:var(--muted);margin:1px 3px 1px 0}
.muted{color:var(--muted)}.small{font-size:12.5px}.mono{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12.5px}.nowrap{white-space:nowrap}
.btn{display:inline-flex;align-items:center;gap:6px;border:1px solid var(--border);background:var(--card);color:var(--text);border-radius:8px;padding:6px 12px;font:inherit;font-weight:600;cursor:pointer;white-space:nowrap}
.btn:hover{border-color:var(--accent);text-decoration:none}.btn.primary{background:var(--accent);border-color:var(--accent);color:#fff}.btn:disabled{opacity:.6;cursor:default}
.hist{display:inline-flex;gap:2px;align-items:flex-end;height:22px}.hist i{display:block;width:6px;border-radius:2px;background:var(--none);height:40%}
.hist i.SUCCESS{background:var(--ok);height:100%}.hist i.FAILURE,.hist i.CANCELED{background:var(--bad);height:100%}.hist i.o{background:var(--run);height:70%}
.filters{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:12px}
input[type=search],input[type=text],input[type=number],select,textarea{border:1px solid var(--border);background:var(--card);color:var(--text);border-radius:8px;padding:7px 10px;font:inherit}
input[type=search]{min-width:260px}textarea{width:100%;min-height:70px;font-family:ui-monospace,Menlo,monospace;font-size:12.5px}
.chip{border:1px solid var(--border);background:var(--card);color:var(--muted);border-radius:999px;padding:4px 12px;cursor:pointer;font:inherit;font-size:13px}.chip.on{background:var(--accent);border-color:var(--accent);color:#fff}
.err{background:var(--badbg);color:var(--bad);border-radius:10px;padding:10px 14px;margin:10px 0;white-space:pre-wrap;word-break:break-word}
.note{background:var(--runbg);color:var(--text);border-radius:10px;padding:10px 14px;margin:10px 0;white-space:pre-wrap}
pre.code{background:var(--soft);border-radius:8px;padding:12px;overflow:auto;font-size:12.5px;margin:0;white-space:pre-wrap;word-break:break-word}
.meta{display:grid;grid-template-columns:minmax(140px,220px) 1fr;gap:6px 14px}.meta .k{color:var(--muted)}
.tree div{padding:3px 0}.crumbs{color:var(--muted);margin-bottom:8px}.empty{color:var(--muted);padding:24px 0;text-align:center}
.picker{max-height:520px;overflow:auto;border:1px solid var(--border);border-radius:10px}.picker div{padding:9px 12px;border-bottom:1px solid var(--border);cursor:pointer}
.picker div:hover,.picker div.on{background:var(--soft)}.picker b{display:block}.field{margin-bottom:12px}.field label{display:block;font-weight:600;margin-bottom:3px}
.field .d{color:var(--muted);font-size:12.5px;margin-bottom:4px}.field input[type=text],.field input[type=number],.field select{width:100%}
details summary{cursor:pointer;font-weight:600;margin:8px 0}.req{color:var(--bad)}
.spin{display:inline-block;width:12px;height:12px;border:2px solid currentColor;border-right-color:transparent;border-radius:50%;animation:s 1s linear infinite}@keyframes s{to{transform:rotate(360deg)}}
svg text{fill:var(--muted);font-size:11px}
.sev{font-size:11px;font-weight:700;letter-spacing:.04em;padding:1px 6px;border-radius:5px;border:1px solid var(--border)}.sev.ERROR{color:var(--bad)}.sev.WARN{color:var(--warn)}
.blk{font-size:11px;font-weight:700;padding:1px 6px;border-radius:5px;background:var(--text);color:var(--bg)}
.hist i.passing{background:var(--ok);height:100%}.hist i.failing{background:var(--bad);height:100%}.hist i.warning{background:var(--warn);height:100%}.hist i.errored{background:var(--bad);height:55%}
.errored{background:var(--badbg);color:var(--bad)}.skipped{background:var(--soft);color:var(--none)}
.thr{display:flex;flex-wrap:wrap;gap:6px}.thr span{background:var(--soft);border-radius:6px;padding:2px 8px;font-size:12.5px}.thr b{font-weight:650}
</style></head>
<body>
<header><div class="bar"><div class="brand"><i></i><span id="title"></span><small id="tagline"></small></div>
<nav id="nav"></nav><div class="right"><span id="updated"></span><button class="btn" id="refresh" title="Reload">&#8635;</button><button class="btn" id="theme" title="Theme">&#9680;</button></div></div></header>
<main id="main"><div class="empty"><span class="spin"></span> Loading…</div></main>
<script>
(function () {
  var CFG = JSON.parse(document.getElementById("cfg").textContent);
  var S = { state: null, error: null, loading: false, detail: {}, filter: { q: "", status: "", type: "" }, runs: {} };
  var $ = function (id) { return document.getElementById(id); };
  document.documentElement.style.setProperty("--accent", CFG.accent);
  var theme = localStorage.getItem("monitor-theme") || CFG.theme;
  function applyTheme() {
    var dark = theme === "dark" || (theme === "auto" && window.matchMedia("(prefers-color-scheme: dark)").matches);
    document.documentElement.setAttribute("data-theme", dark ? "dark" : "light");
  }
  applyTheme();
  $("theme").onclick = function () { theme = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark"; localStorage.setItem("monitor-theme", theme); applyTheme(); };
  $("title").textContent = CFG.title; $("tagline").textContent = CFG.tagline || ""; document.title = CFG.title;

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function now() { return Date.now() / 1000; }
  function rel(ts) {
    if (!ts) return "—";
    var d = ts - now(), a = Math.abs(d), u = a < 60 ? [a, "s"] : a < 3600 ? [a / 60, "m"] : a < 86400 ? [a / 3600, "h"] : [a / 86400, "d"];
    var t = Math.round(u[0]) + u[1];
    return d > 0 ? "in " + t : t + " ago";
  }
  function abs(ts) { return ts ? new Date(ts * 1000).toLocaleString() : ""; }
  function num(n) {
    if (n == null || n === "") return "—";
    if (typeof n !== "number") return esc(typeof n === "object" ? JSON.stringify(n) : n);
    if (!isFinite(n)) return String(n);
    if (Math.abs(n) >= 1e4) return n >= 1e9 ? (n / 1e9).toFixed(1) + "B" : n >= 1e6 ? (n / 1e6).toFixed(1) + "M" : (n / 1e3).toFixed(1) + "K";
    return Number.isInteger(n) ? n.toLocaleString() : (Math.round(n * 1000) / 1000).toString();
  }
  function pct(x) { return x == null ? "—" : Math.round(x * 1000) / 10 + "%"; }
  var LABEL = { passing: "Passing", failing: "Failing", warning: "Warning", errored: "Errored", running: "Running", skipped: "Skipped", never: "Never run" };
  function pill(status, label) { return '<span class="pill ' + esc(status) + '">' + esc(label || LABEL[status] || String(status).replace(/_/g, " ").toLowerCase()) + "</span>"; }
  function checkHref(c) { return "#/check/" + encodeURIComponent(c.asset) + "::" + encodeURIComponent(c.name); }
  function go(c) { return " onclick=\"location.hash='" + esc(checkHref(c)) + "'\""; }
  function uiAsset(key) { return S.state ? S.state.ui_url + "/assets/" + key : "#"; }
  function uiChecks(key) { return S.state ? S.state.ui_url + "/assets/" + key + "?view=checks" : "#"; }
  function uiRun(id) { return S.state ? S.state.ui_url + "/runs/" + id : "#"; }
  function flags(c) { return (c.blocking ? '<span class="blk" title="A failure stops downstream assets in the same run">BLOCKING</span> ' : "") + (c.severity ? '<span class="sev ' + esc(c.severity) + '">' + esc(c.severity) + "</span>" : ""); }
  function hist(h) {
    var items = (h || []).slice(0, 20).reverse();
    if (!items.length) return '<span class="muted small">no evaluations</span>';
    return '<span class="hist" title="Last ' + items.length + ' evaluations, oldest first">' + items.map(function (r) {
      return '<i class="' + esc(r.outcome) + '" title="' + esc(r.outcome + " · " + abs(r.timestamp) + (r.value != null ? " · " + r.value : "")) + '"></i>';
    }).join("") + "</span>";
  }
  function thr(t) {
    var ks = Object.keys(t || {});
    return ks.length ? '<span class="thr">' + ks.map(function (k) { return "<span>" + esc(k.replace(/_/g, " ")) + " <b>" + num(t[k]) + "</b></span>"; }).join("") + "</span>" : '<span class="muted">—</span>';
  }

  // ---- data ------------------------------------------------------------------------------------------------------
  function api(path, opts) {
    return fetch(path, opts).then(function (r) {
      return r.json().catch(function () { return { error: "HTTP " + r.status }; }).then(function (b) {
        if (!r.ok) throw new Error(b.error || "HTTP " + r.status);
        return b;
      });
    });
  }
  function post(path, body) { return api(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }); }
  function load(quiet) {
    if (S.loading) return;
    S.loading = true; if (!quiet) $("updated").innerHTML = '<span class="spin"></span>';
    api("api/state").then(function (st) { S.state = st; S.error = null; S.detail = {}; })
      .catch(function (e) { S.error = e.message; })
      .then(function () { S.loading = false; $("updated").textContent = S.state ? "Updated " + new Date(S.state.generated_at * 1000).toLocaleTimeString() : ""; render(); });
  }
  $("refresh").onclick = function () { load(); };
  if (CFG.refresh_seconds > 0) setInterval(function () { if (!document.hidden) load(true); }, CFG.refresh_seconds * 1000);

  // ---- run now ---------------------------------------------------------------------------------------------------
  var TERMINAL = ["SUCCESS", "FAILURE", "CANCELED"];
  function runNow(id, btn) {
    var c = S.state.checks.filter(function (x) { return x.id === id; })[0]; if (!c) return;
    if (btn) { btn.disabled = true; btn.innerHTML = '<span class="spin"></span> Launching'; }
    post("api/run", { asset_key: c.asset, check_name: c.name }).then(function (r) {
      S.runs[id] = { id: r.run_id, status: r.status, url: r.run_url, with_asset: r.with_asset };
      render(); follow(id);
    }).catch(function (e) { S.runs[id] = { error: e.message }; render(); });
  }
  function follow(id) {
    var r = S.runs[id]; if (!r || !r.id) return;
    setTimeout(function () {
      api("api/run?run_id=" + encodeURIComponent(r.id)).then(function (s) {
        r.status = s.status; render();
        if (TERMINAL.indexOf(s.status) < 0) follow(id); else load(true);
      }).catch(function () { follow(id); });
    }, 4000);
  }
  function runBtn(c, big) {
    if (!CFG.run_now || !c.can_run) return "";
    var r = S.runs[c.id], cell = "";
    if (r && r.error) cell = '<div class="small" style="color:var(--bad);max-width:260px;white-space:normal">' + esc(r.error) + "</div>";
    if (r && r.id) {
      var done = TERMINAL.indexOf(r.status) >= 0;
      cell = '<div class="small"><a href="' + esc(r.url) + '" target="_blank" onclick="event.stopPropagation()">' + (done ? "" : '<span class="spin"></span> ') + "run " + esc(String(r.status).toLowerCase()) + "</a>" + (r.with_asset ? " (with its asset)" : "") + "</div>";
      if (!done) return cell;
    }
    return '<button class="btn' + (big ? " primary" : "") + '" data-run="' + esc(c.id) + '" title="' + (c.individually ? "Run just this check" : "This check runs with its asset") + '">&#9654; Run now</button>' + cell;
  }
  document.addEventListener("click", function (ev) {
    var b = ev.target.closest && ev.target.closest("button[data-run]");
    if (!b) return;
    ev.stopPropagation(); ev.preventDefault();
    runNow(b.getAttribute("data-run"), b);
  }, true);

  // ---- routes ----------------------------------------------------------------------------------------------------
  function route() {
    var h = location.hash.replace(/^#\/?/, "");
    if (h.indexOf("check/") === 0) { var p = h.slice(6).split("::"); return { view: "check", asset: decodeURIComponent(p[0] || ""), name: decodeURIComponent(p[1] || "") }; }
    if (h === "checks") return { view: "checks" };
    return { view: "overview" };
  }
  window.addEventListener("hashchange", function () { render(); window.scrollTo(0, 0); });
  function nav(view) {
    var tabs = [["overview", "#/", "Overview"], ["checks", "#/checks", "Checks"]];
    $("nav").innerHTML = tabs.map(function (t) { return '<a href="' + t[1] + '" class="' + (view === t[0] || (view === "check" && t[0] === "checks") ? "on" : "") + '">' + t[2] + "</a>"; }).join("") +
      (CFG.links || []).map(function (l) { return '<a href="' + esc(l.href) + '">' + esc(l.label) + " &#8599;</a>"; }).join("");
  }
  function render() {
    var r = route(); nav(r.view);
    if (S.error && !S.state) { $("main").innerHTML = '<div class="err">Could not load Dagster+ data: ' + esc(S.error) + "</div>"; return; }
    if (!S.state) return;
    if (r.view === "checks") return checks();
    if (r.view === "check") return check(r.asset, r.name);
    overview();
  }

  // ---- overview --------------------------------------------------------------------------------------------------
  function bars(days) {
    var w = 640, h = 170, pad = 24, n = days.length, bw = Math.max(4, (w - pad * 2) / n - 6);
    var max = Math.max(1, Math.max.apply(null, days.map(function (d) { return d.passing + d.failing + d.warning; })));
    var out = '<svg viewBox="0 0 ' + w + " " + h + '" width="100%" role="img" aria-label="Evaluations per day">';
    days.forEach(function (d, i) {
      var x = pad + i * ((w - pad * 2) / n), y = h - 22;
      [["passing", "var(--ok)"], ["warning", "var(--warn)"], ["failing", "var(--bad)"]].forEach(function (p) {
        var v = d[p[0]]; if (!v) return;
        var bh = (v / max) * (h - 44); y -= bh;
        out += '<rect x="' + x + '" y="' + y + '" width="' + bw + '" height="' + bh + '" rx="2" fill="' + p[1] + '"><title>' + d.day + ": " + v + " " + p[0] + "</title></rect>";
      });
      if (n <= 14 || i % Math.ceil(n / 10) === 0) out += '<text x="' + (x + bw / 2) + '" y="' + (h - 6) + '" text-anchor="middle">' + d.day.slice(5) + "</text>";
    });
    return out + "</svg>";
  }
  function kpi(label, value, sub, tone) { return '<div class="kpi ' + (tone || "") + '"><div class="l">' + label + '</div><div class="v">' + value + '</div><div class="s">' + (sub || "&nbsp;") + "</div></div>"; }
  function overview() {
    var st = S.state, s = st.summary, C = st.checks;
    var bad = C.filter(function (c) { return ["failing", "warning", "errored"].indexOf(c.status) >= 0; })
      .sort(function (a, b) { return (b.blocking - a.blocking) || (["failing", "errored", "warning"].indexOf(a.status) - ["failing", "errored", "warning"].indexOf(b.status)); });
    var h = "<h1>Data quality overview</h1><p class='sub'>Every asset check in this Dagster+ deployment, live. Pass rate and the chart cover the last " + st.lookback_days + " days.</p>";
    h += '<div class="kpis">' + kpi("Checks", s.checks, "on " + s.assets + " assets · " + s.blocking + " blocking") +
      kpi("Passing", s.passing, s.checks ? pct(s.passing / s.checks) + " of checks" : "", "ok") +
      kpi("Failing", s.failing, s.blocking_failures + " blocking", s.failing ? "bad" : "") +
      kpi("Warnings", s.warning, "severity WARN: reported, not blocking") +
      kpi("Errored", s.errored, "the check itself crashed", s.errored ? "bad" : "") +
      kpi("Pass rate", pct(s.pass_rate), s.evaluations + " evaluations", s.pass_rate != null && s.pass_rate < 0.9 ? "bad" : "") +
      kpi("Last evaluation", rel(s.last_evaluation), abs(s.last_evaluation) || (s.never + " never run")) + "</div>";
    h += '<div class="grid2"><div class="card"><h2>Evaluations per day</h2>' + bars(st.per_day) +
      '<div class="small muted"><span class="pill passing">passed</span> <span class="pill warning">warning</span> <span class="pill failing">failed</span></div></div>';
    h += '<div class="card"><h2>Needs attention</h2>' + (bad.length ? "<table>" + bad.slice(0, 10).map(function (c) {
      return '<tr class="click"' + go(c) + "><td>" + pill(c.status) + "</td><td><b>" + esc(c.name) + '</b><div class="small muted">' + esc(c.asset) + " · " + rel(c.last && c.last.timestamp) + "</div></td><td>" + flags(c) + "</td></tr>";
    }).join("") + "</table>" : '<div class="empty">Every check passes.</div>') + "</div></div>";
    h += '<div class="grid2" style="grid-template-columns:1fr 1fr"><div class="card"><h2>By check type</h2><table><tr><th>Type</th><th>Checks</th><th>Passing</th><th>Warning</th><th>Failing</th></tr>' + st.by_type.map(function (t) {
      return "<tr><td>" + esc(t.type.replace(/_/g, " ")) + "</td><td>" + t.checks + "</td><td>" + t.passing + "</td><td>" + t.warning + "</td><td>" + t.failing + "</td></tr>";
    }).join("") + "</table></div>";
    h += '<div class="card"><h2>Recent failures &amp; warnings</h2>' + (st.recent_failures.length ? "<table>" + st.recent_failures.slice(0, 10).map(function (f) {
      var c = { asset: f.asset, name: f.name };
      return '<tr class="click"' + go(c) + "><td>" + pill(f.outcome) + "</td><td>" + esc(f.name) + '<div class="small muted">' + esc(f.asset) + (f.value != null ? " · value " + num(f.value) : "") + '</div></td><td class="nowrap">' + rel(f.timestamp) + "</td></tr>";
    }).join("") + "</table>" : '<div class="empty">None in the window.</div>') + "</div></div>";
    $("main").innerHTML = h;
  }

  // ---- check list ------------------------------------------------------------------------------------------------
  function checks() {
    var C = S.state.checks, f = S.filter;
    var shown = C.filter(function (c) {
      return (!f.status || c.status === f.status || (f.status === "blocking" && c.blocking)) && (!f.type || c.type === f.type) &&
        (!f.q || (c.name + " " + c.asset + " " + c.type + " " + (c.description || "")).toLowerCase().indexOf(f.q.toLowerCase()) >= 0);
    });
    var counts = {}; C.forEach(function (c) { counts[c.status] = (counts[c.status] || 0) + 1; });
    var types = S.state.by_type.map(function (t) { return t.type; });
    var h = "<h1>Checks</h1><p class='sub'>" + C.length + " checks. Click one for its thresholds, history and recorded metadata.</p>";
    h += '<div class="filters"><input type="search" id="q" placeholder="Filter by check, asset or type" value="' + esc(f.q) + '">' +
      [["", "All", C.length], ["failing", "Failing"], ["warning", "Warning"], ["errored", "Errored"], ["passing", "Passing"], ["never", "Never run"], ["blocking", "Blocking", C.filter(function (c) { return c.blocking; }).length]].map(function (c) {
        return '<button class="chip' + (f.status === c[0] ? " on" : "") + '" data-s="' + c[0] + '">' + c[1] + " " + (c[2] != null ? c[2] : counts[c[0]] || 0) + "</button>";
      }).join("") + '<select id="type"><option value="">All types</option>' + types.map(function (t) { return "<option" + (f.type === t ? " selected" : "") + ">" + esc(t) + "</option>"; }).join("") + "</select></div>";
    h += '<div class="card" style="padding:4px 6px;overflow:auto"><table><tr><th>Status</th><th>Check</th><th>Asset</th><th>Type</th><th>Severity</th><th>Observed</th><th>Thresholds</th><th>History</th><th>Pass rate</th><th>Last run</th><th></th></tr>' +
      (shown.length ? shown.map(function (c) {
        return '<tr class="click"' + go(c) + "><td>" + pill(c.status) + "</td><td><b>" + esc(c.name) + '</b><div class="small muted">' + esc(String(c.description || "").slice(0, 90)) + "</div></td><td>" + esc(c.asset) + "</td><td><span class='tag'>" + esc(c.type.replace(/_/g, " ")) + "</span></td><td class='nowrap'>" + flags(c) +
          "</td><td>" + (c.value != null ? num(c.value) + '<div class="small muted">' + esc(c.value_key) + "</div>" : '<span class="muted">—</span>') + "</td><td>" + thr(c.thresholds) + "</td><td>" + hist(c.history) + "</td><td>" + pct(c.pass_rate) +
          "</td><td class='nowrap' title='" + esc(abs(c.last && c.last.timestamp)) + "'>" + rel(c.last && c.last.timestamp) + "</td><td>" + runBtn(c) + "</td></tr>";
      }).join("") : '<tr><td colspan="11" class="empty">No checks match.</td></tr>') + "</table></div>";
    $("main").innerHTML = h;
    var q = $("q"); q.oninput = function () { f.q = q.value; var pos = q.selectionStart; checks(); var n = $("q"); n.focus(); n.setSelectionRange(pos, pos); };
    $("type").onchange = function () { f.type = $("type").value; checks(); };
    Array.prototype.forEach.call(document.querySelectorAll(".chip"), function (b) { b.onclick = function () { f.status = b.getAttribute("data-s"); checks(); }; });
  }

  // ---- check detail ----------------------------------------------------------------------------------------------
  function metaValue(e) {
    switch (e.__typename) {
      case "TextMetadataEntry": return esc(e.text);
      case "IntMetadataEntry": return num(e.intValue != null ? Number(e.intValue) : Number(e.intRepr));
      case "FloatMetadataEntry": return num(e.floatValue);
      case "BoolMetadataEntry": return esc(e.boolValue);
      case "UrlMetadataEntry": return '<a target="_blank" href="' + esc(e.url) + '">' + esc(e.url) + "</a>";
      case "PathMetadataEntry": return '<span class="mono">' + esc(e.path) + "</span>";
      case "TimestampMetadataEntry": return esc(abs(e.timestamp));
      case "MarkdownMetadataEntry": return '<pre class="code">' + esc(e.mdStr) + "</pre>";
      case "JsonMetadataEntry": try { return '<pre class="code">' + esc(JSON.stringify(JSON.parse(e.jsonString), null, 2)) + "</pre>"; } catch (x) { return esc(e.jsonString); }
      default: return '<span class="muted">' + esc(String(e.__typename).replace("MetadataEntry", "")) + "</span>";
    }
  }
  // The observed value over time, with the thresholds it is compared with as dashed lines.
  function trend(evals) {
    var pts = evals.filter(function (e) { return typeof e.value === "number" && e.timestamp; }).slice().reverse();
    if (pts.length < 2) return "";
    var t = evals[0].thresholds || {}, lines = [];
    ["threshold", "expected_min", "expected_max", "min_value", "max_value", "min_rows", "max_rows", "lower_bound", "upper_bound"].forEach(function (k) { if (typeof t[k] !== "number") return; var same = lines.filter(function (l) { return l[1] === t[k]; })[0]; if (same) same[0] += " / " + k; else lines.push([k, t[k]]); });
    var vals = pts.map(function (p) { return p.value; }).concat(lines.map(function (l) { return l[1]; }));
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals); if (hi === lo) { hi += 1; lo -= 1; }
    var w = 640, h = 200, L = 50, R = 12, T = 12, B = 24;
    var X = function (i) { return L + (i / (pts.length - 1)) * (w - L - R); }, Y = function (v) { return T + (1 - (v - lo) / (hi - lo)) * (h - T - B); };
    var out = '<svg viewBox="0 0 ' + w + " " + h + '" width="100%" role="img" aria-label="Observed value over time">';
    [lo, (lo + hi) / 2, hi].forEach(function (v) { out += '<text x="' + (L - 6) + '" y="' + (Y(v) + 4) + '" text-anchor="end">' + num(v) + "</text>"; });
    lines.forEach(function (l) { out += '<line x1="' + L + '" x2="' + (w - R) + '" y1="' + Y(l[1]) + '" y2="' + Y(l[1]) + '" stroke="var(--warn)" stroke-dasharray="5 4"/><text x="' + (w - R) + '" y="' + (Y(l[1]) - 4) + '" text-anchor="end">' + esc(l[0].replace(/_/g, " ")) + " " + num(l[1]) + "</text>"; });
    out += '<polyline fill="none" stroke="var(--accent)" stroke-width="2" points="' + pts.map(function (p, i) { return X(i) + "," + Y(p.value); }).join(" ") + '"/>';
    pts.forEach(function (p, i) {
      var col = p.outcome === "passing" ? "var(--ok)" : p.outcome === "warning" ? "var(--warn)" : "var(--bad)";
      out += '<circle cx="' + X(i) + '" cy="' + Y(p.value) + '" r="4" fill="' + col + '"><title>' + esc(abs(p.timestamp) + ": " + p.value + " (" + p.outcome + ")") + "</title></circle>";
    });
    return out + '</svg><div class="small muted">' + esc(pts[0].value_key || "value") + " per evaluation; dots colored by outcome; dashed lines are the thresholds of the latest evaluation.</div>";
  }
  function check(asset, name) {
    var id = asset + ":" + name, d = S.detail[id];
    var crumbs = '<div class="crumbs"><a href="#/checks">Checks</a> / ' + esc(asset) + " / " + esc(name) + "</div>";
    if (!d) {
      $("main").innerHTML = crumbs + '<div class="empty"><span class="spin"></span> Loading ' + esc(name) + "…</div>";
      S.detail[id] = { loading: true };
      api("api/check?asset=" + encodeURIComponent(asset) + "&name=" + encodeURIComponent(name)).then(function (x) { S.detail[id] = x; })
        .catch(function (e) { S.detail[id] = { error: e.message }; }).then(function () { var r = route(); if (r.asset === asset && r.name === name) render(); });
      return;
    }
    if (d.loading) return;
    if (d.error) { $("main").innerHTML = crumbs + '<div class="err">' + esc(d.error) + "</div>"; return; }
    var c = S.state.checks.filter(function (x) { return x.id === id; })[0] || d.check, E = d.evaluations, last = E[0];
    var h = crumbs + '<div style="display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin-bottom:6px"><h1 style="margin:0">' + esc(name) + "</h1>" + pill(c.status) + " " + flags(c) +
      '<span style="margin-left:auto;display:flex;gap:8px;align-items:center">' + runBtn(c, true) + '<a class="btn" target="_blank" href="' + esc(uiChecks(asset)) + '">Open in Dagster+ &#8599;</a></span></div>';
    h += '<p class="sub">' + esc(c.description || "") + ' <span class="tag">' + esc(c.type.replace(/_/g, " ")) + '</span> on <a target="_blank" href="' + esc(uiAsset(asset)) + '">' + esc(asset) + "</a>" +
      (c.blocking ? " · <b>blocking</b>: when it fails with severity ERROR, assets downstream of " + esc(asset) + " in the same run don't materialize" : " · non-blocking: a failure is reported, the run continues") + "</p>";
    h += '<div class="kpis">' + kpi("Observed", c.value != null ? num(c.value) : "—", c.value_key || "", c.status === "failing" ? "bad" : c.status === "passing" ? "ok" : "") +
      kpi("Pass rate", pct(c.pass_rate), c.evaluations + " evaluations read") + kpi("Last evaluation", rel(last && last.timestamp), abs(last && last.timestamp)) +
      kpi("Severity", (last && last.severity) || "—", c.blocking ? "blocking" : "warning only") + (c.failed_groups != null ? kpi("Failed groups", c.failed_groups) : "") + "</div>";
    h += '<div class="card"><h2>Thresholds</h2>' + thr(c.thresholds) + (last && last.description ? '<div class="small muted" style="margin-top:8px">' + esc(last.description) + "</div>" : "") + "</div>";
    var tr = trend(E);
    if (tr) h += '<div class="card"><h2>Observed value vs thresholds</h2>' + tr + "</div>";
    h += '<div class="card"><h2>History</h2>' + (E.length ? '<div style="margin-bottom:10px">' + hist(c.history) + "</div><table><tr><th>When</th><th>Outcome</th><th>Severity</th><th>Observed</th><th>Thresholds</th><th>Run</th></tr>" + E.map(function (e) {
      return "<tr><td class='nowrap' title='" + esc(abs(e.timestamp)) + "'>" + rel(e.timestamp) + "</td><td>" + pill(e.outcome) + "</td><td>" + (e.severity ? '<span class="sev ' + esc(e.severity) + '">' + esc(e.severity) + "</span>" : "") +
        "</td><td>" + num(e.value) + "</td><td>" + thr(e.thresholds) + "</td><td><a class='mono' target='_blank' href='" + esc(uiRun(e.run_id)) + "'>" + esc(String(e.run_id).slice(0, 8)) + "</a></td></tr>";
    }).join("") + "</table>" : '<div class="empty">This check has never run.</div>') + "</div>";
    h += '<div class="card"><h2>Recorded metadata (latest evaluation)</h2>' + (last && last.metadata.length ? '<div class="meta">' + last.metadata.map(function (e) {
      return '<div class="k">' + esc(e.label) + "</div><div>" + metaValue(e) + "</div>";
    }).join("") + "</div>" : '<div class="empty">No metadata recorded.</div>') + "</div>";
    $("main").innerHTML = h;
  }

  render(); load();
})();
</script>
</body></html>
"""
