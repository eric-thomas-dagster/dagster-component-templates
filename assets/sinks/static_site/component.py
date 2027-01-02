"""StaticSiteComponent -- build a small, good-looking static website from data, with the SAME design every run.

One component, five page types (`site_type`):

- `blog`      -- a blog / newsletter / research archive: index of posts + one page per post + RSS feed.
- `directory` -- a searchable, filterable card grid (vendors, listings, camps, restaurants, rankings), optional
                 detail page per item.
- `landing`   -- a landing page: hero, stats, features, sections, testimonials, FAQ, call to action and an optional
                 sign-up / registration form that posts to a form endpoint you own (Formspree, Tally, a webhook ...).
- `changelog` -- releases with typed changes (added / fixed / changed / removed / security) + RSS feed.
- `map`       -- points on an interactive Leaflet map with a side list (incidents, listings, sites, wrecks).
- `hitl`      -- a review queue for human-in-the-loop requests filed by hitl_site_gate (approve, reject, answer, edit,
                 with an audit trail); Vercel functions over Postgres.

Content comes from an upstream DataFrame (one row per post / item / change / point; map columns with `columns`)
and/or a document asset (dict or JSON, e.g. an agentic_pipeline `op: extract` step) -- the LLM writes words,
never HTML. The template is fixed (published next to this file as template.html.j2, in syntax both Jinja2 and
Nunjucks render, so the DCC agent can preview it), styled with theme / accent / colors / font_family / custom_css,
or replaced by your own copy via template_url. Writes index.html (+ pages), feed.xml, sitemap.xml and data.json
into output_dir and returns {output_dir, index_path, files, pages} -- wire it to static_site_publish to host it.
"""
import datetime as _dt
import html as _html
import json
import os
from pathlib import Path
import re
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field, model_validator

COLOR_KEYS = ("accent", "bg", "surface", "card", "border", "text", "muted")
DEFAULT_COLUMNS = {
    "title": "title", "subtitle": "subtitle", "summary": "summary", "body": "body", "image": "image", "url": "url",
    "date": "date", "author": "author", "tags": "tags", "badge": "badge", "score": "score", "slug": "slug",
    "lat": "lat", "lon": "lon", "color": "color", "version": "version", "type": "type", "text": "text",
}



def _one_sort_column(v: Any) -> Any:
    """sort_by on a tile / workbook / workbook view is one column. A one-item list (sort_by: [started_at]), the shape the
    component-level sort_by list suggests, means that column; a longer list is an error, since only one sort column is used."""
    if isinstance(v, (list, tuple)):
        if len(v) > 1:
            raise ValueError(f"sort_by takes one column, got {list(v)!r} (use sort: asc|desc for the direction)")
        return v[0] if v else None
    return v


def _where_mask(df: Any, where: Optional[Dict[str, Any]], time_columns: Tuple[str, ...] = ()) -> Any:
    """Rows a where keeps (the page's whereFilter, for summaries and build-time checks): equal to a value or one of a list,
    or {op: value} comparisons. On a date column an ISO string matches that instant and a date alone (2026-12-01) that day."""
    import pandas as pd
    mask = pd.Series(True, index=df.index)
    day = pd.Timedelta(days=1)

    def utc(x):
        t = pd.Timestamp(x)
        return t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")

    def date_only(x):
        return isinstance(x, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", x) is not None

    for c, v in (where or {}).items():
        if c not in df.columns:
            continue
        sr = df[c]
        is_time = pd.api.types.is_datetime64_any_dtype(sr) or c in time_columns
        ts = pd.to_datetime(sr, errors="coerce", utc=True) if is_time else None

        def equal(vals):
            vals = vals if isinstance(vals, list) else [vals]
            m = sr.isin(vals) | sr.astype(str).isin([str(x).lower() if isinstance(x, bool) else str(x) for x in vals])
            if is_time:
                for x in vals:
                    try:
                        t = utc(x)
                    except (ValueError, TypeError):
                        continue
                    m |= ((ts >= t) & (ts < t + (day if date_only(x) else pd.Timedelta(microseconds=1)))).fillna(False)
            return m.fillna(False).astype(bool)

        if not isinstance(v, dict):
            mask &= equal(v)
            continue
        for op, x in v.items():  # a comparison: {">=": 60}; != takes a value or a list
            if op == "!=":
                mask &= ~equal(x)
                continue
            if is_time:
                col, ref = ts, utc(x)
                if date_only(x) and op in ("<=", ">"):  # a date alone is its whole day
                    ref, op = ref + day, ("<" if op == "<=" else ">=")
            else:
                col, ref = pd.to_numeric(sr, errors="coerce"), float(x)
            mask &= {">": col > ref, ">=": col >= ref, "<": col < ref, "<=": col <= ref}[op].fillna(False).astype(bool)
    return mask


def _goal_number(data: Any) -> Any:
    """bullet: goal_value names a column; a number there (goal_value: 200) means a fixed goal, so it moves to goal."""
    if isinstance(data, dict) and isinstance(data.get("goal_value"), (int, float)) and not isinstance(data.get("goal_value"), bool):
        if data.get("goal") is not None:
            raise ValueError(f"dashboard tile {data.get('title')!r}: goal_value {data['goal_value']!r} is a number; a fixed goal goes in "
                             "goal (goal_value names a column whose aggregate is each bar's goal). Set one of them.")
        data = {**data, "goal": data["goal_value"]}
        data.pop("goal_value")
    return data


def _unwrap_sort_by(data: Any) -> Any:
    if isinstance(data, dict) and isinstance(data.get("sort_by"), (list, tuple)):
        data = {**data, "sort_by": _one_sort_column(data["sort_by"])}
    return data


# One column. The list half only lets `dg check defs`' JSON-schema pass accept a one-item list; each model's
# _one_sort_by validator unwraps it, so sort_by is always a str (or None) after load.
SortColumn = Union[str, List[str]]


# How a dashboard tile or summary metric aggregates value. median and pNN (the NNth percentile) interpolate linearly
# between the two nearest values, like pandas' quantile and numpy's percentile.
Agg = Literal["count", "count_distinct", "sum", "avg", "min", "max", "median", "p5", "p10", "p25", "p75", "p90", "p95", "p99"]
_AGG_HELP = "count, count_distinct, sum, avg, min, max, median, or a percentile p5 / p10 / p25 / p75 / p90 / p95 / p99"


def _quantile_of(how: str) -> Optional[float]:
    """median -> 0.5, p90 -> 0.9; None for the other aggregates."""
    if how == "median":
        return 0.5
    m = re.fullmatch(r"p(\d{1,2})", how or "")
    return int(m.group(1)) / 100 if m else None


# A tile / summary where: {column: value}, {column: [values]} (IN), or {column: {op: value, ...}} with op one of
# > >= < <= (numbers or dates) and != (a value or a list: NOT IN).
_WHERE_OPS = (">", ">=", "<", "<=", "!=")


def _check_where(where: Optional[Dict[str, Any]], what: str) -> None:
    for c, v in (where or {}).items():
        if isinstance(v, dict):
            bad = [k for k in v if k not in _WHERE_OPS]
            if bad or not v:
                raise ValueError(f"{what}: where.{c} {v!r}: a comparison is {{op: value}} with op one of {', '.join(_WHERE_OPS)} "
                                 "(a plain value or a list matches equal values)")
            for k, x in v.items():
                if k != "!=" and (isinstance(x, (list, dict, bool)) or x is None):
                    raise ValueError(f"{what}: where.{c} {k} needs one number or date, got {x!r}")


SNAPSHOT_MAX_BYTES = 25_000_000


def folder_snapshot(folder: str) -> Optional[Dict[str, str]]:
    """Every file under folder as {relative path: base64}, so the asset value carries the site itself. On Dagster+
    Serverless each run starts in a fresh container, so a later run's static_site_publish can't rely on this folder
    still existing. None when the folder is larger than SNAPSHOT_MAX_BYTES (publish then needs the same run)."""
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

# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization


class DirectReceiptsConfig(dg.Model):
    """backend direct: where each answer's retrieval receipt and its thumbs-up/down go (the receipt tables a
    knowledge_search_server / context_receipt_store with backend: sql use, so context_engineering_pipeline's receipts: learns from them)."""
    schema_name: str = Field(default="public", alias="schema", description="Postgres schema holding the receipt tables.")
    table_prefix: str = Field(default="", description="Prefix of the receipt tables (knowledge_search_server's receipts_sql_table_prefix).")
    context_name: str = Field(description="Knowledge base name the receipts belong to: the context_engineering_pipeline asset_name, "
                                          "e.g. docs_kb (knowledge_search_server's knowledge_base).")
    log_answers: bool = Field(default=False, description="Keep every answer: one row per question in <schema>.<table_prefix>answer_log "
                              "(created if missing) with who asked (the vercel_signin email, else a hash of their IP address), "
                              "the question, the answer as streamed, its receipt ids, model, latency and any error. slack_reply "
                              "writes the same table (log_answers), so one nightly grader reads every channel. Rows are kept "
                              "until you delete them; say so in your site's privacy notice.")


class DirectKnowledgeBase(dg.Model):
    """backend direct: one more pgvector knowledge base the agent can search (embedded with the same provider/model as `table`)."""
    name: str = Field(description="Short name; the tool is search_<name>, e.g. github -> search_github.")
    table: str = Field(description="pgvector table (schema.table) its context_engineering_pipeline writes. Several tables, "
                                   "comma-separated (one per source, same embedding model), are searched as one.")
    description: str = Field(description="What it holds and when to search it (shown to Claude in the tool description).")
    context_name: Optional[str] = Field(default=None, description="receipts: its context_engineering_pipeline asset_name, e.g. github_kb. "
                                                                   "Unset: searches of it record no receipt.")


class DirectDagsterPlus(dg.Model):
    """backend direct: live questions about a Dagster+ organization through its hosted MCP server, read-only."""
    organization: str = Field(description="Dagster+ organization (the Dagster-Cloud-Organization header).")
    url: str = Field(default="https://mcp.agent.dagster.cloud/mcp", description="Dagster+ MCP server URL: "
                     "https://mcp.agent.dagster.cloud/mcp (US) or https://mcp.agent.eu.dagster.cloud/mcp (EU).")
    token_env_var: str = Field(default="DAGSTER_API_TOKEN", description="Env var on the host holding a Dagster+ user token "
                               "(sent as Authorization: Bearer). A read-only service user's token is best: anyone who can open "
                               "the page can ask about this organization.", json_schema_extra={"ui:widget": "env_var"})
    deployment: Optional[str] = Field(default=None, description="Deployment the agent should look at by default, e.g. prod or serverless.")
    allow: Optional[List[str]] = Field(default=None, description="Extra tool-name patterns (fnmatch) to expose. By default only tools the "
                                                                 "server marks readOnlyHint or whose names start with list/get/search/describe/"
                                                                 "find/query/count are exposed, and anything that launches, cancels, edits or "
                                                                 "deletes is never exposed.")


class DirectMcpServer(dg.Model):
    """backend direct: any remote MCP server (streamable HTTP) whose tools Claude may call, e.g. GitHub's
    https://api.githubcopilot.com/mcp/x/pull_requests/readonly. Same shape as the agent components' http mcp_servers."""
    name: str = Field(description="Short name: tools are exposed as <name>__<tool>. Lowercase letters, digits, underscore.")
    url: str = Field(description="https:// URL of the MCP server (streamable HTTP).")
    headers: Optional[Dict[str, str]] = Field(default=None, description="HTTP headers sent to the server. Put secrets in env vars: "
                                              "${ENV_VAR} is replaced on the host at request time, e.g. "
                                              "Authorization: \"Bearer ${GITHUB_TOKEN}\". Set the env var on the host "
                                              "(static_site_publish vercel_env).")
    instructions: Optional[str] = Field(default=None, description="When Claude should use these tools (goes in the system prompt).")
    read_only: bool = Field(default=True, description="Expose only read tools: ones the server marks readOnlyHint or whose "
                                                      "names start with list/get/search/describe/find/query/count/fetch/show/"
                                                      "read; anything that launches, cancels, edits or deletes is never exposed. "
                                                      "Anyone who can open the page can use these tools: keep this on for "
                                                      "public pages and give the server a read-only token.")
    allow: Optional[List[str]] = Field(default=None, description="Extra tool-name patterns (fnmatch) to expose when read_only.")
    label: Optional[str] = Field(default=None, description="Shown on the page while a tool runs (\"Checking <label>…\"). "
                                                           "Default: the name.")


class DirectChatConfig(dg.Model):
    """backend direct: the page's function answers by itself, in seconds: embed the question (OpenAI), search the pgvector
    table context_engineering_pipeline writes (skipping feedback_quarantined chunks), and stream Claude's cited answer."""
    table: str = Field(description="pgvector table written by context_engineering_pipeline's write_vector_store "
                                   "(its collection_name), e.g. public.askdagster_docs_kb.")
    db_url_env_var: str = Field(default="KB_DATABASE_URL", description="Env var on the host holding the Postgres URL "
                                                                       "(set it with static_site_publish vercel_env).",
                                json_schema_extra={"ui:widget": "env_var"})
    embed_provider: Literal["openai", "voyage"] = Field(default="openai", description="Who embeds the question; must match the "
                                                        "build's embed step (provider openai or voyage).")
    embed_model: Optional[str] = Field(default=None, description="Embedding model; must match the build's embed step. "
                                                                  "Default text-embedding-3-small (openai) or voyage-4 (voyage).")
    output_dimension: Optional[int] = Field(default=None, description="voyage only: the build's output_dimension, if it set one.")
    openai_api_key_env_var: str = Field(default="OPENAI_API_KEY", description="Env var on the host holding the OpenAI key "
                                        "(embed_provider openai).", json_schema_extra={"ui:widget": "env_var"})
    voyage_api_key_env_var: str = Field(default="VOYAGE_API_KEY", description="Env var on the host holding the Voyage key "
                                        "(embed_provider voyage).", json_schema_extra={"ui:widget": "env_var"})
    anthropic_api_key_env_var: str = Field(default="ANTHROPIC_API_KEY", description="Env var on the host holding the Anthropic key.",
                                           json_schema_extra={"ui:widget": "env_var"})
    model: str = Field(default="claude-opus-5-5", description="Claude model that writes the answer.")
    effort: Literal["low", "medium", "high"] = Field(default="low", description="Claude effort: low answers fastest.")
    max_tokens: int = Field(default=2000, description="Longest answer, in tokens.")
    top_k: int = Field(default=6, description="Passages retrieved per question.")
    title_key: str = Field(default="title", description="Chunk metadata key with the page title (for citations).")
    url_key: str = Field(default="url", description="Chunk metadata key with the page URL (for citations).")
    system_prompt: Optional[str] = Field(default=None, description="System prompt. Default: answer only from the passages, cite them, "
                                                                   "say so when they don't cover the question.")
    receipts: Optional[DirectReceiptsConfig] = Field(default=None, description="Record a retrieval receipt per answer and accept "
                                                                               "thumbs-up/down on it (api/feedback). Omit for no receipts or ratings.")
    knowledge_bases: Optional[List[DirectKnowledgeBase]] = Field(default=None, description="Agent tools: more pgvector knowledge bases "
                                                                 "Claude can search (search_<name>), e.g. a GitHub repo + issues KB.")
    skill_dir: Optional[str] = Field(default=None, description="Agent tools: a skill folder (SKILL.md + references/) bundled into the "
                                     "function: SKILL.md goes in the system prompt and read_skill_file reads its references. "
                                     "A relative path resolves against this component's defs folder.")
    dagster_plus: Optional[DirectDagsterPlus] = Field(default=None, description="Agent tools: read-only Dagster+ MCP tools for live "
                                                                                "questions (runs, failures, assets, freshness). "
                                                                                "Shorthand for an mcp_servers entry named dagster_plus.")
    mcp_servers: Optional[List[DirectMcpServer]] = Field(default=None, description="Agent tools: any remote MCP servers (APIs, SaaS, "
                                                         "your own services), read-only by default: tools appear as <name>__<tool>.")
    charts: bool = Field(default=False, description="Agent tools: make_chart, drawn on the page (line/bar/area/pie; from series or "
                                                    "from records bucketed by hour/day/week with zero-filled gaps).")
    max_tool_turns: int = Field(default=8, description="Agent tools: most Claude turns per question.")
    max_duration_seconds: int = Field(default=60, description="Vercel maxDuration for api/ask (60 on Hobby; Pro allows more).")
    share_links: bool = Field(default=True, description="A Share link button: saves a frozen snapshot of the conversation (api/share, "
                                                        "in this database) and gives a ?share=<id> link that opens it read-only, "
                                                        "ready for follow-ups. Copy as Markdown is always there.")
    share_table: str = Field(default="public.static_site_chat_shares", description="Table the share snapshots go in "
                                                                                   "(created on first use).")
    daily_questions_per_person: Optional[int] = Field(default=None, description="Most questions one person may ask per day "
        "(UTC). A person is the email of a static_site_publish vercel_signin session, or else their IP address (stored hashed). "
        "Answers use your own model keys, so this caps what one person can spend. Unset: no limit.")
    daily_questions_total: Optional[int] = Field(default=None, description="Most questions the whole site answers per day "
        "(UTC), a ceiling on daily model spend. Unset: no limit.")
    usage_table: str = Field(default="public.static_site_chat_usage", description="Table the daily question counts go in, in "
                                                                                  "this database (created on first use).")
    scope_metadata_key: Optional[str] = Field(default=None, description="Personal context: the chunk metadata field naming who "
        "may see a chunk (e.g. owner, carried by context_engineering_pipeline's metadata_columns). Every search (the first one and "
        "the agent's search_<name>) then returns only chunks owned by the signed-in person (the static_site_publish vercel_signin "
        "email, read from the verified session cookie), scope_shared_values chunks and, with scope_include_unscoped, chunks with "
        "no owner. Not signed in: shared chunks only. Values are compared lowercased.")
    scope_shared_values: List[str] = Field(default_factory=list, description="Personal context: owner values everyone may see, "
                                           "e.g. [everyone, team:all].")
    scope_include_unscoped: bool = Field(default=True, description="Personal context: also return chunks with no owner "
                                         "(company knowledge indexed without one).")
    remember_table: Optional[str] = Field(default=None, description="Personal context: a table (schema.table) in this database "
        "for notes. Claude gets remember and forget tools for a signed-in person (\"remember that I prefer weekly summaries\"): a "
        "note is saved with owner = their email (id, owner, note, created_at, run_id; created if missing; the same table "
        "knowledge_search_server's remember writes). Index it with your pipeline, owner as scope_metadata_key, so only they "
        "find it. Needs scope_metadata_key. Not signed in: the tools aren't offered.")

    @model_validator(mode="after")
    def _check_scope(self):
        if self.scope_metadata_key and not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", self.scope_metadata_key):
            raise ValueError("chat.direct.scope_metadata_key must be a plain field name")
        if self.remember_table:
            if not self.scope_metadata_key:
                raise ValueError("chat.direct.remember_table needs scope_metadata_key, so notes stay private to their owner")
            if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", self.remember_table):
                raise ValueError("chat.direct.remember_table must be a table name (schema.table)")
        return self


class ChatConfig(dg.Model):
    """site_type chat: how the page answers. backend dagster: its /api/ask function launches a Dagster run and reads the answer back.
    backend direct: the function searches the knowledge base and calls Claude itself (seconds, not a run)."""
    backend: Literal["dagster", "direct"] = Field(default="dagster", description="dagster: one Dagster run per question (every answer is a "
                                                                                  "run you can open; ~1 minute). direct: the function answers "
                                                                                  "itself from a pgvector knowledge base (streams in seconds).")
    direct: Optional[DirectChatConfig] = Field(default=None, description="backend direct: the knowledge base and model.")
    graphql_url: Optional[str] = Field(default=None, description="backend dagster: Dagster GraphQL endpoint, e.g. https://<org>.dagster.cloud/<deployment>/graphql "
                                                                 "(or http://localhost:3000/graphql against dagster dev).")
    location_name: Optional[str] = Field(default=None, description="backend dagster: code location that owns the answer asset.")
    asset_key: Optional[str] = Field(default=None, description="backend dagster: asset each question materializes, e.g. web_answer. Its prompt reads the question from "
                                                               "the {tag.chat/question} run tag (and earlier turns from {tag.chat/history}).")
    answer_metadata_key: str = Field(default="final_answer", description="Output-metadata entry on that asset holding the answer "
                                                                          "(anthropic_agent writes final_answer).")
    token_env_var: str = Field(default="DAGSTER_API_TOKEN", description="Env var the hosted function reads the Dagster+ API token "
                                                                        "from (set it on the host, e.g. with static_site_publish vercel_env). "
                                                                        "Never sent to the browser.",
                               json_schema_extra={"ui:widget": "env_var"})
    repository_name: str = Field(default="__repository__", description="Repository name (components projects use __repository__).")
    job_name: str = Field(default="__ASSET_JOB", description="Job to launch with the asset selected (the implicit asset job by default).")
    run_tags: Optional[Dict[str, Any]] = Field(default=None, description="Extra run tags, e.g. {dagster/priority: 10}.")
    non_isolated: bool = Field(default=True, description="Tag runs dagster/isolation: disabled (fast start on the standing code server; "
                                                        "Dagster+ needs non_isolated_runs enabled).")
    in_process: bool = Field(default=True, description="Run the steps in one process (in_process executor) for a faster reply.")
    run_url_base: Optional[str] = Field(default=None, description="Dagster UI base URL, e.g. https://<org>.dagster.cloud/<deployment>: "
                                                                  "each answer links to its run.")
    examples: Optional[List[str]] = Field(default=None, description="Suggested questions shown as buttons.")
    placeholder: str = Field(default="Ask a question…", description="Input placeholder.")
    welcome: Optional[str] = Field(default=None, description="First assistant message (markdown).")
    max_question_chars: int = Field(default=1000, description="Longest question accepted.")
    history_turns: int = Field(default=4, description="Earlier turns sent with a follow-up (0 = each question stands alone).")
    timeout_seconds: int = Field(default=240, description="How long the page waits for a run before giving up.")
    embed_allowed_origins: Optional[List[str]] = Field(default=None, description="Sites that may embed this chat (an iframe, or "
        "the embed.js launcher and side panel), as origins: https://docs.example.com. Sets the CSP frame-ancestors header "
        "(vercel.json), makes api/ask answer only requests from this site or these origins, and writes embed.js "
        "(show_embed_link adds a dialog with the snippets). '*' allows any site (then cap spend with direct.daily_questions_*). Unset: no embedding.")
    show_embed_link: bool = Field(default=False, description="Show an 'Embed this chat' link under the page title that opens a "
        "dialog with the embed.js and iframe snippets, ready to copy. Needs embed_allowed_origins. Off by default.")


class ToolField(dg.Model):
    """One input on a site_type tool form."""
    name: str = Field(description="Field name (letters, digits, underscore). Reaches the run as fields.<name> (skill_run: env SKILL_FIELD_<NAME>).")
    label: Optional[str] = Field(default=None, description="Label shown on the form (defaults to the name).")
    type: Literal["file", "url", "text", "textarea", "select", "secret", "checkbox", "date", "number"] = Field(default="text", description=
        "file (an upload: stored privately, handed to the run as its input), url (also the run's input: a GitHub repo URL is fetched "
        "by skill_run), text, textarea, select (options), secret (a credential: encrypted in the browser's request, never stored, "
        "decrypted only inside the run), checkbox, date (reaches the run as YYYY-MM-DD), number.")
    required: bool = Field(default=False, description="The form refuses to submit without it. With both a file and a url field, "
                                                      "either one counts as the input.")
    options: Optional[List[str]] = Field(default=None, description="select: the choices, as values or 'value|Label'.")
    default: Optional[str] = Field(default=None, description="Starting value. A date can be today, today-30 or today+7: the day it is for the visitor.")

    @model_validator(mode="before")
    @classmethod
    def _scalars_as_text(cls, v):
        # YAML reads `default: false` (a checkbox) or `default: 2` as a bool or number; the page compares text.
        if isinstance(v, dict):
            v = dict(v)
            for k in ("default", "placeholder"):
                if isinstance(v.get(k), bool):
                    v[k] = "true" if v[k] else "false"
                elif isinstance(v.get(k), (int, float)):
                    v[k] = str(v[k])
                elif hasattr(v.get(k), "isoformat"):      # YAML reads 2026-01-31 as a date
                    v[k] = v[k].isoformat()[:10]
            if isinstance(v.get("options"), list):
                v["options"] = [str(o).lower() if isinstance(o, bool) else str(o) for o in v["options"]]
            if isinstance(v.get("show_when"), dict):
                v["show_when"] = {k: [str(x).lower() if isinstance(x, bool) else str(x) for x in (xs if isinstance(xs, list) else [xs])]
                                  for k, xs in v["show_when"].items()}
        return v
    help: Optional[str] = Field(default=None, description="Small text under the field.")
    placeholder: Optional[str] = Field(default=None, description="Placeholder text.")
    accept: Optional[str] = Field(default=None, description="file: file types the picker offers, e.g. .zip,.py,.json.")
    show_when: Optional[Dict[str, List[str]]] = Field(default=None, description=
        "Show this field only while each named select or checkbox field has one of the listed values, e.g. {tool: [dbt]} (a "
        "checkbox's values are true and false). A hidden field is not sent and is not required; the host function drops its "
        "value too.")
    group: Optional[str] = Field(default=None, description="Put the field in a collapsed section with this title (e.g. Options), "
                                                          "placed where the group's first field is. Fields keep their order inside it.")


class ToolConfig(dg.Model):
    """site_type tool: a form whose submit starts one Dagster run (e.g. the skill_run component) and shows its progress, report and result."""
    fields: List[ToolField] = Field(description="The form's inputs, in order.")
    graphql_url: Optional[str] = Field(default=None, description="Dagster GraphQL endpoint, e.g. https://<org>.dagster.cloud/<deployment>/graphql. "
                                                                 "Unset: from hosting_resource_key.")
    location_name: Optional[str] = Field(default=None, description="Code location that owns the asset. Unset: from hosting_resource_key.")
    asset_key: str = Field(description="Asset each submit materializes (a skill_run asset, or any asset whose config takes input, fields, "
                                       "secrets and requested_by). With asset_routes, the one used when the route field's value has no route.")
    fields_as: Literal["request", "run_config"] = Field(default="request", description="How the fields reach the run. request: as skill_run takes "
        "them (input, fields, secrets and requested_by). run_config: each field is a run config value of asset_key under its own name, e.g. "
        "the `parameters` of a pandas_pipeline or polars_pipeline, or the `input` of an agentic_pipeline. A field left empty isn't sent, so "
        "the asset's own default counts. It takes no file or secret fields: run config is readable in Dagster.")
    op_name: Optional[str] = Field(default=None, description="The op that takes the run config, when it isn't the asset key with __ between its parts.")
    rows_from: Optional[str] = Field(default=None, description="Shows the rows this run made as a table, with a CSV download: the name of a JSON metadata "
        "entry of asset_key that holds a list of rows, or of an entry in a pipeline's `outputs`. A pandas_pipeline or polars_pipeline gives "
        "one with a last step {name: result, op: lookup, input: <step>, first_row_only: false} and outputs: "
        "{rows: \"@activity('result').output.value\"}. Each visitor gets the rows of their own run, also when two run it at once.")
    total_from: Optional[str] = Field(default=None, description="rows_from: the entry with how many rows there are in all, when rows_from holds only the first ones.")
    source_asset_keys: Optional[List[str]] = Field(default=None, description="The tables asset_key reads, e.g. [orders]. In one run with the page they go first, "
        "and the page isn't made while one of them has never been made where this runs: nothing goes online that could only fail.")
    result_columns: Optional[List[str]] = Field(default=None, description="rows_from: the columns to show, in this order. Unset: all of them, by name.")
    asset_keys: Optional[List[str]] = Field(default=None, description="More assets launched in the same run after asset_key, e.g. a chain "
                                                                      "(convert -> upload -> notify). The request's config goes to asset_key; the page's "
                                                                      "progress bar counts finished steps across the chain.")
    route_field: Optional[str] = Field(default=None, description="A select field whose value picks the asset to launch from asset_routes, e.g. tool: one "
                                                                 "skill_run asset per skill (dbt, adf, ...), each its own run history.")
    asset_routes: Optional[Dict[str, str]] = Field(default=None, description="route_field value -> asset key to launch, e.g. {dbt: "
                                                                             "dbt_migration, adf: adf_migration}. Every value must be one "
                                                                             "of the field's options.")
    token_env_var: str = Field(default="DAGSTER_API_TOKEN", description="Env var on the host with the Dagster+ API token. Never sent to the browser.",
                               json_schema_extra={"ui:widget": "env_var"})
    repository_name: str = Field(default="__repository__", description="Repository name (components projects use __repository__).")
    job_name: str = Field(default="__ASSET_JOB", description="Job to launch with the asset selected.")
    run_tags: Optional[Dict[str, Any]] = Field(default=None, description="Extra run tags.")
    run_url_base: Optional[str] = Field(default=None, description="Dagster UI base URL, e.g. https://<org>.dagster.cloud/<deployment>: the page links each run.")
    submit_label: str = Field(default="Run", description="Submit button text.")
    result_label: str = Field(default="Download the result", description="Download button text.")
    max_upload_mb: float = Field(default=4.0, description="Largest upload. Uploads pass through the host's function, which caps a request "
                                                          "at about 4.5 MB on Vercel; offer a url field for bigger inputs.")
    blob_token_env_var: str = Field(default="BLOB_READ_WRITE_TOKEN", description="Env var on the host with the private Vercel Blob store's "
                                                                                 "read-write token (uploads and results; the run needs the same store).",
                                    json_schema_extra={"ui:widget": "env_var"})
    blob_prefix: str = Field(default="tool", description="Folder in the Blob store (inputs under <prefix>/in/, results under <prefix>/out/).")
    secret_key_env_var: str = Field(default="SKILL_RUN_SECRET_KEY", description="Env var on the host with the key that encrypts secret fields "
                                                                               "(the run decrypts with the same key). Needed only when the form has a secret field.",
                                    json_schema_extra={"ui:widget": "env_var"})
    retention_hours: int = Field(default=24, description="Shown on the page: how long uploads and results are kept (skill_run deletes them; "
                                                         "uploads also expire in the store after a day).")
    daily_runs_per_person: Optional[int] = Field(default=None, description="Most runs one person may start per day (UTC): the vercel_signin email, "
                                                                           "else a hash of their IP. Needs db_url_env_var. Unset: no limit.")
    daily_runs_total: Optional[int] = Field(default=None, description="Most runs the whole site starts per day (UTC). Needs db_url_env_var.")
    db_url_env_var: str = Field(default="DATABASE_URL", description="Env var on the host with a Postgres URL for the daily counts.",
                                json_schema_extra={"ui:widget": "env_var"})
    usage_table: str = Field(default="public.static_site_tool_usage", description="Table the daily counts go in (created on first use).")
    privacy_note: Optional[str] = Field(default=None, description="Markdown under the form: what happens to an upload. A default note "
                                                                  "(private store, deleted after retention_hours, secrets never stored) is shown when unset.")
    timeout_minutes: int = Field(default=240, description="How long the page keeps polling a run.")


class HitlConfig(dg.Model):
    """site_type hitl: a review queue for human-in-the-loop requests filed by hitl_site_gate. Reviewers sign in
    (static_site_publish vercel_signin), see each pending request with its context, approve, reject, answer or edit it,
    and every vote is kept as an audit trail. hitl_site_gate's watcher turns a decision into the same approval token
    the Slack, Teams and file channels write."""
    db_url_env_var: str = Field(default="HITL_DATABASE_URL", description="Env var on the host with the Postgres URL hitl_site_gate also "
                                                                         "uses (set it with static_site_publish vercel_env).",
                                json_schema_extra={"ui:widget": "env_var"})
    requests_table: str = Field(default="hitl_requests", description="Table of requests: the same name as hitl_site_gate's requests_table.")
    events_table: str = Field(default="hitl_events", description="Table of votes and status changes (the audit trail): the same name as "
                                                                 "hitl_site_gate's events_table.")
    sources: Optional[List[str]] = Field(default=None, description="Show only requests from these hitl_site_gate asset_names. Unset: all of them.")
    reviewers: Optional[List[str]] = Field(default=None, description="Who may decide anything on this site: emails, or '@company.com' for a "
                                                                     "domain. A request's own approvers list narrows it further. Unset: "
                                                                     "anyone who can sign in.")
    refresh_seconds: int = Field(default=30, description="How often the open page reloads the queue (paused while you type).")
    history_days: int = Field(default=14, description="How far back the Decided tab goes.")
    max_requests: int = Field(default=300, description="Most requests the page loads at once.")


class NavLink(dg.Model):
    label: str = Field(description="Link text.")
    href: str = Field(description="URL or relative path.")
    active: bool = Field(default=False, description="Highlight it as the current page (set for you by site_type pages).")


# ---------------------------------------------------------------------------- helpers

def _read_skill_dir(path: str) -> Dict[str, Any]:
    """Bundles a skill folder for the chat function: SKILL.md's body (front matter dropped) and every other text file."""
    root = os.path.abspath(path)
    md = os.path.join(root, "SKILL.md")
    if not os.path.isfile(md):
        raise ValueError(f"chat.direct.skill_dir: no SKILL.md in {root}")
    body = open(md, encoding="utf-8").read()
    name = os.path.basename(root)
    m = re.match(r"^---\s*\n(.*?)\n---\s*\n", body, re.S)
    if m:
        nm = re.search(r"^name:\s*(.+)$", m.group(1), re.M)
        name = nm.group(1).strip() if nm else name
        body = body[m.end():]
    files: Dict[str, str] = {}
    for dirpath, _dirs, names in os.walk(root):
        for n in sorted(names):
            full = os.path.join(dirpath, n)
            rel = os.path.relpath(full, root).replace(os.sep, "/")
            if rel == "SKILL.md" or not rel.endswith((".md", ".txt", ".yaml", ".yml", ".py", ".json")):
                continue
            try:
                files[rel] = open(full, encoding="utf-8").read()
            except (UnicodeDecodeError, OSError):
                continue
    return {"name": name, "body": body.strip(), "files": files}


def _safe_url(u: Any) -> Optional[str]:
    """http(s), mailto, data:image, or a relative path; anything else (javascript:, ...) is dropped."""
    if u is None:
        return None
    s = str(u).strip()
    if not s or s.lower() in ("nan", "none"):
        return None
    if re.match(r"^(https?:|mailto:|data:image/)", s, re.I):
        return s
    if ":" in s.split("/")[0]:
        return None
    return s


def _inline(text: str) -> str:
    out = _html.escape(text)
    out = re.sub(r"`([^`]+)`", r"<code>\1</code>", out)
    out = re.sub(r"!\[([^\]]*)\]\((https?://[^)\s]+)\)", r'<img src="\2" alt="\1" loading="lazy">', out)
    out = re.sub(r"\[([^\]]+)\]\((https?://[^)\s]+|mailto:[^)\s]+)\)", r'<a href="\2">\1</a>', out)
    out = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", out)
    out = re.sub(r"(?<![\w*])\*(?!\s)(.+?)(?<!\s)\*(?![\w*])", r"<em>\1</em>", out)
    return out


def rich(text: Any) -> str:
    """Inline markdown (**bold**, *italic*, `code`, links), line breaks; everything else escaped."""
    if text is None:
        return ""
    return _inline(str(text)).replace("\n", "<br>")


def md(text: Any) -> str:
    """Small, safe markdown: #/##/### headings, paragraphs, - and 1. lists, > quotes, plus rich() inline marks."""
    if text is None:
        return ""
    out: List[str] = []
    para: List[str] = []
    lst: Optional[str] = None
    quote: List[str] = []

    def flush():
        nonlocal lst
        if para:
            out.append("<p>" + "<br>".join(_inline(p) for p in para) + "</p>")
            para.clear()
        if quote:
            out.append("<blockquote><p>" + "<br>".join(_inline(q) for q in quote) + "</p></blockquote>")
            quote.clear()
        if lst:
            out.append(f"</{lst}>")
            lst = None

    for raw in str(text).replace("\r\n", "\n").split("\n"):
        line = raw.rstrip()
        if not line.strip():
            flush()
            continue
        h = re.match(r"^(#{1,3})\s+(.*)$", line)
        ul = re.match(r"^\s*[-*]\s+(.*)$", line)
        ol = re.match(r"^\s*\d+[.)]\s+(.*)$", line)
        q = re.match(r"^>\s?(.*)$", line)
        if h:
            flush()
            level = len(h.group(1)) + 1
            out.append(f"<h{level}>{_inline(h.group(2))}</h{level}>")
        elif ul or ol:
            kind = "ul" if ul else "ol"
            if para or quote or (lst and lst != kind):
                flush()
            if not lst:
                out.append(f"<{kind}>")
                lst = kind
            out.append(f"<li>{_inline((ul or ol).group(1))}</li>")
        elif q:
            if para or lst:
                flush()
            quote.append(q.group(1))
        else:
            if lst or quote:
                flush()
            para.append(line.strip())
    flush()
    return "\n".join(out)


def slugify(text: Any, taken: Optional[set] = None) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", str(text or "").lower()).strip("-")[:70] or "item"
    if taken is not None:
        base, i = s, 2
        while s in taken:
            s, i = f"{base}-{i}", i + 1
        taken.add(s)
    return s


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, float) and v != v) or (isinstance(v, str) and not v.strip())


def _to_date(v: Any) -> Optional[_dt.datetime]:
    if _blank(v):
        return None
    if isinstance(v, _dt.datetime):
        return v
    if isinstance(v, _dt.date):
        return _dt.datetime(v.year, v.month, v.day)
    try:
        import pandas as pd
        t = pd.to_datetime(v, errors="coerce")
        return None if pd.isna(t) else t.to_pydatetime()
    except Exception:
        return None


def _date_label(v: Any) -> str:
    d = _to_date(v)
    return f"{d:%b} {d.day}, {d.year}" if d else ("" if _blank(v) else str(v))


def _tags(v: Any) -> List[str]:
    if _blank(v):
        return []
    if isinstance(v, (list, tuple)):
        return [str(t).strip() for t in v if not _blank(t)]
    if hasattr(v, "tolist"):
        return _tags(v.tolist())
    return [t.strip() for t in re.split(r"[,;|]", str(v)) if t.strip()]


def _fmt(v: Any) -> str:
    if _blank(v):
        return ""
    if isinstance(v, bool):
        return "Yes" if v else "No"
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.0f}" if v.is_integer() and abs(v) >= 1000 else f"{v:,.2f}".rstrip("0").rstrip(".")
    if hasattr(v, "strftime"):  # date, datetime, pandas Timestamp
        return f"{v:%b} {v.day}, {v.year}"
    if isinstance(v, str) and _ISO_DATETIME.match(v.strip()):
        try:
            d = _dt.datetime.fromisoformat(v.strip().replace("Z", "+00:00"))
            return f"{d:%b} {d.day}, {d.year}"
        except ValueError:
            pass
    return str(v)


_ISO_DATETIME = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$")


def _parquet_bytes(df: Any) -> bytes:
    """A DataFrame as Parquet (pyarrow), for the workbook page's DuckDB."""
    import io
    try:
        import pyarrow  # noqa: F401
    except ImportError as exc:
        raise ImportError("site_type workbook (and a workbook page in site_type pages) writes data.parquet, which needs pyarrow. "
                          "It is in static_site's requirements.txt but not installed by dagster-community-components: add it to "
                          "your project with `uv add pyarrow` (or `pip install pyarrow`), then rerun.") from exc
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, compression="zstd")
    return buf.getvalue()


def _records(df: Any) -> List[Dict[str, Any]]:
    if df is None:
        return []
    if hasattr(df, "to_dict"):
        return df.to_dict(orient="records")
    if isinstance(df, list):
        return [dict(r) for r in df]
    raise ValueError(f"upstream_asset_key must be a DataFrame or list of dicts, got {type(df).__name__}")


def _strip_fences(text: str) -> str:
    m = re.search(r"```(?:json)?\s*(.*?)```", text, re.S)
    return m.group(1) if m else text


def parse_document(value: Any) -> Dict[str, Any]:
    """A site document from a dict, JSON text, or an agentic_pipeline step output ({"text": ..., "extracted": ...})."""
    if value is None:
        return {}
    if hasattr(value, "to_dict") and hasattr(value, "columns"):
        raise ValueError("content_asset_key points at a DataFrame; use upstream_asset_key for rows")
    if isinstance(value, dict):
        if isinstance(value.get("extracted"), dict):
            return value["extracted"]
        if "text" in value and len(value) <= 3 and isinstance(value["text"], str):
            return parse_document(value["text"])
        return value
    if isinstance(value, str):
        text = _strip_fences(value).strip()
        start, end = text.find("{"), text.rfind("}")
        if start == -1 or end <= start:
            return {"body": text} if text else {}
        doc = json.loads(text[start:end + 1])
        if not isinstance(doc, dict):
            raise ValueError("content JSON must be an object")
        return doc
    raise ValueError(f"unsupported content type {type(value).__name__}")


def fetch_template(url: str, token_env_var: Optional[str] = None) -> str:
    """Download a template (e.g. a raw.githubusercontent.com URL); a token in token_env_var is sent as a Bearer header."""
    import urllib.request
    if not url.startswith("https://"):
        raise ValueError("template_url must be an https:// URL")
    req = urllib.request.Request(url, headers={"User-Agent": "dagster-static-site"})
    token = os.environ.get(token_env_var) if token_env_var else None
    if token_env_var and not token:
        raise RuntimeError(f"template_url needs a token in env var {token_env_var}")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310 -- https only, checked above
        return r.read().decode("utf-8")


def make_env():
    try:
        import jinja2
    except ImportError as exc:
        raise ImportError("jinja2 is required for static_site: pip install jinja2") from exc
    from markupsafe import Markup
    env = jinja2.Environment(autoescape=True)
    env.filters["md"] = lambda v: Markup(md(v))
    env.filters["rich"] = lambda v: Markup(rich(v))
    env.filters["host"] = lambda u: re.sub(r"^https?://(www\.)?", "", str(u)).split("/")[0]
    env.filters["json"] = lambda v: Markup(json.dumps(v, default=str).replace("</", "<\\/"))
    return env


class DashboardTile(dg.Model):
    @model_validator(mode="before")
    @classmethod
    def _one_sort_by(cls, data: Any) -> Any:
        return _goal_number(_unwrap_sort_by(data))

    title: str = Field(description="Tile heading.")
    kind: Literal["line", "bar", "area", "pie", "scatter", "bubble", "heatmap", "number", "table", "pivot", "map", "sankey", "graph",
                  "chord", "tree", "treemap", "sunburst", "rose", "polar", "radar", "gauge", "bullet", "spiral", "windrose", "venn",
                  "gantt", "fan", "histogram", "density", "box", "violin", "candlestick", "stream", "waterfall", "funnel", "waffle",
                  "marimekko", "parallel", "arc", "org", "text", "markdown"] = Field(
        default="bar", description="line / bar / area / pie; scatter or bubble (x, y, size); heatmap (x by y); number (one big value); "
                                   "table; pivot (rows x cols); map (points, clusters, heat or shaded regions); sankey (flows along "
                                   "path); graph (network) or chord (source -> target); tree, treemap or sunburst (levels in path); rose "
                                   "(nightingale); polar (radial bars); radar (spokes = x or columns); gauge; bullet (actual vs goal); spiral "
                                   "(time wound per cycle); windrose (direction x, stacked by group); venn (sets); gantt (x start, end, y row); "
                                   "fan (percentile bands over time, or lower/upper columns); histogram / density (of value); box / violin (value, "
                                   "compared across x); candlestick (open/high/low/close, or value, per period); stream (time x split by "
                                   "group); waterfall (running total across x); funnel (stages in x); waffle (100 squares); marimekko "
                                   "(x widths, group shares); parallel (coordinates over columns); arc (source -> target on a line); org "
                                   "(item and parent); text / markdown (a note: the tile's text as markdown, no data).")
    tab: Optional[str] = Field(default=None, description="Put the tile on this tab. Tiles with a tab name show on that tab, tiles without one "
                                                         "on every tab (a KPI row, say). Filters apply across tabs.")
    x: Optional[str] = Field(default=None, description="Column on the x axis: a time column (bucketed by `bucket`) or a category. "
                                                     "table: group rows by it (leave unset for raw rows).")
    bucket: Literal["minute", "5min", "15min", "hour", "day", "week", "month", "weekday", "hour_of_day", "month_of_year"] = Field(
        default="day", description="Period for a time x axis (and number trends): minute, 5min, 15min, hour, day, week or month. "
                                   "weekday, hour_of_day and month_of_year fold time into a repeating category, e.g. runs by hour of day.")
    y: Optional[str] = Field(default=None, description="scatter / bubble: numeric y column. heatmap: the vertical category.")
    y_bucket: Optional[Literal["minute", "5min", "15min", "hour", "day", "week", "month", "weekday", "hour_of_day", "month_of_year"]] = Field(
        default=None, description="heatmap: period for a time y column, e.g. weekday with x bucketed by hour_of_day.")
    size: Optional[str] = Field(default=None, description="bubble: numeric column for the bubble size.")
    source: Optional[str] = Field(default=None, description="graph / chord (and sankey): the from column of each connection.")
    target: Optional[str] = Field(default=None, description="graph / chord (and sankey): the to column of each connection.")
    path: Optional[List[str]] = Field(default=None, description="sankey: the stages a row flows through, e.g. [region, job, status]. "
                                                                "tree / treemap / sunburst: the levels, e.g. [team, job].")
    rows: Optional[List[str]] = Field(default=None, description="pivot: columns down the side (one or more levels).")
    cols: Optional[List[str]] = Field(default=None, description="pivot: columns across the top (one or more levels).")
    totals: bool = Field(default=True, description="pivot: show row and column totals.")
    value2: Optional[str] = Field(default=None, description="line / bar / area: a second measure, drawn as a line on a right-hand axis.")
    agg2: Optional[Agg] = Field(default=None, description="How to aggregate value2 (sum); bullet: goal_value. Same choices as agg.")
    format2: Optional[Literal["number", "compact", "percent", "currency", "duration"]] = Field(default=None, description="Number format of the right-hand axis.")
    label2: Optional[str] = Field(default=None, description="Legend name of the value2 line.")
    horizontal: bool = Field(default=False, description="bar: horizontal bars (long category names read better).")
    donut: bool = Field(default=False, description="pie: a donut (ring) instead of a full pie.")
    goal: Optional[float] = Field(default=None, description="bullet: one goal for every bar.")
    goal_value: Optional[Union[str, float]] = Field(default=None, description="bullet: a column whose aggregate (agg2) is each bar's "
                                                    "goal. A number here (goal_value: 200) is read as goal: one fixed goal.")
    bands: Optional[List[float]] = Field(default=None, description="gauge / bullet: thresholds for the colored or shaded ranges, e.g. [0.5, 0.8]. "
                                                                   "windrose: bins for a numeric group, e.g. speeds [2, 5, 10].")
    min: Optional[float] = Field(default=None, description="gauge: the dial's low end (0).")
    max: Optional[float] = Field(default=None, description="gauge: the dial's high end (1 for percent, else a bit above the value).")
    invert: bool = Field(default=False, description="gauge / bullet: lower is better (green at the low end; under the goal is good).")
    cycle: Optional[Literal["day", "week", "year"]] = Field(default=None, description="spiral: one turn per day, week (default) or year.")
    sets: Optional[List[str]] = Field(default=None, description="venn: 2-3 true/false columns, one per set.")
    item: Optional[str] = Field(default=None, description="venn (without sets): the item id column; x names each row's set.")
    end: Optional[str] = Field(default=None, description="gantt: end column (x is the start; y labels the row, e.g. a task or room).")
    lower: Optional[str] = Field(default=None, description="fan: lower bound column (with upper; value is the middle). Unset: bands are the "
                                                          "10/25/75/90th percentiles of value per period.")
    upper: Optional[str] = Field(default=None, description="fan: upper bound column.")
    bins: Optional[int] = Field(default=None, description="histogram: about how many bins (auto by default).")
    bin_width: Optional[float] = Field(default=None, description="histogram: exact bin width (instead of bins).")
    open: Optional[str] = Field(default=None, description="candlestick: open column (with high, low, close). Unset: candles come from value.")
    high: Optional[str] = Field(default=None, description="candlestick: high column.")
    low: Optional[str] = Field(default=None, description="candlestick: low column.")
    close: Optional[str] = Field(default=None, description="candlestick: close column.")
    parent: Optional[str] = Field(default=None, description="org: the column naming each item's parent (empty at the top).")
    lat2: Optional[str] = Field(default=None, description="map flows: latitude each row goes to (lat/lon is where it starts).")
    lon2: Optional[str] = Field(default=None, description="map flows: longitude each row goes to.")
    facet: Optional[str] = Field(default=None, description="line / bar / area: small multiples, one mini chart per value of this column "
                                                          "(12 at most) on a shared scale.")
    map_style: Optional[Literal["points", "cluster", "heat", "choropleth", "flows"]] = Field(
        default=None, description="map: points (default), cluster (grouped markers), heat (a heat layer weighted by value) or "
                                  "choropleth (regions shaded by value; needs region) or flows (lines from lat/lon to lat2/lon2). size sizes "
                                  "the points (a bubble map).")
    region: Optional[str] = Field(default=None, description="map choropleth: column naming each row's region (country name or ISO "
                                                            "code, US state name...).")
    geojson: Optional[str] = Field(default=None, description="map choropleth: region shapes: world (countries, the default), us_states, "
                                                             "or an https URL of a GeoJSON file.")
    geo_key: Optional[str] = Field(default=None, description="map choropleth: GeoJSON property to match region against (default: "
                                                             "any name or code property).")
    group: Optional[str] = Field(default=None, description="Split into one series per value of this column (12 at most; the rest is 'other').")
    value: Optional[str] = Field(default=None, description="Column to aggregate. Unset: count rows.")
    agg: Optional[Agg] = Field(
        default=None, description="How to aggregate `value` (default sum when value is set, else count): " + _AGG_HELP + ". "
                                  "median and pNN read the middle / NNth-percentile value, e.g. p95 latency.")
    where: Optional[Dict[str, Any]] = Field(default=None, description="This tile only: keep rows whose column equals a value or one of "
                                                                     "a list, e.g. {status: FAILURE} or {job: [etl, dbt_build]}, or "
                                                                     "compares: {duration_s: {'>=': 60, '<': 300}} (ops > >= < <= on "
                                                                     "numbers or dates, != with a value or a list). Columns AND together.")
    stacked: bool = Field(default=False, description="bar/area: stack the series.")
    limit: Optional[int] = Field(default=None, description="Categories shown (25), table rows (100) or map points (5000).")
    sort: Optional[Literal["asc", "desc"]] = Field(default=None, description="Category / table order (default: biggest first).")
    x_sort: Optional[Literal["value", "label", "none"]] = Field(
        default=None, description="Order of a category x axis: value (biggest first; sort: asc for smallest), label (A to Z with numbers "
                                  "in number order, so 09:00 < 10:00 and 2-Med < 10-Low; sort: desc reverses) or none (the order rows "
                                  "first appear in). Default: value, or number order for a numeric x. With label or none, limit keeps "
                                  "the first categories in that order; top_n still keeps the biggest.")
    links: Optional[Dict[str, str]] = Field(default=None, description="table: make a column's cells links, {column: URL template}. "
                                            "{name} is replaced with that row's value of column name (URL-encoded), e.g. "
                                            "{runId: 'https://acme.dagster.cloud/prod/runs/{runId}'}; a template that is only {url} "
                                            "uses a column of full URLs as they are. Also e.g. "
                                            "{runId: 'https://acme.dagster.cloud/prod/runs/{runId}'}. Raw rows can use any column; "
                                            "with x only {x's column}. http(s) only; opens in a new tab.")
    sort_by: Optional[SortColumn] = Field(default=None, description="table without x: column to sort raw rows by, highest / newest first "
                                                             "(sort: asc for oldest first). table with x: the x column (by label) or a "
                                                             "measure column (count, the value column, or a group's name), high to low "
                                                             "(sort: asc for low to high).")
    columns: Optional[List[str]] = Field(default=None, description="table: columns to show; map: columns in each point's popup.")
    format: Optional[Literal["number", "compact", "percent", "currency", "duration"]] = Field(
        default=None, description="How numbers read: percent expects a ratio (0.42), duration expects seconds.")
    trend: bool = Field(default=False, description="number: a sparkline of the value over the dashboard's time_column.")
    subtitle: Optional[str] = Field(default=None, description="number: a small line under the value.")
    lat: Optional[str] = Field(default=None, description="map: latitude column.")
    lon: Optional[str] = Field(default=None, description="map: longitude column.")
    width: int = Field(default=2, description="Width in quarters of the page (1-4).")
    height: Optional[Literal["s", "m", "l"]] = Field(default=None, description="Tile height (default m; s for number tiles).")
    description: Optional[str] = Field(default=None, description="A line under the tile title.")
    text: Optional[str] = Field(default=None, description="text / markdown: the note itself, in markdown (headings, **bold**, *italic*, "
                                                          "`code`, [links](https://...), - lists).")
    compare: Optional[str] = Field(default=None, description="number / line / bar / area: compare with an earlier period. previous_period "
                                   "(the same length just before the date range) or an offset like 7d, 4w, 1m, 1y (the same dates that "
                                   "much earlier). Numbers show the change, charts with a time x overlay the earlier period. Needs "
                                   "time_column (numbers) or a time x (charts).")
    compare_window: Optional[Literal["day", "week", "month", "quarter"]] = Field(
        default=None, description="number with compare, when the date range is 'All time': compare the last day / 7 / 30 / 90 days "
                                  "(ending at the newest row) with the period before (week).")
    good: Optional[Literal["up", "down", "none"]] = Field(default=None, description="compare: which direction is good, coloring the "
                                                                                     "change green or red (up).")
    format_rules: Optional[List["DashboardRule"]] = Field(
        default=None, description="number / table: conditional formatting, [{op, value, color, background, column}]. The first rule a "
                                  "value matches colors it, e.g. [{op: '>', value: 0.1, color: bad}].")
    top_n: Optional[int] = Field(default=None, description="Categorical charts (bar, line, area, pie, table with x, rose, polar, funnel, "
                                                           "waffle): keep the N biggest categories and fold the rest into one 'Other'.")


class DashboardRule(dg.Model):
    op: Literal[">", ">=", "<", "<=", "=", "!=", "between"] = Field(default=">", description="How the value compares with value "
                                                                                                "(between: value <= x <= value2).")
    value: Union[float, str] = Field(description="Threshold (a number, or text for = and !=).")
    value2: Optional[float] = Field(default=None, description="between: the upper bound.")
    color: Optional[str] = Field(default=None, description="Text color: good, bad, warn, muted or a CSS hex like #b42318.")
    background: Optional[str] = Field(default=None, description="Cell / tile background: good, bad, warn or a hex.")
    column: Optional[str] = Field(default=None, description="table: the column this rule applies to (default: every numeric column).")


DashboardTile.model_rebuild()


def dashboard_tile_schema() -> Dict[str, Any]:
    """What the page needs to check tiles it didn't get from YAML (edit mode, a URL layout, Ask): keys, kinds, defaults."""
    import typing
    fields = DashboardTile.model_fields
    return {"tile_keys": list(fields), "tile_kinds": list(typing.get_args(fields["kind"].annotation)),
            "tile_defaults": {k: f.default for k, f in fields.items() if not f.is_required() and f.default is not None}}


class DashboardFilter(dg.Model):
    column: str = Field(description="Column to filter on.")
    type: Optional[Literal["multiselect", "select", "date_range", "range", "search"]] = Field(
        default=None, description="Default: date_range for time columns, range for numbers, multiselect otherwise.")
    label: Optional[str] = Field(default=None, description="Label in the filter bar (default: the column name, with spaces).")
    depends_on: Optional[List[str]] = Field(default=None, description="Cascading: other filters' columns (or the time_column) whose "
                                            "choices narrow this one's options to the values in the rows they leave, with counts.")


_ENV_NAME = re.compile(r"^[A-Z_][A-Z0-9_]*$")


class LiveSnowflake(dg.Model):
    account: str = Field(description="Account identifier, e.g. myorg-myaccount (or the account locator).")
    user: str = Field(description="User with a key pair (ALTER USER ... SET RSA_PUBLIC_KEY), and a role that can only SELECT.")
    private_key_env_var: str = Field(default="SNOWFLAKE_PRIVATE_KEY", description="Env var on the host with the PEM private key (unencrypted PKCS#8).")
    warehouse: Optional[str] = Field(default=None, description="Warehouse to run on (default: the user's).")
    role: Optional[str] = Field(default=None, description="Role to use (default: the user's).")
    database: Optional[str] = Field(default=None, description="Database for unqualified names.")
    schema_name: Optional[str] = Field(default=None, description="Schema for unqualified names.")


class LiveBigQuery(dg.Model):
    project: str = Field(description="Project the query jobs run (and are billed) in.")
    credentials_env_var: str = Field(default="GOOGLE_SERVICE_ACCOUNT_JSON", description="Env var on the host with the service account's JSON key "
                                     "(roles: BigQuery Job User on the project, Data Viewer on the data).")
    location: Optional[str] = Field(default=None, description="Dataset location, e.g. US or EU.")
    max_bytes_billed: int = Field(default=10_000_000_000, description="A query that would scan more than this fails instead of running (bytes).")


class LiveDatabricks(dg.Model):
    host: str = Field(description="Workspace host, e.g. dbc-1234.cloud.databricks.com.")
    warehouse_id: str = Field(description="SQL warehouse ID.")
    token_env_var: str = Field(default="DATABRICKS_TOKEN", description="Env var on the host with a token (a service principal's is best). "
                               "Or set client_id_env_var + client_secret_env_var for OAuth machine-to-machine.")
    client_id_env_var: Optional[str] = Field(default=None, description="OAuth M2M: env var with the service principal's client ID.")
    client_secret_env_var: Optional[str] = Field(default=None, description="OAuth M2M: env var with its client secret.")
    catalog: Optional[str] = Field(default=None, description="Catalog for unqualified names.")
    schema_name: Optional[str] = Field(default=None, description="Schema for unqualified names.")


class LiveClickHouse(dg.Model):
    url: str = Field(description="HTTPS endpoint, e.g. https://abc123.us-east-1.aws.clickhouse.cloud:8443.")
    user: str = Field(default="default", description="User (ideally one with readonly = 1 in its settings profile).")
    password_env_var: str = Field(default="CLICKHOUSE_PASSWORD", description="Env var on the host with the password (unset = none).")
    database: Optional[str] = Field(default=None, description="Database for unqualified names.")


class DashboardLive(dg.Model):
    table: Optional[str] = Field(default=None, description="Table or view to read, e.g. analytics.runs (one of table / query).")
    query: Optional[str] = Field(default=None, description="Or one fixed SELECT (no semicolons), e.g. a join or a pre-aggregation. "
                                                           "Written here at build time; the browser can only send a date range.")
    dialect: Literal["postgres", "snowflake", "bigquery", "databricks", "clickhouse"] = Field(
        default="postgres", description="The database: postgres (Neon, Supabase, RDS...), snowflake, bigquery, databricks or clickhouse. "
                                        "Each but postgres needs its own block below.")
    db_url_env_var: str = Field(default="DASHBOARD_DATABASE_URL", description="postgres: env var ON THE HOST (Vercel / Netlify) holding the "
                                "postgres:// URL. Use a role that can only SELECT what the dashboard reads.")
    snowflake: Optional[LiveSnowflake] = Field(default=None, description="dialect snowflake: account, user, key pair, warehouse, role.")
    bigquery: Optional[LiveBigQuery] = Field(default=None, description="dialect bigquery: project, service account key, byte cap.")
    databricks: Optional[LiveDatabricks] = Field(default=None, description="dialect databricks: host, SQL warehouse, token or OAuth M2M.")
    clickhouse: Optional[LiveClickHouse] = Field(default=None, description="dialect clickhouse: HTTPS URL, user, password env var.")
    columns: Optional[List[str]] = Field(default=None, description="Extra columns to fetch besides those the tiles and filters use, "
                                                                   "so tile settings can regroup by them.")
    max_rows: int = Field(default=50000, description="Most rows per request (the newest, by time_column). Function responses are "
                                                     "capped near 4.5 MB on Vercel and 6 MB on Netlify.")
    refresh_seconds: int = Field(default=0, description="Refetch this often while the page is open (0 = when it opens and when "
                                                        "the date range changes).")
    cache_seconds: int = Field(default=60, description="CDN cache for identical requests, so many viewers make one query (0 = none).")
    statement_timeout_seconds: int = Field(default=15, description="Cancel a query that runs longer than this.")


class SummaryMetric(dg.Model):
    label: str = Field(description="Card title, e.g. 'Failure rate'.")
    value: Optional[str] = Field(default=None, description="Column to aggregate. Unset: count rows.")
    agg: Agg = Field(default="count", description="Aggregate of value: " + _AGG_HELP + ".")
    where: Optional[Dict[str, Any]] = Field(default=None, description="Only rows matching {column: value or [values]}, or a comparison "
                                                                     "{column: {'>=': 60}} (> >= < <= !=), as in dashboard tiles.")
    format: Literal["number", "compact", "percent", "currency", "duration"] = Field(
        default="number", description="percent: 0.12 shows as 12%; duration: seconds as 1h 5m.")
    good: Literal["up", "down", "none"] = Field(default="up", description="Which direction is good (colors the change).")

    @model_validator(mode="after")
    def _where_ok(self):
        _check_where(self.where, f"summary metric {self.label!r}")
        return self


class SummaryTop(dg.Model):
    title: str = Field(description="List title, e.g. 'Jobs with the most failures'.")
    by: str = Field(description="Column to rank.")
    value: Optional[str] = Field(default=None, description="Column to aggregate. Unset: count rows.")
    agg: Agg = Field(default="count", description="Aggregate of value: " + _AGG_HELP + ".")
    where: Optional[Dict[str, Any]] = Field(default=None, description="Only rows matching {column: value or [values]}, or a comparison "
                                                                     "{column: {'>=': 60}} (> >= < <= !=), as in dashboard tiles.")
    format: Literal["number", "compact", "percent", "currency", "duration"] = Field(default="number", description="Value format.")
    limit: int = Field(default=5, description="Rows in the list.")

    @model_validator(mode="after")
    def _where_ok(self):
        _check_where(self.where, f"summary top {self.title!r}")
        return self


_MONEY = {"USD": "$", "EUR": "€", "GBP": "£", "JPY": "¥", "INR": "₹", "KRW": "₩", "CAD": "CA$", "AUD": "A$", "NZD": "NZ$", "MXN": "MX$", "BRL": "R$"}


class SummaryConfig(dg.Model):
    time_column: str = Field(description="Date column: what falls in this period and the one before.")
    period: Literal["day", "week", "month", "quarter"] = Field(
        default="week", description="Compare the last day / 7 days / 30 days / 90 days with the one before.")
    anchor: Literal["now", "latest"] = Field(default="now", description="Periods end now, or at the newest row (for data that lags).")
    metrics: List[SummaryMetric] = Field(description="Headline numbers, each with its change and a sparkline.")
    tops: Optional[List[SummaryTop]] = Field(default=None, description="Ranked lists, with each entry's previous value.")
    currency: str = Field(default="USD", description="Currency for format: currency, such as EUR or GBP.")


class WorkbookFormula(dg.Model):
    name: str = Field(description="Column name.")
    formula: str = Field(description="Sigma-style formula over [Column] references, e.g. DateDiff(\"minute\", [started_at], [ended_at]) "
                                     "or If([status] = \"FAILURE\", 1, 0). Functions are listed in the README.")


class WorkbookChart(dg.Model):
    kind: Literal["bar", "line", "area", "pie"] = Field(default="bar", description="Chart type.")
    x: str = Field(description="Column on the x axis (a time column is bucketed by `bucket`).")
    bucket: Literal["hour", "day", "week", "month", "quarter", "year"] = Field(default="day", description="Period for a time x axis.")
    value: Optional[str] = Field(default=None, description="Column to aggregate. Unset: count rows.")
    agg: Literal["count", "count_distinct", "sum", "avg", "min", "max"] = Field(default="count", description="Aggregate of value.")
    group: Optional[str] = Field(default=None, description="Split into one series per value of this column (top 10).")


class WorkbookPivotValue(dg.Model):
    column: Optional[str] = Field(default=None, description="Column to aggregate (unset with agg count: count rows).")
    agg: Literal["count", "count_distinct", "sum", "avg", "min", "max"] = Field(default="count", description="Aggregate.")


class WorkbookPivot(dg.Model):
    rows: Optional[List[str]] = Field(default=None, description="Row levels (expand/collapse, with subtotals). A time column takes a "
                                                                "period: 'started_at:month' (default day).")
    columns: Optional[List[str]] = Field(default=None, description="Column levels: one column per value (or combination), "
                                                                   "the most frequent max_columns of them.")
    values: Optional[List[WorkbookPivotValue]] = Field(default=None, description="Values in each cell. Unset: count rows.")
    row_totals: bool = Field(default=True, description="A Total column on the right.")
    column_totals: bool = Field(default=True, description="A Total row at the bottom.")
    max_columns: int = Field(default=50, description="Most pivot columns (column values) shown.")


class WorkbookFormatRule(dg.Model):
    op: Optional[Literal[">", ">=", "<", "<=", "=", "!=", "between", "contains", "empty", "not_empty"]] = Field(
        default=None, description="A rule: color the cell when its value compares with value like this (between: value <= x <= value2).")
    value: Optional[Union[float, str]] = Field(default=None, description="Threshold (a number, or text for =, != and contains).")
    value2: Optional[float] = Field(default=None, description="between: the upper bound.")
    color: Optional[str] = Field(default=None, description="Rule: text color, good, bad, warn, muted or a hex like #b42318.")
    background: Optional[str] = Field(default=None, description="Rule: cell background, good, bad, warn, muted or a hex.")
    scale: Optional[List[str]] = Field(default=None, description="A color scale over the column's numbers, low to high: 2 or 3 colors "
                                                                "(hex, or white, good, bad, warn), e.g. [white, good].")
    bar: Optional[str] = Field(default=None, description="A data bar in each cell, sized by the value: accent, good, bad, warn or a hex.")


class WorkbookSql(dg.Model):
    query: Optional[str] = Field(default=None, description="The query SQL mode starts with (DuckDB SQL over the table data). Unset: a starter.")
    max_rows: int = Field(default=100_000, description="Most result rows kept for the grid.")


class WorkbookTable(dg.Model):
    name: str = Field(description="The table's name in joins and SQL mode: lowercase letters, digits and _ (e.g. teams).")
    upstream_asset_key: Union[str, List[str]] = Field(description="The asset with its rows (a DataFrame or list of dicts), written as table_<name>.parquet.")
    label: Optional[str] = Field(default=None, description="Its name in the join menu (defaults to name).")
    exclude: Optional[List[str]] = Field(default=None, description="Columns left out of its Parquet file.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)


class WorkbookJoin(dg.Model):
    table: str = Field(description="A table from tables.")
    on: Dict[str, str] = Field(description="Keys, {column of the rows (or an earlier join's table.column): column of the table}.")
    how: Literal["left", "inner"] = Field(default="left", description="left keeps every row; inner keeps rows with a match.")


class WorkbookView(dg.Model):
    @model_validator(mode="before")
    @classmethod
    def _one_sort_by(cls, data: Any) -> Any:
        return _unwrap_sort_by(data)

    name: str = Field(description="The view's name in the Views menu (unique).")
    description: Optional[str] = Field(default=None, description="One line under its name.")
    mode: Optional[Literal["grid", "pivot", "sql"]] = Field(default=None, description="grid, pivot (needs workbook.pivot) or sql (needs workbook.sql).")
    filters: Optional[Dict[str, Any]] = Field(default=None, description="{column: value or [values]} or {column: {min, max} | {from, to} "
                                                                       "(dates) | {contains: text}}.")
    columns: Optional[List[str]] = Field(default=None, description="Column order.")
    hidden: Optional[List[str]] = Field(default=None, description="Hidden columns.")
    labels: Optional[Dict[str, str]] = Field(default=None, description="Header labels, on top of workbook.labels.")
    formulas: Optional[List[WorkbookFormula]] = Field(default=None, description="Formula columns, added to workbook.formulas.")
    group_by: Optional[List[str]] = Field(default=None, description="Grouping levels.")
    summarize: Optional[Dict[str, Literal["count_distinct", "sum", "avg", "min", "max"]]] = Field(default=None, description="Group aggregates.")
    sort_by: Optional[SortColumn] = Field(default=None, description="Sort column.")
    sort: Literal["asc", "desc"] = Field(default="desc", description="Sort direction.")
    chart: Optional[WorkbookChart] = Field(default=None, description="The chart.")
    pivot: Optional[WorkbookPivot] = Field(default=None, description="The pivot layout (mode pivot).")
    query: Optional[str] = Field(default=None, description="The SQL query (mode sql).")
    joins: Optional[List[WorkbookJoin]] = Field(default=None, description="Joins, instead of workbook.joins.")
    formatting: Optional[Dict[str, List[WorkbookFormatRule]]] = Field(default=None, description="Conditional formatting, instead of workbook.formatting.")


class WorkbookConfig(dg.Model):
    @model_validator(mode="before")
    @classmethod
    def _one_sort_by(cls, data: Any) -> Any:
        return _unwrap_sort_by(data)

    columns: Optional[List[str]] = Field(default=None, description="Column order (others follow). All upstream columns are in the data "
                                                                 "unless listed in exclude.")
    exclude: Optional[List[str]] = Field(default=None, description="Upstream columns left out of data.parquet (long text, secrets).")
    hidden: Optional[List[str]] = Field(default=None, description="Columns hidden at first (viewers can show them).")
    labels: Optional[Dict[str, str]] = Field(default=None, description="Header labels, {column: label}.")
    formulas: Optional[List[WorkbookFormula]] = Field(default=None, description="Formula columns the workbook starts with; viewers add "
                                                                                "their own (kept in the URL).")
    group_by: Optional[List[str]] = Field(default=None, description="Group rows by these columns, in levels with subtotals. A time "
                                                                    "column takes a period: 'started_at:month' (default day).")
    summarize: Optional[Dict[str, Literal["count_distinct", "sum", "avg", "min", "max"]]] = Field(
        default=None, description="Grouped view: aggregate shown for a column, {column: sum}. Row counts always show.")
    sort_by: Optional[SortColumn] = Field(default=None, description="Column to sort rows by.")
    sort: Literal["asc", "desc"] = Field(default="desc", description="Sort direction.")
    chart: Optional[WorkbookChart] = Field(default=None, description="A chart above the table, from the same filtered rows.")
    links: Optional[Dict[str, str]] = Field(default=None, description="Make a column's cells links, {column: URL template}; {name} is that "
                                                                    "row's value of column name, URL-encoded. A template that is only "
                                                                    "{url} links to a column of full URLs as they are. http(s) only.")
    profile: bool = Field(default=True, description="Show a profile strip under the headers (histogram or top values, empty share); "
                                                    "viewers can toggle it.")
    pivot: Optional[WorkbookPivot] = Field(default=None, description="Turn on Pivot mode (rows x columns x values, totals, expand/collapse), "
                                                                     "starting from this layout; pivot: {} starts empty.")
    tables: Optional[List[WorkbookTable]] = Field(
        default=None, description="More tables, each from its own upstream asset and written as its own Parquet file: viewers join them to the "
                                  "rows (Join in the toolbar) and use the joined columns (table.column) in formulas, grouping and pivots; "
                                  "SQL mode queries them by name.")
    joins: Optional[List[WorkbookJoin]] = Field(default=None, description="Joins the page opens with (viewers change them).")
    sql: Optional[WorkbookSql] = Field(default=None, description="Turn on SQL mode: a DuckDB SQL editor over the workbook's tables, run in the "
                                                               "browser (read-only); the result fills the grid. sql: {} starts with a starter query.")
    mode: Literal["grid", "pivot", "sql"] = Field(default="grid", description="What the page opens in: grid, pivot (needs pivot) or sql (needs sql).")
    formatting: Optional[Dict[str, List[WorkbookFormatRule]]] = Field(
        default=None, description="Conditional formatting, {column: [rules]}: a rule (op, value, color/background), a color scale or a data "
                                  "bar. Turns on Conditional formatting… in each column's menu; formatting: {} starts with none.")
    views: Optional[List[WorkbookView]] = Field(
        default=None, description="Named views everyone sees in the Views menu, each a set of changes to the starting view (filters, "
                                  "grouping, pivot, query...); each has a shareable link.")
    saved_views: bool = Field(default=False, description="Let viewers save, rename, delete and share their own named views (kept in "
                                                         "their browser's localStorage; a view's link carries it whole).")
    max_rows: int = Field(default=5_000_000, description="Refuse more rows than this (the browser holds the data).")


class DashboardAsk(dg.Model):
    """An Ask box: a question in plain English becomes a tile. A serverless function next to the page asks Claude with the host's
    Anthropic key (never sent to the page) and checks the tile against the tile settings and the dashboard's columns."""
    anthropic_api_key_env_var: str = Field(default="ANTHROPIC_API_KEY", description="Env var ON THE HOST (Vercel / Netlify) holding "
                                           "the Anthropic key. A name, never the key.", json_schema_extra={"ui:widget": "env_var"})
    model: str = Field(default="claude-opus-5-5", description="Claude model that writes the tile.")
    effort: Literal["low", "medium", "high"] = Field(default="low", description="Claude effort: low answers fastest.")
    max_tokens: int = Field(default=4000, description="Longest reply, in tokens (a tile is a few hundred).")
    max_question_chars: int = Field(default=500, description="Longest question accepted.")
    placeholder: str = Field(default="Ask for a chart, e.g. revenue by region per month", description="Input placeholder.")
    max_duration_seconds: int = Field(default=60, description="Vercel maxDuration for api/dash_ask.")


class DashboardConfig(dg.Model):
    tiles: List[DashboardTile] = Field(description="The tiles, laid out left to right in a 4-column grid.")
    filters: Optional[List[DashboardFilter]] = Field(default=None, description="Filter bar: each applies to every tile.")
    workbook_url: Optional[str] = Field(
        default=None, description="A workbook page over the same rows (relative path or https URL): adds 'Open in workbook' to the filter "
                                  "bar and each tile, carrying the filters. Set for you inside site_type pages.")
    time_column: Optional[str] = Field(default=None, description="The dashboard's date column: adds a date-range filter (presets and "
                                                                 "custom) and is what clicking a time bucket narrows to.")
    default_range: Optional[str] = Field(default=None, description="Date range when the page opens, e.g. 30d, 12w, 6m, 1y (default: all).")
    cross_filter: bool = Field(default=True, description="Clicking a bar, slice or table row filters the other tiles by it.")
    editable: Optional[bool] = Field(default=None, description="An Edit button: viewers add, remove, resize, reorder and re-configure "
                                     "tiles in the browser. The layout is kept in the URL (share the link), and Export YAML copies "
                                     "the tiles block to commit back here.")
    drill: Optional[bool] = Field(default=None, description="Clicking a bar, slice, point or row opens a menu instead: filter by it, "
                                  "Show rows (a table of the rows behind it, downloadable, and Open in workbook when there is one) or "
                                  "Drill by another column (re-split the tile by it, with a breadcrumb back).")
    ask: Optional[DashboardAsk] = Field(default=None, description="An Ask box: a question in plain English (\"revenue by region per "
                                        "month\") becomes a tile, added in edit mode (turns editable on). Claude writes it through a "
                                        "serverless function next to the page (api/dash_ask.js for Vercel, netlify/functions/dash_ask.mjs "
                                        "for Netlify) with the host's Anthropic key; the key never reaches the page. Off when unset.")
    timezone: Optional[str] = Field(default=None, description="IANA timezone (UTC, America/New_York...) that day / hour / minute buckets, "
                                    "weekday and hour_of_day, and the times shown, follow. Timestamps without a zone are read as UTC. "
                                    "Unset: times with a zone are bucketed in UTC and zone-less date strings are passed to the browser "
                                    "as they are. Embedded rows only (not live).")
    currency: str = Field(default="USD", description="Currency for format: currency.")
    max_rows: int = Field(default=200000, description="Most rows written into the page; pre-aggregate upstream for more.")
    live: Optional[DashboardLive] = Field(default=None, description="Query Postgres (Neon, Supabase, RDS...) when the page opens, "
                                          "through a serverless function written next to it (api/dash.js for Vercel, "
                                          "netlify/functions/dash.mjs for Netlify), instead of embedding rows at build time.")


# ---------------------------------------------------------------------------- the component

class SitePage(dg.Model):
    path: str = Field(description="Folder of the page in the site: '' for the home page, or e.g. 'dashboard'.")
    label: str = Field(description="Its name in the header nav.")
    site_type: Literal["summary", "dashboard", "workbook", "directory", "map"] = Field(description="What the page is.")
    description: Optional[str] = Field(default=None, description="One line for the link cards on a summary page.")
    page_title: Optional[str] = Field(default=None, description="Heading (defaults to label; on the home page, to the site's page_title "
                                                               "when that is set).")
    intro: Optional[str] = Field(default=None, description="Intro text under the heading (markdown). Unset on the home page (path '', "
                                                          "else the first page): the site-level intro shows there.")
    summary: Optional[SummaryConfig] = Field(default=None, description="site_type summary.")
    dashboard: Optional[DashboardConfig] = Field(default=None, description="site_type dashboard.")
    workbook: Optional[WorkbookConfig] = Field(default=None, description="site_type workbook.")
    columns: Optional[Dict[str, str]] = Field(default=None, description="site_type directory / map: field mapping.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None, description="This page's own rows (an asset key), e.g. a second "
                                              "workbook over another table. Unset: the site's upstream_asset_key.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


# BEGIN brand files (inlined per component; keep copies identical, see tests/test_branding.py)
def _brand_context(component, context):
    """Where this step's branding is read: a branding that follows a Git repository keeps the newest copy it fetched, settings and
    files, in the project's `.local_defs_state` folder. Without one it is the copy in the project, as for every other branding."""
    import re
    from pathlib import Path
    from types import SimpleNamespace

    if not component.branding_key:
        return context
    here = Path(context.path)
    kept = Path(".local_defs_state") / re.sub(r"[^A-Za-z0-9._-]", "__", f"Branding_{component.branding_key}")
    for root in (here, *here.parents):
        try:
            name = (root / kept / "state").read_text(encoding="utf-8").strip()
        except OSError:
            continue
        at = root / kept / "copies" / name / "defs" / "branding"
        if name and (at / "defs.yaml").is_file():
            return SimpleNamespace(path=at, also=context.path)
        break
    return context


def _project_file(path, context):
    """A file named in the settings: as it is, or looked up from this component's folder upwards (so `branding/logo.png` is the
    one in the project's defs folder, wherever the project runs)."""
    import os
    from pathlib import Path

    if not path or "://" in str(path):
        return path
    full = Path(os.path.expanduser(str(path)))
    if full.is_absolute() or full.exists():
        return str(full.absolute())
    places = [p for at in (context.path, getattr(context, "also", None)) if at for p in (Path(at), *Path(at).parents)]
    return next((str(p / full) for p in places if (p / full).is_file()), str(path))
# END brand files


# BEGIN brand settings (inlined per component; keep copies identical, see tests/test_branding.py)
def _settle_brand(own, branded, context):
    """The component with its look settled. Its own logo, whichever way it is given, goes before the one from the branding. Files are
    found wherever the project runs; a logo from the branding that isn't there is left out, so it costs nobody their page or email."""
    import logging
    import os

    update = {"logo_path": _project_file(branded.logo_path, context)}
    if own.logo_path and not own.logo_url:
        update["logo_url"] = None
    elif branded.logo_url:
        update["logo_path"] = None
    elif not own.logo_path and update["logo_path"] and not os.path.isfile(update["logo_path"]):
        logging.getLogger(__name__).warning("The logo %s of the branding %r isn't there; going on without it.", update["logo_path"], own.branding_key)
        update["logo_path"] = None
    fields = type(own).model_fields
    if getattr(branded, "font_files", None):
        update["font_files"] = [_project_file(path, context) for path in branded.font_files]
    if own.branding_key and "chart_colors" in fields and not branded.chart_colors and branded.accent != fields["accent"].default:
        update["chart_colors"] = [branded.accent]  # the other colors are made from it
    return branded.model_copy(update=update)


def _logo_data_url(path):
    """A picture file as an address that travels inside the page, so nothing has to be online."""
    import base64
    import mimetypes
    import os

    if not path:
        return None
    if not os.path.isfile(path):
        raise ValueError(f"The logo {path!r} isn't there.")
    kind = mimetypes.guess_type(path)[0] or ""
    if not kind.startswith("image/"):
        raise ValueError(f"The logo {path!r} isn't a picture.")
    with open(path, "rb") as f:
        return f"data:{kind};base64,{base64.b64encode(f.read()).decode()}"
# END brand settings


# BEGIN brand colors (inlined per component; keep copies identical, see tests/test_branding.py)
def _hex6(value):
    """'#d43' / 'd44333' -> '#dd4433'-style six digits; None for anything else."""
    text = str(value or "").strip().lstrip("#").lower()
    if len(text) == 3:
        text = "".join(c * 2 for c in text)
    return "#" + text if len(text) == 6 and not text.strip("0123456789abcdef") else None


def _linear(color):
    parts = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
    return [p / 12.92 if p <= 0.04045 else ((p + 0.055) / 1.055) ** 2.4 for p in parts]


def _contrast(a, b):
    lums = sorted(0.2126 * r + 0.7152 * g + 0.0722 * b_ for r, g, b_ in (_linear(a), _linear(b)))
    return (lums[1] + 0.05) / (lums[0] + 0.05)


def _mix(a, b, share):
    """`share` of color a over color b."""
    return "#" + "".join(f"{round(int(a[i:i + 2], 16) * share + int(b[i:i + 2], 16) * (1 - share)):02x}" for i in (1, 3, 5))


def _text_on(fill):
    return "#ffffff" if _contrast("#ffffff", fill) >= 3 else "#0b0b0b"


def _readable(color, ground="#ffffff"):
    """The color as text on that ground: darkened (or lightened, on a dark one) until it is easy to read."""
    share, toward = 1.0, "#000000" if _contrast(ground, "#000000") > _contrast(ground, "#ffffff") else "#ffffff"
    while _contrast(_mix(color, toward, share), ground) < 4.5 and share > 0:
        share -= 0.05
    return _mix(color, toward, max(share, 0))


def _accent_words(accent, ground="#ffffff"):
    """The accent color for links and other words on that ground: as it is where it can be read, else a darker or lighter one."""
    color = _hex6(accent)
    return accent if not color or _contrast(color, ground) >= 2.7 else _readable(color, ground)


def _on_accent(accent):
    """The color of words on a button or band in the accent color."""
    color = _hex6(accent)
    return _text_on(color) if color else "#ffffff"
# END brand colors


# BEGIN brand palette (inlined per component; keep copies identical, see tests/test_branding.py)
# Machado et al. 2009, severity 1: how red-blind and green-blind readers see a (linear) color.
_COLOR_BLIND = (
    ((0.152286, 1.052583, -0.204868), (0.114503, 0.786281, 0.099216), (-0.003882, -0.048116, 1.051998)),
    ((0.367322, 0.860646, -0.227968), (0.280085, 0.672501, 0.047413), (-0.011820, 0.042940, 0.968881)),
)


def _apart(a, b):
    """How different two colors look (OKLab distance x100), for the reader who sees the least difference."""
    def lab(rgb):
        r, g, b_ = (max(0.0, v) for v in rgb)
        l, m, s = (v ** (1 / 3) for v in (
            0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b_,
            0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b_,
            0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b_))
        return (0.2104542553 * l + 0.7936177850 * m - 0.0040720468 * s,
                1.9779984951 * l - 2.4285922050 * m + 0.4505937099 * s,
                0.0259040371 * l + 0.0782717662 * m - 0.8086757660 * s)

    def gap(x, y):
        return 100 * sum((p - q) ** 2 for p, q in zip(lab(x), lab(y))) ** 0.5

    la, lb = _linear(a), _linear(b)
    seen = [gap(la, lb) * 8 / 15]  # full-color readers need about twice the distance before a pair reads as two colors
    for matrix in _COLOR_BLIND:
        seen.append(gap(*[[sum(w * v for w, v in zip(row, c)) for row in matrix] for c in (la, lb)]))
    return min(seen)


def _brand_palette(accent, chosen=None, count=8):
    """The brand's chart colors, in order. The chosen ones first, then lighter and darker ones of those. With only a main color, calm
    companions are made from it: the opposite on the color wheel, its neighbors and so on, each easy to tell from all before it,
    also for color-blind readers."""
    import colorsys

    palette = [c for c in map(_hex6, chosen or []) if c] or [_hex6(accent)]
    h, light, s = colorsys.rgb_to_hls(*(int(palette[0][i:i + 2], 16) / 255 for i in (1, 3, 5)))
    s = min(max(s * 0.8, 0.25), 0.5)
    companions = ["#" + "".join(f"{round(v * 255):02x}" for v in colorsys.hls_to_rgb((h + turn / 360) % 1, level, s))
                  for turn in (180, 40, -40, 140, -140, 90, -90, 0) for level in (0.36, 0.66, 0.5)]
    tones = [_mix(c, toward, share) for toward, share in (("#ffffff", 0.55), ("#000000", 0.6), ("#ffffff", 0.3)) for c in palette] if len(palette) > 1 else []
    for candidates, steps in ((tones, (8, 6)), (companions, (9, 8, 7, 6, 5, 4, 0))):
        while len(palette) < count:
            found = next((c for need in steps for c in candidates if c not in palette and min(_apart(c, p) for p in palette) >= need), None)
            if not found:
                break
            palette.append(found)
    return palette


def _brand_ramp(color):
    """Light to dark in one color, for heat maps."""
    return [_mix(color, "#ffffff", 0.12), _mix(color, "#ffffff", 0.5), color, _mix(color, "#000000", 0.5)]
# END brand palette


# BEGIN brand fonts (inlined per component; keep copies identical, see tests/test_branding.py)
def _font_facts(path):
    """(names, weight, italic, any weight) a font file says about itself. One that can't be read goes by its file name."""
    import os
    import struct

    file = os.path.basename(path).lower()
    try:
        with open(path, "rb") as f:
            data = f.read()
        tables = {data[i:i + 4]: struct.unpack(">I", data[i + 8:i + 12])[0] for i in range(12, 12 + 16 * struct.unpack(">H", data[4:6])[0], 16)}
        at, os2 = tables[b"name"], tables[b"OS/2"]
        count, strings = struct.unpack(">HH", data[at + 2:at + 6])
        names = []
        for i in range(count):
            system, _, _, kind, size, start = struct.unpack(">6H", data[at + 6 + 12 * i:at + 18 + 12 * i])
            if kind in (1, 16):
                names.append(data[at + strings + start:at + strings + start + size].decode("latin-1" if system == 1 else "utf-16-be", "ignore"))
        return names, struct.unpack(">H", data[os2 + 4:os2 + 6])[0], bool(struct.unpack(">H", data[os2 + 62:os2 + 64])[0] & 1), b"fvar" in tables
    except (OSError, KeyError, struct.error):
        return [], 700 if "bold" in file else 400, "italic" in file or "oblique" in file, False


def _brand_fonts(family, files):
    """The files that are this font's own, as (path, weight, italic, any weight)."""
    import logging
    import os

    def plain(name):
        return "".join(c for c in str(name or "").lower() if c.isalnum())

    wanted, found = plain(str(family or "").split(",")[0]), []
    for path in files or []:
        if not os.path.isfile(path):
            logging.getLogger(__name__).warning("The font file %s isn't there; going on without it.", path)
            continue
        names, *facts = _font_facts(path)
        if any(plain(n).startswith(wanted) for n in (os.path.basename(path), *names)):
            found.append((path, *facts))
        else:
            logging.getLogger(__name__).warning("The font file %s is for %s, not for %s, so it isn't used.", path, names[0] if names else "another font", family)
    return found


def _font_stack(family):
    """'DejaVu Serif' -> "DejaVu Serif, serif": a reader who doesn't have the font gets one of the same kind."""
    import re

    names = [n.strip() for n in str(family or "").split(",") if n.strip()]
    if not names:
        return None
    generic = ("serif", "sans-serif", "monospace", "cursive", "fantasy", "system-ui", "inherit")
    if names[-1].lower() not in generic and "(" not in names[-1]:
        first = names[0].lower()
        names.append("monospace" if re.search("mono|courier|code|consol", first) else "serif" if "sans" not in first and re.search(
            "serif|times|georgia|garamond|palatino|baskerville|playfair|merriweather|lora|cambria|didot|bodoni|caslon|slab", first) else "sans-serif")
    return ", ".join(n if re.fullmatch(r"[A-Za-z-]+( [A-Za-z-]+)*", n) or n[0] in "'\"" or "(" in n else "'" + n + "'" for n in names)


def _font_face(family, files):
    """Styles that carry the font's own files, so visitors see it without having it."""
    import base64
    import os

    name = str(family or "").split(",")[0].strip().strip("'\"")
    kinds = {".woff2": "woff2", ".woff": "woff", ".otf": "otf"}
    out = []
    for path, weight, italic, any_weight in _brand_fonts(family, files) if name else []:
        kind = kinds.get(os.path.splitext(path)[1].lower(), "ttf")
        with open(path, "rb") as f:
            data = base64.b64encode(f.read()).decode()
        out.append(f"@font-face{{font-family:'{name}';font-weight:{'100 900' if any_weight else weight};font-style:{'italic' if italic else 'normal'};"
                   f"font-display:swap;src:url(data:font/{kind};base64,{data})}}")
    return "\n".join(out)
# END brand fonts


class StaticSiteComponent(dg.Component, dg.Model, dg.Resolvable):
    """Build a static website (blog, directory, landing page, changelog or map) from data with a fixed, styled template."""

    asset_name: str = Field(description="Name of the asset this component creates.")
    site_type: Literal["blog", "directory", "landing", "changelog", "map", "chat", "dashboard", "workbook", "summary", "pages", "tool", "hitl"] = Field(
        description="blog (posts + RSS), directory (searchable cards), landing (hero, features, form), changelog (releases + RSS), "
                    "map (Leaflet), chat (a chat page whose api/ask function launches a Dagster run per question; host on Vercel), "
                    "tool (a form -- uploads, URLs, choices, credentials -- whose submit starts one Dagster run, e.g. a skill_run asset, "
                    "then shows its progress and report and offers its result as a download; host on Vercel), hitl (a review queue for "
                    "human-in-the-loop requests filed by hitl_site_gate: approve, reject, answer or edit, with an audit trail; host on Vercel), "
                    "dashboard (tiles, a filter bar and cross-filtering over the upstream rows, all in the browser) or workbook "
                    "(a Sigma-style spreadsheet over the rows: formula columns, grouping with subtotals, filters, a chart; SQL runs in "
                    "the browser with DuckDB over data.parquet), summary (headline numbers with their change since the last period, "
                    "sparklines, ranked lists and a written summary) or pages (several of these as one linked site: see pages).")
    output_dir: str = Field(description="Folder to write the site into (index.html, pages, feed.xml, sitemap.xml, data.json).")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None, description="DataFrame (or list of dicts) with one row per post / item / change / point.")
    content_asset_key: Optional[str] = Field(
        default=None, description="Document asset (dict / JSON / agentic_pipeline op: extract): landing page content, posts, entries, "
                                  "points, or intro text. Shapes are in the README.")
    chat: Optional[ChatConfig] = Field(default=None, description="site_type chat: the Dagster run each question launches.")
    tool: Optional[ToolConfig] = Field(default=None, description="site_type tool: the form and the Dagster asset each submit runs.")
    hitl: Optional[HitlConfig] = Field(default=None, description="site_type hitl: the store hitl_site_gate files requests into, and who may decide.")
    dashboard: Optional[DashboardConfig] = Field(default=None, description="site_type dashboard: tiles, filters and the time column.")
    workbook: Optional[WorkbookConfig] = Field(default=None, description="site_type workbook: starting columns, formulas, grouping and chart. Needs pyarrow (not installed by dagster-community-components): uv add pyarrow.")
    summary: Optional[SummaryConfig] = Field(default=None, description="site_type summary: the period, headline metrics and ranked lists.")
    pages: Optional[List[SitePage]] = Field(
        default=None, description="site_type pages: several pages over the same rows as one site, each in its own folder, with a header "
                                  "nav between them; a dashboard links into the workbook. Only what you list is built.")
    columns: Optional[Dict[str, str]] = Field(
        default=None, description="Map page fields to your column names, e.g. {title: name, image: photo_url, lat: latitude}. "
                                  "Fields: title, subtitle, summary, body, image, url, date, author, tags, badge, score, slug, lat, lon, color, version, type, text.")
    site_title: str = Field(default="My site", description="Site name in the header and browser tab.")
    tagline: Optional[str] = Field(default=None, description="Small line above page titles.")
    page_title: Optional[str] = Field(default=None, description="Heading of the main page (defaults to the site title). site_type "
                                                               "pages: the home page's heading when its page sets none.")
    intro: Optional[str] = Field(default=None, description="Intro text under the heading (markdown; the document's intro wins). "
                                                          "site_type pages: shown on the home page (path '', else the first page) "
                                                          "when that page sets no intro of its own.")
    nav: Optional[List[NavLink]] = Field(default=None, description="Header links: [{label, href}].")
    footer: Optional[str] = Field(default=None, description="Footer text (markdown links allowed).")
    logo_url: Optional[str] = Field(default=None, description="Logo image URL shown next to the site title.")
    logo_path: Optional[str] = Field(default=None, description="Picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the page, so it doesn't have to be online. logo_url goes first.")
    company_name: Optional[str] = Field(default=None, description="Your company's name. Where the site title says the same, the logo stands alone at the top.")
    branding_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent, chart_colors, logo_url, logo_path, font_family, font_files, company_name, footer.",
    )
    base_url: Optional[str] = Field(
        default=None, description="Public URL of the site, e.g. https://acme.github.io/news/ -- used for absolute links in feed.xml and sitemap.xml.")
    noun: Optional[str] = Field(default=None, description="directory: what the items are, e.g. 'camps' ('Search 42 camps…').")
    # A list of columns; one column alone (sort_by: score) is accepted too: _one_column_lists wraps it.
    filters: Optional[Union[str, List[str]]] = Field(default=None, description="directory: columns to offer as filter chips, e.g. [category, city].")
    sort_by: Optional[Union[str, List[str]]] = Field(default=None, description="directory: columns offered in the sort menu (numbers sort high to "
                                                                              "low); one column alone (sort_by: score) works too.")
    fields: Optional[Union[str, List[str]]] = Field(default=None, description="directory/map: extra columns shown on each card as label/value.")
    rank_by: Optional[str] = Field(default=None, description="directory: rank items by this column, highest first, and show #1, #2 ... (leaderboards).")
    detail_pages: bool = Field(default=False, description="directory: write a page per item (items/<slug>.html) and link cards to it.")
    max_items: int = Field(default=500, description="Most rows / posts / points rendered.")
    keep_posts: bool = Field(
        default=True, description="blog: remember posts across runs in output_dir/posts.json, so a weekly post builds up an archive. "
                                  "Keep output_dir on persistent storage for this.")
    theme: Literal["light", "dark", "auto"] = Field(default="light", description="Color theme; auto follows each visitor's system setting.")
    theme_toggle: bool = Field(default=False, description="Add a light/dark switch to the header (choice saved per browser).")
    accent: str = Field(default="#4f46e5", description="Accent color (CSS hex).")
    chart_colors: Optional[List[str]] = Field(default=None, description="Colors for charts, in order, such as ['#4136d1', '#f2a600']. Empty: the built-in ones, or the branding's.")
    colors: Optional[Dict[str, str]] = Field(default=None, description="Override colors: accent, bg, surface, card, border, text, muted.")
    font_family: Optional[str] = Field(default=None, description="CSS font-family, e.g. 'Georgia, serif'.")
    font_files: Optional[List[str]] = Field(default=None, description="The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so visitors see it without having it.")
    custom_css: Optional[str] = Field(default=None, description="Extra CSS appended to the built-in styles.")
    template_url: Optional[str] = Field(
        default=None, description="Fetch the template from this https URL every run (e.g. a raw GitHub link to your copy of template.html.j2).")
    template_token_env_var: Optional[str] = Field(
        default=None, description="template_url in a private repo: env var with a token sent as a Bearer header.",
        json_schema_extra={"ui:widget": "env_var"})
    timezone: str = Field(default="UTC", description="IANA timezone for the 'Updated' stamp.")
    hosting_resource_key: Optional[str] = Field(default=None, description="site_type tool or chat: the shared site hosting connection (site_hosting_resource) with the "
                                                                          "Dagster+ address and token name, so each page doesn't repeat them. The page's own settings win.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="before")
    @classmethod
    def _one_column_lists(cls, data):
        """directory filters / sort_by / fields are lists of columns; a single column name (sort_by: score) means [score]."""
        if isinstance(data, dict):
            for k in ("filters", "sort_by", "fields"):
                if isinstance(data.get(k), str):
                    data = {**data, k: [data[k]]}
        return data

    @model_validator(mode="after")
    def _check(self):
        if self.site_type == "chat":
            ch = self.chat
            if not ch:
                raise ValueError("site_type chat needs a chat block (backend dagster: graphql_url, location_name, asset_key; "
                                 "backend direct: direct.table)")
            if ch.show_embed_link and not ch.embed_allowed_origins:
                raise ValueError("chat.show_embed_link needs chat.embed_allowed_origins (the sites the snippets may go on)")
            for o in ch.embed_allowed_origins or []:
                if o != "*" and not re.match(r"^(https://[a-z0-9.-]+|http://(localhost|127\.0\.0\.1))(:\d{1,5})?$", o):
                    raise ValueError(f"chat.embed_allowed_origins: {o!r} must be an origin like https://docs.example.com "
                                     "(scheme and host, no path or trailing slash; http only for localhost) or '*'")
            if ch.backend == "direct":
                if not ch.direct:
                    raise ValueError("chat backend direct needs chat.direct (table, ...)")
                if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", ch.direct.table):
                    raise ValueError("chat.direct.table must be table or schema.table (letters, digits, underscore)")
                rc = ch.direct.receipts
                if rc and not (re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", rc.schema_name) and re.match(r"^[A-Za-z0-9_]*$", rc.table_prefix)):
                    raise ValueError("chat.direct.receipts schema / table_prefix may contain only letters, digits and underscore")
                for kb in ch.direct.knowledge_bases or []:
                    if not re.match(r"^[a-z][a-z0-9_]{0,30}$", kb.name):
                        raise ValueError("chat.direct.knowledge_bases name must be lowercase letters, digits and underscore")
                    if not all(re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", t.strip()) for t in kb.table.split(",")):
                        raise ValueError("chat.direct.knowledge_bases table must be table or schema.table")
                if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", ch.direct.usage_table):
                    raise ValueError("chat.direct.usage_table must be table or schema.table (letters, digits, underscore)")
                for lim in ("daily_questions_per_person", "daily_questions_total"):
                    if getattr(ch.direct, lim) is not None and getattr(ch.direct, lim) < 1:
                        raise ValueError(f"chat.direct.{lim} must be at least 1 (leave it out for no limit)")
                if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", ch.direct.share_table):
                    raise ValueError("chat.direct.share_table must be table or schema.table (letters, digits, underscore)")
                dp = ch.direct.dagster_plus
                if dp and not dp.url.startswith("https://"):
                    raise ValueError("chat.direct.dagster_plus.url must be https://")
                names = ["dagster_plus"] if dp else []
                for srv in ch.direct.mcp_servers or []:
                    if not re.match(r"^[a-z][a-z0-9_]{0,30}$", srv.name):
                        raise ValueError("chat.direct.mcp_servers name must be lowercase letters, digits and underscore (max 31)")
                    if srv.name in names:
                        raise ValueError(f"chat.direct.mcp_servers name {srv.name!r} is used twice (dagster_plus counts)")
                    names.append(srv.name)
                    if not srv.url.startswith("https://"):
                        raise ValueError(f"chat.direct.mcp_servers {srv.name}: url must be https://")
                    for hk, hv in (srv.headers or {}).items():
                        if re.search(r"(?i)^(authorization|.*token.*|.*key.*|.*secret.*)$", hk) and "${" not in hv:
                            raise ValueError(f"chat.direct.mcp_servers {srv.name}: header {hk} looks secret; use ${{ENV_VAR}} "
                                             f"so the value stays out of the page's config")
            else:
                if not (ch.asset_key and (self.hosting_resource_key or (ch.graphql_url and ch.location_name))):
                    raise ValueError("chat backend dagster needs graphql_url, location_name and asset_key")
                if ch.graphql_url and not re.match(r"^https?://", ch.graphql_url):
                    raise ValueError("chat.graphql_url must be an http(s) URL")
        elif self.site_type == "tool":
            tl = self.tool
            if not tl:
                raise ValueError("site_type tool needs a tool block (fields, graphql_url, location_name, asset_key)")
            if not (tl.graphql_url and tl.location_name) and not self.hosting_resource_key:
                raise ValueError("site_type tool needs tool.graphql_url and tool.location_name, or a shared hosting_resource_key")
            if tl.graphql_url and not re.match(r"^https?://", tl.graphql_url):
                raise ValueError("tool.graphql_url must be an http(s) URL")
            seen = set()
            for f in tl.fields:
                if not re.match(r"^[A-Za-z_][A-Za-z0-9_]{0,40}$", f.name):
                    raise ValueError(f"tool.fields: {f.name!r} must be letters, digits and underscore")
                if f.name in seen:
                    raise ValueError(f"tool.fields: {f.name!r} is used twice")
                seen.add(f.name)
                if f.type == "select" and not f.options:
                    raise ValueError(f"tool.fields: select {f.name!r} needs options")
                if tl.fields_as == "run_config" and f.type in ("file", "secret"):
                    raise ValueError(f"tool.fields: {f.name!r} is a {f.type} field, which fields_as run_config can't take: run config is readable in Dagster")
                if f.type == "date" and f.default and not re.match(r"^(\d{4}-\d{2}-\d{2}|today\s*([+-]\s*\d+)?)$", f.default):
                    raise ValueError(f"tool.fields: {f.name!r} starts on {f.default!r}; use YYYY-MM-DD, today, today-30 or today+7")
            by_name = {f.name: f for f in tl.fields}
            for f in tl.fields:
                for other, values in (f.show_when or {}).items():
                    o = by_name.get(other)
                    if o is None or other == f.name or o.type not in ("select", "checkbox"):
                        raise ValueError(f"tool.fields: {f.name!r} show_when names {other!r}, which must be another select or checkbox field")
                    allowed = {str(x).partition("|")[0] for x in o.options or []} if o.type == "select" else {"true", "false"}
                    bad = [v for v in values if str(v) not in allowed]
                    if not values or bad:
                        raise ValueError(f"tool.fields: {f.name!r} show_when {other}: {bad or 'no values'} not among {sorted(allowed)}")
                if f.show_when and f.type in ("file", "url"):
                    raise ValueError(f"tool.fields: {f.name!r}: a file or url field is the run's input and is always shown")
            if sum(1 for f in tl.fields if f.type == "file") > 1 or sum(1 for f in tl.fields if f.type == "url") > 1:
                raise ValueError("tool.fields: at most one file field and one url field (they are the run's input)")
            if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", tl.usage_table):
                raise ValueError("tool.usage_table must be table or schema.table (letters, digits, underscore)")
            if not re.match(r"^[a-z0-9][a-z0-9_-]{0,40}$", tl.blob_prefix):
                raise ValueError("tool.blob_prefix must be lowercase letters, digits, - and _")
            if bool(tl.route_field) != bool(tl.asset_routes):
                raise ValueError("tool.route_field and tool.asset_routes go together")
            if tl.route_field:
                rf = next((f for f in tl.fields if f.name == tl.route_field), None)
                if not rf or rf.type != "select":
                    raise ValueError(f"tool.route_field {tl.route_field!r} must name a select field")
                opts = {str(o).partition("|")[0] for o in rf.options or []}
                bad = sorted(set(tl.asset_routes) - opts)
                if bad:
                    raise ValueError(f"tool.asset_routes: {bad} are not options of {tl.route_field!r}")
        elif self.site_type == "hitl":
            hl = self.hitl
            if hl is None:
                self.hitl = hl = HitlConfig()
            for t in (hl.requests_table, hl.events_table):
                if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", t):
                    raise ValueError(f"hitl table {t!r} must be table or schema.table (letters, digits, underscore)")
            if re.match(r"^(postgres|postgresql|sqlite)", hl.db_url_env_var):
                raise ValueError("hitl.db_url_env_var must be an env var NAME like HITL_DATABASE_URL, not the URL itself")
            if not 5 <= hl.refresh_seconds <= 3600:
                raise ValueError("hitl.refresh_seconds is 5 to 3600")
        elif self.site_type == "pages":
            if not self.pages:
                raise ValueError("site_type pages needs a pages list")
            paths = [pg.path.strip("/") for pg in self.pages]
            if len(set(paths)) != len(paths):
                raise ValueError("pages: paths must be unique")
            for pth in paths:
                if pth and not re.match(r"^[a-z0-9][a-z0-9_-]*(/[a-z0-9][a-z0-9_-]*)*$", pth):
                    raise ValueError(f"pages: path {pth!r} must be lowercase letters, digits, - and _ (folders with /)")
            for pg in self.pages:
                if pg.dashboard and pg.dashboard.ask and pg.path.strip("/"):
                    raise ValueError(f"pages: dashboard.ask on page {pg.path!r}: its function goes in api/ at the site root, so put the "
                                     "dashboard with ask on the home page (path '')")
            self._page_components()  # each page validates as its own site
        elif self.site_type == "summary":
            if not self.upstream_asset_key:
                raise ValueError("site_type summary needs upstream_asset_key")
            if not self.summary or not self.summary.metrics:
                raise ValueError("site_type summary needs a summary block with metrics")
        elif self.site_type == "workbook":
            if not self.upstream_asset_key:
                raise ValueError("site_type workbook needs upstream_asset_key (the rows it opens)")
            wb = self.workbook or WorkbookConfig()
            names = [f.name for f in wb.formulas or []]
            if len(set(names)) != len(names):
                raise ValueError("workbook.formulas: names must be unique")
            for lc, tpl in (wb.links or {}).items():
                if not (re.match(r"^https?://", str(tpl)) or re.fullmatch(r"\{[^{}]+\}", str(tpl))):
                    raise ValueError(f"workbook.links.{lc} must be an http(s) URL template, or {{column}} for a column of URLs")
            if wb.mode == "pivot" and wb.pivot is None:
                raise ValueError("workbook.mode pivot needs a workbook.pivot block (pivot: {} starts empty)")
            if wb.mode == "sql" and wb.sql is None:
                raise ValueError("workbook.mode sql needs a workbook.sql block (sql: {} starts with a starter query)")
            tnames = [t.name for t in wb.tables or []]
            reserved = {"data", "base", "d", "wbsql", "wbsrc", "wbview", "workbook"}
            for tn in tnames:
                if not re.fullmatch(r"[a-z_][a-z0-9_]*", tn) or tn in reserved:
                    raise ValueError(f"workbook.tables: name {tn!r} must be lowercase letters, digits and _, and not one of {sorted(reserved)}")
            if len(set(tnames)) != len(tnames):
                raise ValueError("workbook.tables: names must be unique")
            for jn in wb.joins or []:
                if jn.table not in tnames:
                    raise ValueError(f"workbook.joins: table {jn.table!r} isn't in workbook.tables ({tnames})")
                if not jn.on:
                    raise ValueError(f"workbook.joins: the join to {jn.table} needs on: {{column: table column}}")
            vnames = [v.name.strip() for v in wb.views or []]
            if any(not n for n in vnames) or len(set(vnames)) != len(vnames):
                raise ValueError("workbook.views: each view needs a name, and names must be unique")
            for v in wb.views or []:
                if v.mode == "pivot" and wb.pivot is None:
                    raise ValueError(f"workbook.views {v.name!r}: mode pivot needs workbook.pivot")
                if (v.mode == "sql" or v.query) and wb.sql is None:
                    raise ValueError(f"workbook.views {v.name!r}: a query needs workbook.sql")
                if v.pivot is not None and wb.pivot is None:
                    raise ValueError(f"workbook.views {v.name!r}: pivot needs workbook.pivot")
                for jn in v.joins or []:
                    if jn.table not in tnames:
                        raise ValueError(f"workbook.views {v.name!r}: join table {jn.table!r} isn't in workbook.tables ({tnames})")
            if wb.sql and wb.sql.max_rows < 1:
                raise ValueError("workbook.sql.max_rows must be at least 1")
            for fc, rules in (wb.formatting or {}).items():
                for r in rules:
                    kinds = [k for k in ("op", "scale", "bar") if getattr(r, k) is not None]
                    if len(kinds) != 1:
                        raise ValueError(f"workbook.formatting.{fc}: each rule is one of op (with color or background), scale or bar")
                    if r.op and not (r.color or r.background):
                        raise ValueError(f"workbook.formatting.{fc}: rule {r.op} needs a color or background")
                    if r.op and r.op not in ("empty", "not_empty") and r.value is None:
                        raise ValueError(f"workbook.formatting.{fc}: rule {r.op} needs a value")
                    if r.op == "between" and r.value2 is None:
                        raise ValueError(f"workbook.formatting.{fc}: between needs value2")
                    if r.scale is not None and len(r.scale) not in (2, 3):
                        raise ValueError(f"workbook.formatting.{fc}: scale is 2 or 3 colors")
                    for c in [r.color, r.background, r.bar] + list(r.scale or []):
                        if c and not re.fullmatch(r"good|bad|warn|muted|white|accent|#[0-9a-fA-F]{3}|#[0-9a-fA-F]{6}", c):
                            raise ValueError(f"workbook.formatting.{fc}: color {c!r} is good, bad, warn, muted, white, accent or a hex like #b42318")
            if wb.pivot and not 1 <= wb.pivot.max_columns <= 500:
                raise ValueError("workbook.pivot.max_columns must be 1-500")
            for v in (wb.pivot.values or []) if wb.pivot else []:
                if v.agg != "count" and not v.column:
                    raise ValueError(f"workbook.pivot.values: agg {v.agg} needs a column")
        elif self.site_type == "dashboard":
            db = self.dashboard
            if not db or not db.tiles:
                raise ValueError("site_type dashboard needs a dashboard block with tiles")
            if db.workbook_url and not (re.match(r"^https?://", db.workbook_url) or not re.match(r"^[a-z][a-z0-9+.-]*:", db.workbook_url, re.I)):
                raise ValueError("dashboard.workbook_url must be a relative path or an http(s) URL")
            lv = db.live
            if not self.upstream_asset_key and not lv:
                raise ValueError("site_type dashboard needs upstream_asset_key (rows embedded at build time) or dashboard.live (queried when the page opens)")
            if lv:
                if bool(lv.table) == bool(lv.query):
                    raise ValueError("dashboard.live needs exactly one of table or query")
                if lv.table and not re.match(r"^[A-Za-z_][A-Za-z0-9_$-]*(\.[A-Za-z_][A-Za-z0-9_$]*){0,2}$", lv.table):
                    raise ValueError("dashboard.live.table must be a plain name like runs, analytics.runs or project.dataset.table")
                block = getattr(lv, lv.dialect, None) if lv.dialect != "postgres" else None
                if lv.dialect != "postgres" and block is None:
                    raise ValueError(f"dashboard.live.dialect {lv.dialect} needs a dashboard.live.{lv.dialect} block (connection settings)")
                for f, v in (block.model_dump() if block else {}).items():
                    if f.endswith("_env_var") and v and not _ENV_NAME.match(v):
                        raise ValueError(f"dashboard.live.{lv.dialect}.{f} must be an env var NAME, not the secret itself")
                if lv.dialect == "clickhouse" and not lv.clickhouse.url.startswith("https://") and "localhost" not in lv.clickhouse.url:
                    raise ValueError("dashboard.live.clickhouse.url must be https:// (the password travels with every query)")
                if lv.dialect == "databricks" and bool(lv.databricks.client_id_env_var) != bool(lv.databricks.client_secret_env_var):
                    raise ValueError("dashboard.live.databricks: set both client_id_env_var and client_secret_env_var, or neither")
                if lv.query and (";" in lv.query or not re.match(r"^\s*(select|with)\b", lv.query, re.I)):
                    raise ValueError("dashboard.live.query must be a single SELECT (or WITH ... SELECT) with no semicolons")
                if not _ENV_NAME.match(lv.db_url_env_var):
                    raise ValueError("dashboard.live.db_url_env_var must be an env var NAME like DASHBOARD_DATABASE_URL, not the URL itself")
                if not 1 <= lv.max_rows <= 500000 or lv.refresh_seconds < 0 or lv.cache_seconds < 0 or not 1 <= lv.statement_timeout_seconds <= 300:
                    raise ValueError("dashboard.live: max_rows 1-500000, refresh_seconds and cache_seconds >= 0, statement_timeout_seconds 1-300")
                if lv.refresh_seconds and lv.refresh_seconds < 10:
                    raise ValueError("dashboard.live.refresh_seconds must be 0 or at least 10")
            ak = db.ask
            if ak:
                if not _ENV_NAME.match(ak.anthropic_api_key_env_var):
                    raise ValueError("dashboard.ask.anthropic_api_key_env_var must be an env var NAME like ANTHROPIC_API_KEY, not the key itself")
                if db.editable is False:
                    raise ValueError("dashboard.ask adds tiles in edit mode: leave editable unset (or true)")
                if not (256 <= ak.max_tokens <= 32000 and 20 <= ak.max_question_chars <= 4000 and 10 <= ak.max_duration_seconds <= 900):
                    raise ValueError("dashboard.ask: max_tokens 256-32000, max_question_chars 20-4000, max_duration_seconds 10-900")
            fcols = [f.column for f in db.filters or []]
            for f in db.filters or []:
                bad = [c for c in f.depends_on or [] if c == f.column or (c not in fcols and c != db.time_column)]
                if bad:
                    raise ValueError(f"dashboard filter {f.column!r}: depends_on {bad} must name other filters' columns or the time_column")
            if db.default_range and not re.match(r"^\d+[dwmy]$", db.default_range):
                raise ValueError("dashboard.default_range must look like 30d, 12w, 6m or 1y")
            if db.timezone:
                if db.live:
                    raise ValueError("dashboard.timezone works on rows embedded at build time; with live, convert times in live.query")
                try:
                    from zoneinfo import ZoneInfo
                    ZoneInfo(db.timezone)
                except Exception:
                    raise ValueError(f"dashboard.timezone {db.timezone!r} isn't an IANA timezone like UTC or America/New_York") from None
            for t in db.tiles:
                if not 1 <= t.width <= 4:
                    raise ValueError(f"dashboard tile {t.title!r}: width is in quarters of the page, 1-4")
                _check_where(t.where, f"dashboard tile {t.title!r}")
                need = {"scatter": ("x", "y"), "bubble": ("x", "y", "size"), "heatmap": ("x", "y"), "graph": ("source", "target"),
                        "chord": ("source", "target"), "rose": ("x",), "polar": ("x",), "windrose": ("x",), "gantt": ("x", "end", "y"),
                        "fan": ("x", "value"), "box": ("value",), "violin": ("value",), "stream": ("group",), "waterfall": ("x",),
                        "funnel": ("x",), "waffle": ("x",), "marimekko": ("x", "group"), "arc": ("source", "target"),
                        "org": ("item", "parent")}.get(t.kind, ())
                if t.kind in ("text", "markdown"):
                    need = ("text",)
                gone = [f for f in need if not getattr(t, f)]
                if gone:
                    raise ValueError(f"dashboard tile {t.title!r}: kind {t.kind} needs {', '.join(gone)}")
                if t.compare is not None:
                    if t.kind not in ("number", "line", "bar", "area"):
                        raise ValueError(f"dashboard tile {t.title!r}: compare works on number, line, bar and area tiles")
                    if not re.fullmatch(r"previous_period|\d+[dwmy]", t.compare):
                        raise ValueError(f"dashboard tile {t.title!r}: compare is previous_period or an offset like 7d, 4w, 1m, 1y")
                    if not db.time_column:
                        raise ValueError(f"dashboard tile {t.title!r}: compare needs dashboard.time_column")
                    if t.kind != "number" and t.x != db.time_column:
                        raise ValueError(f"dashboard tile {t.title!r}: compare on a chart needs x: {db.time_column} (the time_column)")
                if t.top_n is not None and not 1 <= t.top_n <= 100:
                    raise ValueError(f"dashboard tile {t.title!r}: top_n is 1-100")
                for r in t.format_rules or []:
                    for f in ("color", "background"):
                        v = getattr(r, f)
                        if v and not re.fullmatch(r"good|bad|warn|muted|#[0-9a-fA-F]{3,8}", v):
                            raise ValueError(f"dashboard tile {t.title!r}: format_rules {f} is good, bad, warn, muted or a hex like #b42318")
                    if r.op == "between" and r.value2 is None:
                        raise ValueError(f"dashboard tile {t.title!r}: format_rules op between needs value2")
                    if r.op not in ("=", "!=") and not isinstance(r.value, (int, float)):
                        raise ValueError(f"dashboard tile {t.title!r}: format_rules op {r.op} needs a numeric value")
                for lc, tpl in (t.links or {}).items():
                    if not (re.match(r"^https?://", str(tpl)) or re.fullmatch(r"\{[^{}]+\}", str(tpl))):
                        raise ValueError(f"dashboard tile {t.title!r}: links.{lc} must be an http(s) URL template, or {{column}} for a column of URLs")
                    if t.x and any(k != t.x for k in re.findall(r"\{([^{}]+)\}", tpl)):
                        raise ValueError(f"dashboard tile {t.title!r}: links.{lc} can only use {{{t.x}}} on a grouped table (x is set)")
                if t.kind == "map":
                    if (t.map_style == "choropleth" or (t.region and not t.lat)) and not t.region:
                        raise ValueError(f"dashboard tile {t.title!r}: a choropleth map needs region")
                    if t.map_style not in ("choropleth", "flows") and not t.region and not (t.lat and t.lon):
                        raise ValueError(f"dashboard tile {t.title!r}: kind map needs lat and lon (or region for shaded regions)")
                    if t.geojson and t.geojson not in ("world", "us_states") and not t.geojson.startswith("https://"):
                        raise ValueError(f"dashboard tile {t.title!r}: geojson is world, us_states or an https:// URL")
                if t.kind == "sankey" and len(t.path or []) < 2 and not (t.source and t.target):
                    raise ValueError(f"dashboard tile {t.title!r}: kind sankey needs path (two or more columns) or source and target")
                if t.kind in ("tree", "treemap", "sunburst") and not t.path:
                    raise ValueError(f"dashboard tile {t.title!r}: kind {t.kind} needs path (the levels)")
                if t.kind == "radar" and not (t.x or t.columns):
                    raise ValueError(f"dashboard tile {t.title!r}: kind radar needs x (the spokes) or columns (numeric spokes)")
                if t.kind == "venn" and not (2 <= len(t.sets or []) <= 3 or (t.x and t.item)):
                    raise ValueError(f"dashboard tile {t.title!r}: kind venn needs 2-3 sets columns, or x (set name) and item")
                if t.kind == "fan" and bool(t.lower) != bool(t.upper):
                    raise ValueError(f"dashboard tile {t.title!r}: fan needs both lower and upper, or neither")
                if t.kind in ("histogram", "density") and not (t.value or t.x):
                    raise ValueError(f"dashboard tile {t.title!r}: kind {t.kind} needs value (the numeric column)")
                if t.kind == "candlestick" and not (t.value or all([t.open, t.high, t.low, t.close])):
                    raise ValueError(f"dashboard tile {t.title!r}: candlestick needs value, or open, high, low and close")
                if t.kind == "parallel" and len(t.columns or []) < 2:
                    raise ValueError(f"dashboard tile {t.title!r}: parallel needs two or more columns (the axes)")
                if t.kind == "map" and t.map_style == "flows" and not (t.lat and t.lon and t.lat2 and t.lon2):
                    raise ValueError(f"dashboard tile {t.title!r}: a flow map needs lat, lon, lat2 and lon2")
                if t.kind == "pivot" and not (t.rows or t.cols):
                    raise ValueError(f"dashboard tile {t.title!r}: kind pivot needs rows and/or cols")
        elif not (self.upstream_asset_key or self.content_asset_key):
            raise ValueError("set upstream_asset_key (rows) and/or content_asset_key (document)")
        if self.template_url and not self.template_url.startswith("https://"):
            raise ValueError("template_url must be an https:// URL")
        bad = sorted(set(self.colors or {}) - set(COLOR_KEYS))
        if bad:
            raise ValueError(f"unknown colors {bad}; use {list(COLOR_KEYS)}")
        bad = sorted(set(self.columns or {}) - set(DEFAULT_COLUMNS))
        if bad:
            raise ValueError(f"unknown columns keys {bad}; use {list(DEFAULT_COLUMNS)}")
        for name in ("font_family", "custom_css"):
            if "<" in (getattr(self, name) or ""):
                raise ValueError(f"{name} can't contain '<'")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Static Site", editable=True)

    # -- data shaping ---------------------------------------------------------------------------------------------

    def _col(self, field: str) -> str:
        return (self.columns or {}).get(field, DEFAULT_COLUMNS[field])

    def _get(self, row: Dict[str, Any], field: str) -> Any:
        v = row.get(self._col(field), row.get(field))
        return None if _blank(v) else v

    def _now(self) -> _dt.datetime:
        try:
            from zoneinfo import ZoneInfo
            return _dt.datetime.now(ZoneInfo(self.timezone))
        except Exception:
            return _dt.datetime.now(_dt.timezone.utc)

    def _post(self, row: Dict[str, Any], taken: set) -> Dict[str, Any]:
        title = str(self._get(row, "title") or "Untitled")
        date = self._get(row, "date")
        slug = slugify(self._get(row, "slug") or (f"{_to_date(date):%Y-%m-%d}-{title}" if _to_date(date) else title), taken)
        sources = row.get("sources") if isinstance(row.get("sources"), list) else []
        return {"title": title, "slug": slug, "href": f"posts/{slug}.html", "date": str(date or ""), "date_label": _date_label(date),
                "author": self._get(row, "author"), "summary": self._get(row, "summary"), "body": self._get(row, "body") or "",
                "image": _safe_url(self._get(row, "image")), "tags": _tags(self._get(row, "tags")),
                "sources": [{"title": s.get("title"), "url": _safe_url(s.get("url"))} for s in sources if isinstance(s, dict) and _safe_url(s.get("url"))]}

    def _item(self, row: Dict[str, Any], taken: set) -> Dict[str, Any]:
        title = str(self._get(row, "title") or "Untitled")
        slug = slugify(self._get(row, "slug") or title, taken)
        url = _safe_url(self._get(row, "url"))
        score, badge = self._get(row, "score"), self._get(row, "badge")
        mapped = self.columns or {}
        # The card's corner shows the score, else the badge; a badge mapped in columns wins over a column that is only
        # named score (auto-detected), unless score is mapped too.
        corner_badge = badge is not None and "badge" in mapped and "score" not in mapped
        tags = _tags(self._get(row, "tags"))
        fields = [{"label": c.replace("_", " ").title(), "value": _fmt(row.get(c))} for c in (self.fields or []) if not _blank(row.get(c))]
        for f in fields:  # a long value (an install command, a URL) gets the card's full width instead of wrapping per word
            f["wide"] = len(f["value"]) > 18
        facets = {f: "|".join(_tags(row.get(f))) for f in (self.filters or [])}
        sort = {s: ("" if _blank(row.get(s)) else str(row.get(s))) for s in (self.sort_by or [])}
        text = " ".join(str(x) for x in [title, self._get(row, "subtitle") or "", self._get(row, "summary") or "", " ".join(tags),
                                          " ".join(f["value"] for f in fields)]).lower()
        return {"title": title, "slug": slug, "subtitle": self._get(row, "subtitle"), "summary": self._get(row, "summary"),
                "body": self._get(row, "body") or self._get(row, "summary") or "", "image": _safe_url(self._get(row, "image")),
                "url": url, "href": f"items/{slug}.html" if self.detail_pages else url, "badge": badge,
                "score": score, "score_label": "" if corner_badge else _fmt(score), "tags": tags, "fields": fields, "facets": facets, "sort": sort,
                "search_text": text}

    def _point(self, row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        try:
            lat, lon = float(self._get(row, "lat")), float(self._get(row, "lon"))
        except (TypeError, ValueError):
            return None
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            return None
        color = self._get(row, "color")
        fields = "; ".join(f"{c.replace('_', ' ').title()}: {_fmt(row.get(c))}" for c in (self.fields or []) if not _blank(row.get(c)))
        body = " ".join(str(x) for x in [self._get(row, "summary") or "", fields] if x).strip()
        return {"title": str(self._get(row, "title") or "Untitled"), "subtitle": self._get(row, "subtitle"), "body": body or None,
                "lat": lat, "lon": lon, "url": _safe_url(self._get(row, "url")),
                "color": str(color) if color and re.match(r"^#[0-9a-fA-F]{3,8}$|^[a-z]+$", str(color)) else None}

    def _entries(self, rows: List[Dict[str, Any]], doc: Dict[str, Any]) -> List[Dict[str, Any]]:
        entries: Dict[str, Dict[str, Any]] = {}
        for e in doc.get("entries") or []:
            entries[str(e.get("version") or e.get("title") or len(entries))] = {
                "version": str(e.get("version") or ""), "date": e.get("date"), "title": e.get("title"), "summary": e.get("summary"),
                "changes": [{"type": str(c.get("type") or "other").lower(), "text": c.get("text")} for c in e.get("changes") or []]}
        for row in rows:
            ver = str(self._get(row, "version") or "Unreleased")
            e = entries.setdefault(ver, {"version": ver, "date": self._get(row, "date"), "title": self._get(row, "title"),
                                         "summary": None, "changes": []})
            text = self._get(row, "text") or self._get(row, "summary")
            if text:
                e["changes"].append({"type": str(self._get(row, "type") or "other").lower(), "text": text})
        out = list(entries.values())
        out.sort(key=lambda e: (_to_date(e["date"]) or _dt.datetime.min), reverse=True)
        taken: set = set()
        for e in out:
            e["date_label"] = _date_label(e["date"])
            e["date"] = str(e["date"] or "")
            e["anchor"] = slugify(e["version"] or e["title"], taken)
        return out

    # -- rendering ------------------------------------------------------------------------------------------------

    def style(self) -> Dict[str, Any]:
        colors = self.colors or {}
        accent, ground = colors.get("accent") or self.accent, {"light": "#ffffff", "dark": "#0b0f17"}
        ground["dark" if self.theme == "dark" else "light"] = _hex6(colors.get("bg")) or ground["dark" if self.theme == "dark" else "light"]
        charts = _brand_palette(accent, self.chart_colors) if self.chart_colors else None
        return {"theme": self.theme, "theme_toggle": self.theme_toggle, "accent": self.accent, "colors": colors,
                "logo_plate": bool(self.branding_key),  # a brand's logo is made for white, so on a dark page it gets a white plate
                "on_accent": _on_accent(accent), "accent_text": {k: _accent_words(accent, v) for k, v in ground.items()},
                "chart_js": f"window.SITE_COLORS={json.dumps(charts)};window.SITE_RAMP={json.dumps(_brand_ramp(charts[0]))}" if charts else "",
                "font_family": _font_stack(self.font_family), "font_css": bool(self.font_files and self.font_family), "custom_css": self.custom_css}

    def site(self, doc: Dict[str, Any]) -> Dict[str, Any]:
        title, logo = doc.get("site_title") or self.site_title, _safe_url(self.logo_url) or _logo_data_url(self.logo_path)
        return {"title": title, "tagline": doc.get("tagline") or self.tagline,
                "logo_only": bool(logo and self.company_name and title.strip().lower() == self.company_name.strip().lower()),
                "nav": [n.model_dump() for n in (self.nav or [])], "footer": doc.get("footer") or self.footer,
                "logo_url": logo, "base_url": self.base_url}

    def build_pages(self, rows: Any = None, content: Any = None, posts_archive: Optional[List[Dict[str, Any]]] = None,
                    now: Optional[_dt.datetime] = None, extra_rows: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """{pages: [(path, context)], data, posts}: everything to render, without touching disk. extra_rows: {asset key: rows} for
        workbook.tables."""
        doc = parse_document(content)
        recs = _records(rows)[: self.max_items] if self.site_type not in ("dashboard", "workbook", "summary") else []
        now = now or self._now()
        common = {"site": self.site(doc), "generated_at": f"{now:%b} {now.day}, {now.year}",
                  "intro": doc.get("intro") or self.intro, **self.style()}
        page = {"title": doc.get("page_title") or self.page_title, "description": doc.get("description") or doc.get("intro") or self.intro}
        pages: List[Any] = []
        data: Dict[str, Any] = {"site_type": self.site_type, "generated_at": now.isoformat()}
        posts: List[Dict[str, Any]] = []
        binary: Dict[str, bytes] = {}

        if self.site_type == "blog":
            taken: set = set()
            new = [self._post(r, taken) for r in recs]
            doc_posts = doc.get("posts") if isinstance(doc.get("posts"), list) else ([doc] if doc.get("body") and doc.get("title") else [])
            new += [self._post(p, taken) for p in doc_posts]
            by_slug = {p["slug"]: p for p in (posts_archive or [])}
            by_slug.update({p["slug"]: p for p in new})
            posts = sorted(by_slug.values(), key=lambda p: (_to_date(p.get("date")) or _dt.datetime.min, p["title"]), reverse=True)
            posts = posts[: self.max_items]
            pages.append(("index.html", {**common, "kind": "blog_index", "page": page, "posts": posts, "root": ""}))
            for i, p in enumerate(posts):
                prev_p = posts[i + 1] if i + 1 < len(posts) else None
                next_p = posts[i - 1] if i > 0 else None
                link = lambda q: {"title": q["title"], "href": f"{q['slug']}.html"} if q else None  # noqa: E731
                pages.append((p["href"], {**common, "kind": "article", "root": "../", "post": p, "prev": link(prev_p), "next": link(next_p),
                                          "page": {"title": p["title"], "description": p.get("summary")}}))
            data["posts"] = [{k: p[k] for k in ("title", "slug", "date", "summary", "tags")} for p in posts]
        elif self.site_type == "directory":
            taken = set()
            doc_items = doc.get("items") if isinstance(doc.get("items"), list) else []
            items = [self._item(r, taken) for r in recs] + [self._item(r, taken) for r in doc_items]
            if self.rank_by:
                key = lambda it_row: it_row[1].get(self.rank_by)  # noqa: E731
                pairs = list(zip(items, recs + doc_items))
                pairs.sort(key=lambda p: (_blank(key(p)), -(float(key(p)) if not _blank(key(p)) else 0)))
                items = [it for it, _ in pairs]
                for n, it in enumerate(items, 1):
                    it["rank"] = n
            filters = []
            for f in self.filters or []:
                vals = sorted({v for it in items for v in (it["facets"].get(f) or "").split("|") if v})
                if vals:
                    filters.append({"key": slugify(f), "label": f.replace("_", " ").title(), "options": vals})
                    for it in items:
                        it["facets"][slugify(f)] = it["facets"].get(f, "")
            sort_options = [{"key": slugify(s), "label": s.replace("_", " ").title()} for s in self.sort_by or []]
            for it in items:
                it["sort"] = {slugify(k): v for k, v in it["sort"].items()}
            ctx = {**common, "kind": "directory", "page": page, "items": items, "filters": filters,
                   "sort_options": sort_options, "noun": self.noun, "root": ""}
            pages.append(("index.html", ctx))
            if self.detail_pages:
                for it in items:
                    pages.append((it["href"], {**common, "kind": "detail", "item": it, "noun": self.noun, "root": "../",
                                               "page": {"title": it["title"], "description": it.get("summary")}}))
            data["items"] = [{k: it[k] for k in ("title", "slug", "subtitle", "url", "badge", "score", "tags")} for it in items]
        elif self.site_type == "landing":
            d = dict(doc)
            form = d.get("form")
            if isinstance(form, dict) and form.get("action") and not re.match(r"^https://", str(form["action"])):
                raise ValueError("landing form.action must be an https:// URL (a form endpoint you own)")
            pages.append(("index.html", {**common, "kind": "landing", "doc": d, "page": {"title": None, "description": (d.get("hero") or {}).get("subhead")},
                                         "root": ""}))
        elif self.site_type == "changelog":
            entries = self._entries(recs, doc)
            pages.append(("index.html", {**common, "kind": "changelog", "page": page, "entries": entries, "root": ""}))
            data["entries"] = entries
        elif self.site_type == "chat":
            ch = self.chat
            pages.append(("index.html", {**common, "kind": "chat", "page": page, "root": "",
                                         "chat": {"examples": ch.examples or [], "placeholder": ch.placeholder, "welcome": doc.get("welcome") or ch.welcome,
                                                  "timeout_seconds": ch.timeout_seconds, "history_turns": ch.history_turns,
                                                  "max_question_chars": ch.max_question_chars, "backend": ch.backend,
                                                  "feedback": bool(ch.backend == "direct" and ch.direct.receipts),
                                                  "charts": bool(ch.backend == "direct" and ch.direct.charts),
                                                  "share": bool(ch.backend == "direct" and ch.direct.share_links),
                                                  "embed": bool(ch.embed_allowed_origins and ch.show_embed_link),
                                                  "embed_origins": list(ch.embed_allowed_origins or [])},
                                         "chart_js": CHART_HELPERS_JS if (ch.backend == "direct" and ch.direct.charts) else ""}))
        elif self.site_type == "tool":
            pages.append(("index.html", {**common, "kind": "tool", "page": page, "root": "", "tool": self._tool_page_cfg()}))
        elif self.site_type == "hitl":
            pages.append(("index.html", {**common, "kind": "hitl", "page": page, "root": "",
                                         "hitl": {"refresh_seconds": self.hitl.refresh_seconds, "history_days": self.hitl.history_days}}))
        elif self.site_type == "summary":
            summ = self._summary(rows, now)
            body = doc.get("body") or doc.get("summary")
            pages.append(("index.html", {**common, "kind": "summary", "page": page, "root": "", "summary": summ, "writeup": body,
                                         "links": getattr(self, "_summary_links", None) or []}))
            data["summary"] = {"period": summ["period"], "metrics": [{k: m[k] for k in ("label", "value", "previous", "change")} for m in summ["metrics"]]}
        elif self.site_type == "workbook":
            cfg, frame, tframes = self._workbook(rows, extra_rows)
            pages.append(("index.html", {**common, "kind": "workbook", "page": page, "root": "", "workbook": cfg, "workbook_js": WORKBOOK_JS}))
            data["workbook"] = {"rows": len(frame), "columns": list(map(str, frame.columns)), "data": "data.parquet"}
            binary["data.parquet"] = _parquet_bytes(frame)
            for tn, tdf in tframes.items():
                binary[f"table_{tn}.parquet"] = _parquet_bytes(tdf)
            if tframes:
                data["workbook"]["tables"] = [{k: t[k] for k in ("name", "rows", "columns", "data")} for t in cfg["tables"]]
        elif self.site_type == "dashboard":
            cfg, payload = self._dashboard(rows)
            pages.append(("index.html", {**common, "kind": "dashboard", "page": page, "root": "", "dashboard": cfg,
                                         "dashboard_data": payload, "dashboard_js": DASHBOARD_JS}))
            data["dashboard"] = {"tiles": [t["title"] for t in cfg["tiles"]], "rows": len(payload["rows"]), "live": bool(self.dashboard.live)}
            if self.dashboard.ask:
                object.__setattr__(self, "_ask_payload", payload)
        else:  # map
            doc_points = doc.get("points") if isinstance(doc.get("points"), list) else []
            points = [p for p in (self._point(r) for r in recs + doc_points) if p]
            pages.append(("index.html", {**common, "kind": "map", "page": page, "points": points, "root": ""}))
            data["points"] = points
        return {"pages": pages, "data": data, "posts": posts, "binary": binary}

    def feed_xml(self, built: Dict[str, Any]) -> Optional[str]:
        """RSS 2.0 for blog posts or changelog entries (absolute links need base_url)."""
        base = (self.base_url or "").rstrip("/") + "/" if self.base_url else ""
        site = built["pages"][0][1]["site"]
        esc = _html.escape
        items = []
        if self.site_type == "blog":
            for p in built["posts"][:50]:
                d = _to_date(p.get("date"))
                items.append(f"<item><title>{esc(p['title'])}</title><link>{esc(base + p['href'])}</link><guid>{esc(base + p['href'])}</guid>"
                             + (f"<pubDate>{d:%a, %d %b %Y 00:00:00 +0000}</pubDate>" if d else "")
                             + f"<description>{esc(p.get('summary') or '')}</description></item>")
        elif self.site_type == "changelog":
            for e in built["data"]["entries"][:50]:
                d = _to_date(e.get("date"))
                text = "; ".join(f"{c['type']}: {c['text']}" for c in e["changes"])
                items.append(f"<item><title>{esc(e['version'] + (' - ' + e['title'] if e.get('title') else ''))}</title>"
                             f"<link>{esc(base + 'index.html#' + e['anchor'])}</link><guid>{esc(base + 'index.html#' + e['anchor'])}</guid>"
                             + (f"<pubDate>{d:%a, %d %b %Y 00:00:00 +0000}</pubDate>" if d else "")
                             + f"<description>{esc(text)}</description></item>")
        else:
            return None
        return ('<?xml version="1.0" encoding="UTF-8"?>\n<rss version="2.0"><channel>'
                f"<title>{esc(site['title'])}</title><link>{esc(base or './')}</link><description>{esc(site.get('tagline') or site['title'])}</description>"
                + "".join(items) + "</channel></rss>\n")

    def write(self, rows: Any = None, content: Any = None, now: Optional[_dt.datetime] = None,
              page_rows: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Render and write every file; returns {output_dir, index_path, files, pages}. Usable without Dagster.
        site_type pages: page_rows maps a page's own upstream_asset_key to its rows; it also holds the rows of workbook.tables (by asset key)."""
        os.makedirs(self.output_dir, exist_ok=True)
        if self.site_type == "pages":
            files, n = [], 0
            for pg, (here, comp) in zip(self.pages, self._page_components()):
                got = comp.write((page_rows or {}).get(pg.upstream_asset_key) if pg.upstream_asset_key else rows, content, now, page_rows=page_rows)
                files += [(here + "/" + f) if here else f for f in got["files"]]
                n += got["pages"]
            if not any(pg.path.strip("/") == "" for pg in self.pages):  # no home page: send / to the first page
                first = self.pages[0].path.strip("/") + "/"
                with open(os.path.join(self.output_dir, "index.html"), "w", encoding="utf-8") as f:
                    f.write(f'<!DOCTYPE html><meta charset="utf-8"><meta http-equiv="refresh" content="0; url={_html.escape(first)}">'
                            f'<a href="{_html.escape(first)}">{_html.escape(self.pages[0].label)}</a>\n')
                files.append("index.html")
            return {"output_dir": os.path.abspath(self.output_dir), "index_path": os.path.abspath(os.path.join(self.output_dir, "index.html")),
                    "files": files, "pages": n, "snapshot": folder_snapshot(self.output_dir)}
        archive_path = os.path.join(self.output_dir, "posts.json")
        archive = None
        if self.site_type == "blog" and self.keep_posts and os.path.isfile(archive_path):
            with open(archive_path, encoding="utf-8") as f:
                archive = json.load(f)
        built = self.build_pages(rows, content, archive, now, extra_rows=page_rows)
        env = make_env()
        source = fetch_template(self.template_url, self.template_token_env_var) if self.template_url else SITE_TEMPLATE
        template = env.from_string(source)
        files: List[str] = []

        def put(rel: str, text: str):
            path = os.path.join(self.output_dir, *rel.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
            files.append(rel)

        for rel, ctx in built["pages"]:
            put(rel, template.render(**ctx))
        if self.font_files and self.font_family:
            put("fonts.css", _font_face(self.font_family, self.font_files) + "\n")
        feed = self.feed_xml(built)
        if feed:
            put("feed.xml", feed)
        if self.base_url:
            base = self.base_url.rstrip("/") + "/"
            urls = "".join(f"<url><loc>{_html.escape(base + rel)}</loc></url>" for rel, _ in built["pages"])
            put("sitemap.xml", f'<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{urls}</urlset>\n')
        if self.site_type == "chat":
            if self.chat.backend == "direct":
                for rel, text in self.direct_chat_files().items():
                    put(rel, text)
            else:
                put("api/ask.js", self.chat_function())
                put("api/_who.js", DIRECT_WHO_JS)
                put("vercel.json", json.dumps({"headers": self._chat_frame_headers()}, indent=2) + "\n")
            if self.chat.embed_allowed_origins:
                put("embed.js", self.chat_embed_js())
        elif self.site_type == "tool":
            for rel, text in self.tool_files().items():
                put(rel, text)
        elif self.site_type == "hitl":
            for rel, text in self.hitl_files().items():
                put(rel, text)
        else:
            put("data.json", json.dumps(built["data"], indent=2, default=str))
        if self.site_type == "dashboard" and (self.dashboard.live or self.dashboard.ask):
            for rel, text in self.dashboard_function_files(getattr(self, "_ask_payload", None)).items():
                put(rel, text)
        for rel, blob in (built.get("binary") or {}).items():
            with open(os.path.join(self.output_dir, *rel.split("/")), "wb") as f:
                f.write(blob)
            files.append(rel)
        if self.site_type == "blog" and self.keep_posts:
            put("posts.json", json.dumps(built["posts"], indent=2, default=str))
        return {"output_dir": os.path.abspath(self.output_dir), "index_path": os.path.abspath(os.path.join(self.output_dir, "index.html")),
                "files": files, "pages": len(built["pages"]), "snapshot": folder_snapshot(self.output_dir)}

    def _tool_page_cfg(self) -> Dict[str, Any]:
        tl = self.tool
        fields = []
        for f in tl.fields:
            opts = []
            for o in f.options or []:
                v, _, lab = str(o).partition("|")
                opts.append({"value": v, "label": lab or v})
            fields.append({"name": f.name, "label": f.label or f.name.replace("_", " ").capitalize(), "type": f.type, "required": f.required,
                           "options": opts, "default": f.default or "", "help": f.help or "", "placeholder": f.placeholder or "",
                           "accept": f.accept or "", "show_when": {k: [str(x) for x in v] for k, v in (f.show_when or {}).items()},
                           "group": f.group or ""})
        items: List[Dict[str, Any]] = []                   # the form's layout: runs of plain fields, and one block per group
        groups: Dict[str, Dict[str, Any]] = {}
        for fd in fields:
            if fd["group"]:
                if fd["group"] not in groups:
                    groups[fd["group"]] = {"group": fd["group"], "fields": []}
                    items.append(groups[fd["group"]])
                groups[fd["group"]]["fields"].append(fd)
            elif items and not items[-1]["group"]:
                items[-1]["fields"].append(fd)
            else:
                items.append({"group": "", "fields": [fd]})
        types = {f.type for f in tl.fields}
        parts = []
        if "file" in types:
            parts.append(f"Uploads go to a private store, are handed only to the run, and are deleted within {tl.retention_hours} hours.")
        parts.append("Each use is a run in Dagster, which keeps what was asked and the result." if tl.fields_as == "run_config"
                     else f"Results are kept for {tl.retention_hours} hours, for you only.")
        if "secret" in types:
            parts.append("Credentials are encrypted in the request, never stored, and decrypted only inside the run.")
        note = tl.privacy_note or " ".join(parts)
        return {"fields": fields, "items": items, "submit_label": tl.submit_label, "result_label": tl.result_label, "max_upload_mb": tl.max_upload_mb,
                "timeout_minutes": tl.timeout_minutes, "privacy_note": note, "rows": bool(tl.rows_from), "columns": tl.result_columns or [],
                "file_name": re.sub(r"[^\w.-]+", "_", self.site_title or tl.asset_key).strip("_").lower() + ".csv"}

    def tool_files(self) -> Dict[str, str]:
        """site_type tool: api/tool.js (+ _tool.js config, _limit.js when limited), package.json, vercel.json."""
        tl = self.tool
        tags = {str(k): str(v) for k, v in (tl.run_tags or {}).items()}
        cfg = {"graphql_url": tl.graphql_url, "location_name": tl.location_name, "repository_name": tl.repository_name,
               "job_name": tl.job_name, "asset_key": dg.AssetKey.from_user_string(tl.asset_key).path,
               "route_field": tl.route_field, "fields_as": tl.fields_as, "op_name": tl.op_name, "rows_from": tl.rows_from, "total_from": tl.total_from,
               "extra_assets": [dg.AssetKey.from_user_string(k).path for k in (tl.asset_keys or [])],
               "asset_routes": {k: dg.AssetKey.from_user_string(v).path for k, v in (tl.asset_routes or {}).items()},
               "token_env_var": tl.token_env_var, "run_tags": tags, "run_url_base": tl.run_url_base,
               "fields": [{"name": f.name, "type": f.type, "required": f.required,
                           "options": [str(o).partition("|")[0] for o in f.options or []],
                           "show_when": {k: [str(x) for x in v] for k, v in (f.show_when or {}).items()}} for f in tl.fields],
               "max_upload_bytes": int(tl.max_upload_mb * 1024 * 1024), "blob_token_env_var": tl.blob_token_env_var,
               "blob_prefix": tl.blob_prefix, "secret_key_env_var": tl.secret_key_env_var, "db_url_env_var": tl.db_url_env_var,
               "limits": ({"per_person": tl.daily_runs_per_person, "total": tl.daily_runs_total, "table": tl.usage_table.split(".")}
                          if (tl.daily_runs_per_person or tl.daily_runs_total) else None)}
        deps = {} if tl.fields_as == "run_config" else {"@vercel/blob": "^2.0.0"}      # only for uploads and result files
        if cfg["limits"]:
            deps["pg"] = "^8.13.0"
        files = {"api/_tool.js": TOOL_CONFIG_JS.replace("__CONFIG__", json.dumps(cfg, indent=2)),
                 "api/tool.js": TOOL_FUNCTION_JS,
                 "package.json": json.dumps({"private": True, "dependencies": deps}, indent=2) + "\n",
                 "vercel.json": json.dumps({"functions": {"api/tool.js": {"maxDuration": 60}}}, indent=2) + "\n"}
        if cfg["limits"]:
            files["api/_limit.js"] = (DIRECT_LIMIT_JS.replace('require("./_kb.js")', 'require("./_tool.js")')
                                      .replace("(chat.direct daily_questions_per_person / _total)", "(tool daily_runs_per_person / _total)")
                                      .replace("Counts each question", "Counts each run")
                                      .replace("the question is let through", "the run is let through")
                                      .replace("an outage doesn't stop chat", "an outage doesn't stop the tool")
                                      .replace("`You've used your ${L.per_person} questions for today.", "`You've used your ${L.per_person} runs for today.")
                                      .replace("This site has answered all the questions it can today.", "This site has started all the runs it can today."))
            files["api/_who.js"] = DIRECT_WHO_JS
        return files

    def hitl_files(self) -> Dict[str, str]:
        """site_type hitl: api/hitl.js (the queue and votes), api/_hitl.js (config, store and the voting rules), api/_who.js,
        package.json, vercel.json. No env var values, only their names."""
        hl = self.hitl
        cfg = {"db_url_env_var": hl.db_url_env_var, "requests_table": hl.requests_table, "events_table": hl.events_table,
               "sources": list(hl.sources or []), "reviewers": [r.strip().lower() for r in hl.reviewers or []],
               "history_days": hl.history_days, "max_requests": hl.max_requests, "request_columns": list(HITL_REQUEST_COLUMNS)}
        return {"api/_hitl.js": HITL_LIB_JS.replace("__CONFIG__", json.dumps(cfg, indent=2)),
                "api/hitl.js": HITL_FUNCTION_JS,
                "api/_who.js": DIRECT_WHO_JS,
                "package.json": json.dumps({"private": True, "dependencies": {"pg": "^8.13.0"}}, indent=2) + "\n",
                "vercel.json": json.dumps({"functions": {"api/hitl.js": {"maxDuration": 15}}}, indent=2) + "\n"}

    def chat_function(self) -> str:
        """api/ask.js for site_type chat: the only piece that holds the Dagster token (from its host's env)."""
        ch = self.chat
        tags = {str(k): str(v) for k, v in (ch.run_tags or {}).items()}
        if ch.non_isolated:
            tags["dagster/isolation"] = "disabled"
        cfg = {"graphql_url": ch.graphql_url, "location_name": ch.location_name, "repository_name": ch.repository_name,
               "job_name": ch.job_name, "asset_key": dg.AssetKey.from_user_string(ch.asset_key).path,
               "answer_metadata_key": ch.answer_metadata_key, "token_env_var": ch.token_env_var, "run_tags": tags,
               "in_process": ch.in_process, "run_url_base": ch.run_url_base, "max_question_chars": ch.max_question_chars,
               "history_turns": ch.history_turns, "max_history_chars": 3000,
               "embed_allowed_origins": ch.embed_allowed_origins or None}
        return CHAT_FUNCTION_JS.replace("__CONFIG__", json.dumps(cfg, indent=2)).replace("__ORIGIN_CHECK__", ORIGIN_CHECK_JS)

    def _chat_frame_headers(self) -> List[Dict[str, Any]]:
        """vercel.json headers: which sites may frame the chat (CSP frame-ancestors). Unset embed_allowed_origins: only itself."""
        origins = self.chat.embed_allowed_origins or []
        ancestors = "*" if "*" in origins else " ".join(["'self'"] + origins)
        return [{"source": "/(.*)", "headers": [{"key": "Content-Security-Policy", "value": f"frame-ancestors {ancestors}"}]}]

    def chat_embed_js(self) -> str:
        """embed.js: one <script> tag on another site adds a launcher button and a slide-in panel holding the chat (?embed=1)."""
        defaults = {"title": self.page_title or self.site_title, "accent": (self.colors or {}).get("accent") or self.accent}
        return CHAT_EMBED_JS.replace("__DEFAULTS__", json.dumps(defaults))

    def direct_chat_files(self) -> Dict[str, str]:
        """backend direct: api/ask.js (retrieve + stream Claude's answer), api/feedback.js (thumbs), package.json, vercel.json.
        Keys and the database URL come from the host's env; none of them reach the page or the site files."""
        ch, d = self.chat, self.chat.direct
        rc = d.receipts
        cfg = {"table": d.table.split("."), "db_url_env_var": d.db_url_env_var, "embed_provider": d.embed_provider,
               "embed_model": d.embed_model or ("voyage-4" if d.embed_provider == "voyage" else "text-embedding-3-small"),
               "output_dimension": d.output_dimension, "voyage_api_key_env_var": d.voyage_api_key_env_var,
               "openai_api_key_env_var": d.openai_api_key_env_var, "anthropic_api_key_env_var": d.anthropic_api_key_env_var,
               "model": d.model, "effort": d.effort, "max_tokens": d.max_tokens, "top_k": d.top_k,
               "title_key": d.title_key, "url_key": d.url_key, "system_prompt": d.system_prompt or DIRECT_SYSTEM_PROMPT,
               "max_question_chars": ch.max_question_chars, "history_turns": ch.history_turns, "max_history_chars": 6000,
               "receipts": ({"schema": rc.schema_name, "prefix": rc.table_prefix, "context_name": rc.context_name,
                             "log_answers": rc.log_answers,
                             "contexts": [rc.context_name] + [kb.context_name for kb in (d.knowledge_bases or []) if kb.context_name]}
                            if rc else None),
               "knowledge_bases": [{"name": kb.name, "tables": [t.strip().split(".") for t in kb.table.split(",") if t.strip()], "description": kb.description,
                                    "context_name": kb.context_name} for kb in (d.knowledge_bases or [])],
               "mcp_servers": _direct_mcp_servers(d),
               "charts": d.charts, "skill": bool(d.skill_dir), "max_tool_turns": d.max_tool_turns,
               "share_table": d.share_table.split(".") if d.share_links else None,
               "embed_allowed_origins": ch.embed_allowed_origins or None,
               "limits": ({"per_person": d.daily_questions_per_person, "total": d.daily_questions_total,
                           "table": d.usage_table.split(".")}
                          if (d.daily_questions_per_person or d.daily_questions_total) else None),
               "scope": ({"key": d.scope_metadata_key, "shared": [str(v).strip().lower() for v in d.scope_shared_values if str(v).strip()],
                          "include_unscoped": d.scope_include_unscoped} if d.scope_metadata_key else None),
               "remember_table": d.remember_table.split(".") if d.remember_table else None}
        agent = bool(d.knowledge_bases or d.skill_dir or cfg["mcp_servers"] or d.charts or d.remember_table)
        cfg["agent"] = agent
        if agent and not d.system_prompt:
            cfg["system_prompt"] = f"You are the assistant on {self.site_title!r}. " + DIRECT_AGENT_SYSTEM_PROMPT
        conf = json.dumps(cfg, indent=2)
        deps = {"@anthropic-ai/sdk": "^1.20.0", "pg": "^8.13.0"}
        if cfg["mcp_servers"]:
            deps["@modelcontextprotocol/sdk"] = "^1.20.0"
        files = {"api/_kb.js": DIRECT_KB_JS.replace("__CONFIG__", conf).replace("__ORIGIN_CHECK__", ORIGIN_CHECK_JS),
                 "api/ask.js": DIRECT_ASK_JS,
                 "package.json": json.dumps({"private": True, "dependencies": deps}, indent=2) + "\n",
                 "vercel.json": json.dumps({"functions": {"api/ask.js": {"maxDuration": d.max_duration_seconds},
                                                          "api/feedback.js": {"maxDuration": 10},
                                                          **({"api/share.js": {"maxDuration": 10}} if d.share_links else {})},
                                            "headers": self._chat_frame_headers()},
                                           indent=2) + "\n"}
        if agent:
            files["api/_agent.js"] = DIRECT_AGENT_JS
        if d.skill_dir:
            files["api/_skill.json"] = json.dumps(_read_skill_dir(d.skill_dir))
        if rc:
            files["api/feedback.js"] = DIRECT_FEEDBACK_JS
        if d.share_links:
            files["api/share.js"] = DIRECT_SHARE_JS
        if cfg["limits"]:
            files["api/_limit.js"] = DIRECT_LIMIT_JS
        if cfg["limits"] or (rc and rc.log_answers) or cfg["scope"]:
            files["api/_who.js"] = DIRECT_WHO_JS
        return files

    def _dashboard_columns(self) -> List[str]:
        """Every column a tile, filter or the time column names, in first-seen order."""
        db = self.dashboard
        used: List[str] = []
        for t in db.tiles:
            used += [c for c in (t.x, t.y, t.size, t.source, t.target, t.region, t.group, t.value, t.lat, t.lon, t.sort_by, t.value2,
                                 t.goal_value, t.item, t.end, t.lower, t.upper, t.open, t.high, t.low, t.close, t.parent, t.lat2, t.lon2,
                                 t.facet) if c] + list(t.sets or [])
            used += list(t.columns or []) + list(t.where or {}) + list(t.path or []) + list(t.rows or []) + list(t.cols or [])
            used += [r.column for r in t.format_rules or [] if r.column]
            for tpl in (t.links or {}).values():
                used += re.findall(r"\{([^{}]+)\}", tpl)
        used += [f.column for f in db.filters or []] + ([db.time_column] if db.time_column else [])
        used += list(db.live.columns or []) if db.live else []
        return list(dict.fromkeys(used))

    def dashboard_live_files(self) -> Dict[str, str]:
        """site_type dashboard with live: the serverless function (Vercel + Netlify) and its package.json."""
        lv = self.dashboard.live
        connection = ({"url_env_var": lv.db_url_env_var} if lv.dialect == "postgres"
                      else getattr(lv, lv.dialect).model_dump(exclude_none=True))
        conf = json.dumps({"table": lv.table, "query": lv.query, "columns": self._dashboard_columns(), "time_column": self.dashboard.time_column,
                           "max_rows": lv.max_rows, "cache_seconds": lv.cache_seconds, "statement_timeout_seconds": lv.statement_timeout_seconds,
                           "connection": connection}, indent=2)
        core = (DASH_SQL_JS.replace("__DIALECT__", lv.dialect).replace("__ADAPTER__", DASH_ADAPTERS_JS[lv.dialect])
                .replace("__CONFIG__", conf))
        files = {"api/_dashsql.js": core, "api/dash.js": DASH_VERCEL_JS, "netlify/functions/dash.mjs": DASH_NETLIFY_JS}
        if lv.dialect == "postgres":  # the others need nothing beyond Node's fetch and crypto
            files["package.json"] = json.dumps({"name": "static-site-dashboard", "private": True, "dependencies": {"pg": "^8.13.0"}}, indent=2) + "\n"
        return files

    def dashboard_ask_context(self, payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """The columns Ask may use, with their types and a few values (so where: filters spell them right)."""
        db = self.dashboard
        if not payload or not payload.get("columns"):
            return {"columns": self._dashboard_columns(), "types": {}, "values": {}}
        cols, types, rows = payload["columns"], payload["types"], payload["rows"]
        values: Dict[str, Any] = {}
        for i, c in enumerate(cols):
            vals = [r[i] for r in rows if r[i] is not None]
            if not vals:
                continue
            if types.get(c) == "text":
                distinct = sorted(set(map(str, vals)))
                values[c] = distinct[:40] if len(distinct) <= 40 else distinct[:6] + [f"... {len(distinct):,} distinct"]
            else:
                lo, hi = min(vals), max(vals)
                values[c] = [lo, hi]
        return {"columns": cols, "types": types, "values": values}

    def dashboard_ask_system_prompt(self, ctx: Dict[str, Any]) -> str:
        """What Claude reads: the columns, the tile settings (from DashboardTile itself) and how to answer."""
        db = self.dashboard

        def kind_of(ann) -> str:
            import typing
            args = [a for a in typing.get_args(ann) if a is not type(None)]
            if typing.get_origin(ann) is typing.Literal:
                return "one of " + " | ".join(map(str, typing.get_args(ann)))
            if typing.get_origin(ann) is Union and len(args) == 1:
                return kind_of(args[0])
            if typing.get_origin(ann) in (list, List):
                return "list of " + kind_of(args[0]) if args else "list"
            if typing.get_origin(ann) in (dict, Dict):
                return "object"
            return {str: "string", int: "integer", float: "number", bool: "true/false"}.get(ann, getattr(ann, "__name__", str(ann)))
        lines = []
        for c in ctx["columns"]:
            t, v = ctx["types"].get(c), ctx["values"].get(c)
            desc = f"- {c}" + (f" ({t})" if t else "")
            if v is not None:
                desc += (": from " + str(v[0]) + " to " + str(v[1])) if t in ("number", "time") else ": values " + ", ".join(map(str, v))
            lines.append(desc)
        skip = {"links", "geojson"}
        settings = [f"- {k} ({kind_of(f.annotation)}): {f.description}" for k, f in DashboardTile.model_fields.items() if k not in skip]
        tc = f"The time column is {db.time_column}: use x: {db.time_column} with bucket for trends over time.\n" if db.time_column else ""
        return ("You design ONE tile for a dashboard from a viewer's question. Reply with only a JSON object: the tile's settings, "
                "with the keys listed under Settings. No prose, no code fences.\n\n"
                "Rules:\n- title: short, like a chart heading.\n- Every setting that names a column uses one of the Columns below, "
                "spelled exactly.\n- Prefer the simple kinds (bar, line, area, number, table, pie) unless the question asks for another.\n"
                "- A measure is value (a numeric column) with agg; without value a tile counts rows.\n"
                "- where: {column: value or [values]} narrows the tile to those rows; use the listed values. Numbers and dates also "
                "compare: {column: {\">=\": 60}} (> >= < <= !=).\n"
                "- Leave out every setting you don't need; width 2 unless it is a number (1) or a wide table (4).\n"
                "- If these columns can't answer the question, reply {\"error\": \"<one short sentence why>\"}.\n"
                + tc + "\nColumns:\n" + "\n".join(lines) + "\n\nSettings:\n" + "\n".join(settings) + "\n")

    def dashboard_function_files(self, payload: Optional[Dict[str, Any]] = None) -> Dict[str, str]:
        """site_type dashboard: live (api/dash) and Ask (api/dash_ask) functions, one package.json for both."""
        db = self.dashboard
        files = self.dashboard_live_files() if db.live else {}
        deps = json.loads(files.pop("package.json"))["dependencies"] if "package.json" in files else {}
        if db.ask:
            ak, ctx = db.ask, self.dashboard_ask_context(payload)
            schema = dashboard_tile_schema()
            conf = {"model": ak.model, "effort": ak.effort, "max_tokens": ak.max_tokens, "max_question_chars": ak.max_question_chars,
                    "anthropic_api_key_env_var": ak.anthropic_api_key_env_var, "system": self.dashboard_ask_system_prompt(ctx),
                    "tile_keys": [k for k in schema["tile_keys"] if k not in ("links", "geojson")], "tile_kinds": schema["tile_kinds"],
                    "column_keys": list(DASH_ASK_COLUMN_KEYS), "column_list_keys": list(DASH_ASK_COLUMN_LIST_KEYS),
                    "columns": ctx["columns"]}
            files["api/_dashask.js"] = DASH_ASK_CORE_JS.replace("__CONFIG__", json.dumps(conf, indent=2))
            files["api/dash_ask.js"] = DASH_ASK_VERCEL_JS
            files["netlify/functions/dash_ask.mjs"] = DASH_ASK_NETLIFY_JS
            files["vercel.json"] = json.dumps({"functions": {"api/dash_ask.js": {"maxDuration": ak.max_duration_seconds}}}, indent=2) + "\n"
            deps["@anthropic-ai/sdk"] = "^1.20.0"
        if deps:
            files["package.json"] = json.dumps({"name": "static-site-dashboard", "private": True, "dependencies": deps}, indent=2) + "\n"
        return files

    def _page_components(self) -> List[Tuple[str, "StaticSiteComponent"]]:
        """site_type pages: one StaticSiteComponent per page (same rows, style and site name), with the nav filled in."""
        import posixpath
        pages = self.pages or []
        base = self.model_dump(exclude_none=True, exclude={"pages", "dashboard", "workbook", "summary", "page_title", "intro", "columns", "nav"})
        wb = next((pg.path.strip("/") for pg in pages if pg.site_type == "workbook"), None)

        def rel(frm: str, to: str) -> str:
            r = posixpath.relpath(to or ".", frm or ".")
            return "./" if r == "." else r + "/"
        # The site-level intro and page_title belong to the home page (path '', else the first page), filling what it leaves unset.
        home = next((pg for pg in pages if not pg.path.strip("/")), pages[0] if pages else None)
        out = []
        for pg in pages:
            here = pg.path.strip("/")
            nav = [{"label": o.label, "href": rel(here, o.path.strip("/")), "active": o is pg} for o in pages] + \
                [n.model_dump() for n in (self.nav or [])]
            attrs = dict(base, site_type=pg.site_type, output_dir=os.path.join(self.output_dir, *here.split("/")) if here else self.output_dir,
                         page_title=pg.page_title or (pg is home and self.page_title) or pg.label,
                         intro=pg.intro if pg.intro is not None or pg is not home else self.intro, nav=nav)
            if pg.upstream_asset_key:
                attrs["upstream_asset_key"] = pg.upstream_asset_key
            if pg.columns:
                attrs["columns"] = pg.columns
            for key in ("summary", "dashboard", "workbook"):
                cfg = getattr(pg, key)
                if cfg is not None:
                    attrs[key] = cfg.model_dump(exclude_none=True)
            if pg.site_type == "dashboard" and wb is not None and attrs.get("dashboard") is not None:
                attrs["dashboard"].setdefault("workbook_url", rel(here, wb))
            if pg.site_type == "summary":
                attrs["_links"] = [{"label": o.label, "href": rel(here, o.path.strip("/")), "description": o.description, "kind": o.site_type}
                                   for o in pages if o is not pg]
            links = attrs.pop("_links", None)
            comp = type(self).model_validate(attrs)
            object.__setattr__(comp, "_summary_links", links)
            out.append((here, comp))
        return out

    def _summary(self, rows: Any, now: _dt.datetime) -> Dict[str, Any]:
        """Headline numbers for this period vs the one before, sparklines over the last 8 periods, ranked lists and highlights."""
        import pandas as pd
        sm = self.summary
        df = rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(_records(rows))
        cols = set(df.columns)
        refs = [sm.time_column] + [c for m in sm.metrics for c in ([m.value] if m.value else []) + list(m.where or {})] + \
            [c for t in sm.tops or [] for c in [t.by] + ([t.value] if t.value else []) + list(t.where or {})]
        missing = sorted(set(refs) - cols)
        if missing:
            raise ValueError(f"summary: {missing} aren't columns; columns are {sorted(map(str, cols))}")
        t = pd.to_datetime(df[sm.time_column], errors="coerce", utc=True)
        days = {"day": 1, "week": 7, "month": 30, "quarter": 90}[sm.period]
        span = pd.Timedelta(days=days)
        end = pd.Timestamp(now).tz_convert("UTC") if pd.Timestamp(now).tzinfo else pd.Timestamp(now, tz="UTC")
        if sm.anchor == "latest" and t.notna().any():
            end = t.max() + pd.Timedelta(microseconds=1)

        def pick(where):
            return _where_mask(df, where, (sm.time_column,))

        def agg(frame, value, how):
            if how == "count":
                return float(len(frame))
            sr = frame[value]
            if how == "count_distinct":
                return float(sr.nunique())
            sr = pd.to_numeric(sr, errors="coerce").dropna()
            if sr.empty:
                return None
            q = _quantile_of(how)
            if q is not None:
                return float(sr.quantile(q))
            return float({"sum": sr.sum, "avg": sr.mean, "min": sr.min, "max": sr.max}[how]())

        def window(k):  # rows in the k-th period back (0 = current)
            hi, lo = end - span * k, end - span * (k + 1)
            return (t >= lo) & (t < hi)

        def fmt(v, kind):
            if v is None:
                return "–"
            if kind == "percent":
                return f"{v * 100:.1f}%"
            if kind == "duration":
                v = int(round(v))
                h, m, sec = v // 3600, v % 3600 // 60, v % 60
                return f"{h}h {m}m" if h else f"{m}m {sec}s" if m else f"{sec}s"
            if kind == "currency":
                code = sm.currency.upper()
                sign, places = _MONEY.get(code, code + "\u00a0"), 0 if abs(v) >= 1000 or code in ("JPY", "KRW") else 2
                return f"{'-' if v < 0 else ''}{sign}{abs(v):,.{places}f}"
            if kind == "compact":
                for div, suf in ((1e9, "B"), (1e6, "M"), (1e3, "k")):
                    if abs(v) >= div:
                        return f"{v / div:.1f}{suf}"
            return f"{v:,.0f}" if float(v).is_integer() or abs(v) >= 100 else f"{v:,.2f}"

        def spark(vals):
            pts = [v for v in vals if v is not None]
            if len(pts) < 2:
                return ""
            lo, hi = min(pts), max(pts)
            w, h, n = 120, 30, len(vals)
            xy = [(i * w / (n - 1), h - 3 - ((v - lo) / (hi - lo) * (h - 6) if hi > lo else (h - 6) / 2)) for i, v in enumerate(vals) if v is not None]
            line = " ".join(f"{x:.1f},{y:.1f}" for x, y in xy)
            return (f'<svg viewBox="0 0 {w} {h}" width="{w}" height="{h}" class="spk"><polyline points="{line}" fill="none" stroke="currentColor" '
                    f'stroke-width="1.8" stroke-linejoin="round"/><circle cx="{xy[-1][0]:.1f}" cy="{xy[-1][1]:.1f}" r="2.6" fill="currentColor"/></svg>')

        names = {"day": "day", "week": "7 days", "month": "30 days", "quarter": "90 days"}[sm.period]
        metrics, highlights = [], []
        for m in sm.metrics:
            base = pick(m.where)
            series = [agg(df[base & window(k)], m.value, m.agg) for k in range(7, -1, -1)]
            cur, prev = series[-1], series[-2]
            change = None if cur is None or prev in (None, 0) else (cur - prev) / abs(prev)
            if m.format == "percent" and cur is not None and prev is not None:
                diff = (cur - prev) * 100
                delta = f"{'+' if diff >= 0 else '−'}{abs(diff):.1f} pts"
            elif change is not None:
                delta = f"{'+' if change >= 0 else '−'}{abs(change) * 100:.0f}%"
            else:
                delta = "new" if cur and not prev else ""
            moved = cur is not None and prev is not None and cur != prev and not (change is not None and abs(change) < 0.005)
            if not moved and delta and m.format != "percent" and change is not None:
                delta = "±0%"
            tone = "flat" if not moved or m.good == "none" else ("good" if (cur > prev) == (m.good == "up") else "bad")
            metrics.append({"label": m.label, "value": cur, "previous": prev, "change": change, "text": fmt(cur, m.format),
                            "prev_text": fmt(prev, m.format), "delta": delta, "tone": tone, "up": bool(moved and cur > prev), "spark": spark(series)})
            big = change is not None and abs(change) >= 0.1 or (m.format == "percent" and moved and cur is not None and abs(cur - prev) >= 0.02)
            if big:
                highlights.append((abs(change or 0) + (1 if tone == "bad" else 0),
                                   f"{m.label} {'rose' if cur > prev else 'fell'} from {fmt(prev, m.format)} to {fmt(cur, m.format)}."))
        tops = []
        for tp in sm.tops or []:
            base = pick(tp.where)
            def ranked(k):
                fr = df[base & window(k)]
                if fr.empty:
                    return {}
                g = fr.groupby(fr[tp.by].astype(str), dropna=True)
                q = _quantile_of(tp.agg)
                if tp.agg == "count":
                    vals = g.size()
                elif tp.agg == "count_distinct":
                    vals = g[tp.value].nunique()
                else:
                    num = pd.to_numeric(fr[tp.value], errors="coerce").groupby(fr[tp.by].astype(str), dropna=True)
                    vals = num.quantile(q) if q is not None else getattr(num, {"sum": "sum", "avg": "mean", "min": "min", "max": "max"}[tp.agg])()
                return {k2: float(v) for k2, v in vals.items() if v == v}
            cur, prev = ranked(0), ranked(1)
            order = sorted(cur, key=lambda k2: -cur[k2])[: tp.limit]
            prev_rank = {k2: i for i, k2 in enumerate(sorted(prev, key=lambda k2: -prev[k2]))}
            rows_ = []
            for i, k2 in enumerate(order):
                pv = prev.get(k2)
                rows_.append({"name": k2, "text": fmt(cur[k2], tp.format), "prev_text": fmt(pv, tp.format) if pv is not None else "–",
                              "move": "new" if k2 not in prev_rank else ("up" if prev_rank[k2] > i else "down" if prev_rank[k2] < i else "")})
                if k2 not in prev_rank and len(prev):
                    highlights.append((0.5, f"{k2} is new in “{tp.title}”."))
            tops.append({"title": tp.title, "rows": rows_})
        highlights = [h for _, h in sorted(highlights, key=lambda x: -x[0])][:4]
        return {"period": f"Last {names} vs the {names} before", "end": end.strftime("%b %d, %Y %H:%M UTC"), "metrics": metrics,
                "tops": tops, "highlights": highlights}

    def _workbook(self, rows: Any, tables_rows: Optional[Dict[str, Any]] = None) -> Tuple[Dict[str, Any], Any, Dict[str, Any]]:
        """(config for the page, the DataFrame written to data.parquet, {table name: DataFrame} for workbook.tables). Times become
        naive UTC; lists and dicts become JSON text. tables_rows maps an asset key to its rows."""
        wb = self.workbook or WorkbookConfig()
        df = self._wb_frame(rows, wb.exclude, wb.max_rows, "workbook")
        tables, tframes, tcols = [], {}, {}
        for t in wb.tables or []:
            got = (tables_rows or {}).get(t.upstream_asset_key)
            if got is None:
                raise ValueError(f"workbook.tables: no rows for {t.name} (asset {t.upstream_asset_key})")
            tdf = self._wb_frame(got, t.exclude, wb.max_rows, f"workbook table {t.name}")
            tframes[t.name] = tdf; tcols[t.name] = list(tdf.columns)
            tables.append({"name": t.name, "label": t.label or t.name, "data": f"table_{t.name}.parquet", "columns": list(tdf.columns), "rows": len(tdf)})
        joined: List[str] = []
        for jn in wb.joins or []:
            for left, right in jn.on.items():
                if left not in set(df.columns) | set(joined):
                    raise ValueError(f"workbook.joins: {left!r} isn't a column of the rows (or an earlier join); columns are {sorted(df.columns)}")
                if right not in tcols[jn.table]:
                    raise ValueError(f"workbook.joins: {right!r} isn't a column of {jn.table}; its columns are {tcols[jn.table]}")
            joined += [f"{jn.table}.{c}" for c in tcols[jn.table]]
        formulas = {f.name: f.formula for f in wb.formulas or []}
        known = set(df.columns) | set(formulas) | set(joined)
        clash = sorted(set(formulas) & set(df.columns))
        if clash:
            raise ValueError(f"workbook.formulas: {clash} already exist as columns; pick other names")
        for name, f in formulas.items():
            missing = sorted({r for r in re.findall(r"\[([^\]]+)\]", f)} - known)
            if missing:
                raise ValueError(f"workbook formula {name!r} uses {missing}, which aren't columns; columns are {sorted(df.columns)}")
        self._wb_check_refs(wb, known, df)
        for v in wb.views or []:
            vjoined = joined if v.joins is None else [f"{jn.table}.{c}" for jn in v.joins for c in tcols[jn.table]]
            vknown = set(df.columns) | set(formulas) | {f.name for f in v.formulas or []} | set(vjoined)
            if v.mode == "sql" or v.query:
                continue  # a query's result has its own columns
            try:
                self._wb_check_refs(v, vknown, df)
                bad = sorted(set(v.filters or {}) - vknown)
                if bad:
                    raise ValueError(f"workbook: {bad} aren't columns or formulas; columns are {sorted(df.columns)}")
            except ValueError as e:
                raise ValueError(f"workbook.views {v.name!r}: {e}".replace(": workbook: ", ": ")) from None
        cfg = wb.model_dump(exclude_none=True)
        cfg.pop("exclude", None); cfg.pop("max_rows", None)
        if cfg.get("mode") == "grid":  # the default: keep the page config of a workbook without the newer options as it was
            cfg.pop("mode")
        if not cfg.get("saved_views"):
            cfg.pop("saved_views", None)
        if tables:
            cfg["tables"] = tables
        cfg["rows"] = len(df)
        return cfg, df, tframes

    def _wb_frame(self, rows: Any, exclude: Optional[List[str]], max_rows: int, what: str) -> Any:
        """Rows as the DataFrame written to Parquet: times naive UTC, lists and dicts JSON text, mixed values text."""
        import pandas as pd
        df = rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(_records(rows))
        df = df.drop(columns=[c for c in (exclude or []) if c in df.columns]).copy()
        df.columns = [str(c) for c in df.columns]
        if len(df) > max_rows:
            raise ValueError(f"{what}: {len(df):,} rows is more than max_rows={max_rows:,}. Aggregate upstream or raise max_rows.")
        for c in df.columns:
            sr = df[c]
            if pd.api.types.is_datetime64_any_dtype(sr):
                if getattr(sr.dt, "tz", None) is not None:
                    df[c] = sr.dt.tz_convert("UTC").dt.tz_localize(None)
            elif sr.dtype == object:
                sample = sr.dropna().head(200)
                if len(sample) and sample.map(lambda v: isinstance(v, (list, dict, tuple))).any():
                    df[c] = sr.map(lambda v: None if v is None or (isinstance(v, float) and v != v) else
                                   (json.dumps(v, default=str) if isinstance(v, (list, dict, tuple)) else str(v)))
                elif len(sample) and not sample.map(lambda v: isinstance(v, str)).all():
                    df[c] = sr.map(lambda v: None if v is None or (isinstance(v, float) and v != v) else str(v))
        return df

    @staticmethod
    def _wb_check_refs(wb: Any, known: set, df: Any) -> None:  # a WorkbookConfig or WorkbookView
        links = getattr(wb, "links", None) or {}
        refs = list(wb.columns or []) + list(wb.hidden or []) + list(wb.labels or {}) + list(wb.summarize or {}) + \
            [g.split(":")[0] for g in wb.group_by or []] + ([wb.sort_by] if wb.sort_by else []) + list(links) + \
            [r for t in links.values() for r in re.findall(r"\{([^{}]+)\}", t)]
        if wb.chart:
            refs += [c for c in (wb.chart.x, wb.chart.value, wb.chart.group) if c]
        if wb.pivot:
            refs += [g.split(":")[0] for g in (wb.pivot.rows or []) + (wb.pivot.columns or [])] + [v.column for v in wb.pivot.values or [] if v.column]
        refs += list(wb.formatting or {})
        missing = sorted(set(refs) - known)
        if missing:
            raise ValueError(f"workbook: {missing} aren't columns or formulas; columns are {sorted(df.columns)}")

    def _dashboard(self, rows: Any) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """(config for the page, {columns, types, rows}): only the columns the tiles and filters use, times as ISO UTC strings."""
        import pandas as pd
        db = self.dashboard
        used = self._dashboard_columns()
        if db.live:
            cfg = db.model_dump(exclude_none=True)
            cfg.pop("max_rows", None)
            lv = db.live
            cfg["live"] = {"endpoint": "api/dash", "refresh_seconds": lv.refresh_seconds, "max_rows": lv.max_rows}  # no table, query or env names in the page
            if rows is not None:  # optional: check the tiles' columns against a sample of the same table at build time
                df = rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(_records(rows))
                missing = sorted(set(used) - set(map(str, df.columns)))
                if missing:
                    raise ValueError(f"dashboard: column(s) {missing} not in the upstream rows; columns are {sorted(map(str, df.columns))}")
            return self._dashboard_page_cfg(cfg), {"columns": [], "types": {}, "rows": []}
        df = rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(_records(rows))
        missing = sorted(set(used) - set(map(str, df.columns)))
        if missing:
            raise ValueError(f"dashboard: column(s) {missing} not in the upstream rows; columns are {sorted(map(str, df.columns))}")
        if len(df) > db.max_rows:
            raise ValueError(f"dashboard: {len(df):,} rows is more than max_rows={db.max_rows:,}. Aggregate upstream (e.g. one row per "
                             f"day per job with a count column, charted with value: count) or raise max_rows.")
        cols = [c for c in df.columns if str(c) in set(used)]
        # Also send other short columns (numbers, dates, labels; not long text), so tile settings can regroup by them.
        extra = [c for c in df.columns if c not in cols and (pd.api.types.is_numeric_dtype(df[c]) or pd.api.types.is_bool_dtype(df[c])
                 or pd.api.types.is_datetime64_any_dtype(df[c]) or df[c].astype(str).str.len().max() <= 80)]
        cols += extra[:20]
        sub = df[cols].copy()
        types: Dict[str, str] = {}
        for c in cols:
            s = sub[c]
            if pd.api.types.is_bool_dtype(s):
                types[str(c)] = "text"; sub[c] = s.map(lambda v: None if pd.isna(v) else str(bool(v)).lower())
            elif pd.api.types.is_datetime64_any_dtype(s):
                types[str(c)] = "time"
                ts = s.dt.tz_convert("UTC") if getattr(s.dt, "tz", None) is not None else s
                sub[c] = ts.dt.strftime("%Y-%m-%dT%H:%M:%SZ").where(s.notna(), None)
            elif pd.api.types.is_numeric_dtype(s):
                types[str(c)] = "number"
            else:
                sample = s.dropna().astype(str).head(200)
                looks_time = len(sample) and sample.str.match(r"^\d{4}-\d{2}-\d{2}").mean() >= 0.9
                types[str(c)] = "time" if looks_time else "text"
                if types[str(c)] == "text":
                    sub[c] = s.map(lambda v: None if v is None or (isinstance(v, float) and v != v) else str(v))
        if db.time_column and types.get(db.time_column) != "time":
            raise ValueError(f"dashboard.time_column {db.time_column!r} isn't a date/time column")
        if db.timezone:  # wall-clock time in that zone, written as if UTC: the page buckets and labels in UTC, so in this zone
            for c in cols:
                if types[str(c)] == "time":
                    ts = pd.to_datetime(df[c], errors="coerce", utc=True, format="mixed") if not pd.api.types.is_datetime64_any_dtype(df[c]) \
                        else (df[c].dt.tz_convert("UTC") if getattr(df[c].dt, "tz", None) is not None else df[c].dt.tz_localize("UTC"))
                    wall = ts.dt.tz_convert(db.timezone)
                    sub[c] = wall.dt.strftime("%Y-%m-%dT%H:%M:%SZ").where(ts.notna(), None)
        warn: List[str] = []
        if len(df):  # a where that keeps no rows leaves its tile at 0 / empty with no hint why: say so in the run's log
            tcols = tuple(str(c) for c, t in types.items() if t == "time")
            for t in db.tiles:
                if t.where and not bool(_where_mask(df, t.where, tcols).any()):
                    warn.append(f"dashboard tile {t.title!r}: where {t.where!r} matches none of the {len(df):,} rows, so it shows "
                                "nothing; check the values (a date column matches an ISO date like 2026-12-01 or a timestamp)")
                    dg.get_dagster_logger().warning(warn[-1])
        object.__setattr__(self, "_where_warnings", warn)
        sub = sub.astype(object).where(pd.notna(sub), None)
        payload = {"columns": [str(c) for c in cols], "types": types,
                   "rows": [[v.item() if hasattr(v, "item") else v for v in r] for r in sub.itertuples(index=False, name=None)]}
        cfg = db.model_dump(exclude_none=True)
        cfg.pop("max_rows", None)
        return self._dashboard_page_cfg(cfg), payload

    def _dashboard_page_cfg(self, cfg: Dict[str, Any]) -> Dict[str, Any]:
        """Edit mode and Ask: the tile schema, and Ask's endpoint (no model, key or env var names in the page)."""
        db = self.dashboard
        ak = cfg.pop("ask", None) and db.ask
        if ak:
            cfg["ask"] = {"endpoint": "api/dash_ask", "placeholder": ak.placeholder, "max_question_chars": ak.max_question_chars}
            cfg["editable"] = True
        if cfg.get("editable"):
            cfg.update(dashboard_tile_schema())
        return cfg

    def with_hosting(self, hosting: Any) -> "StaticSiteComponent":
        """This page with the shared connection's Dagster+ address where its form or chat has none of its own."""
        update = {}
        for name in ("tool", "chat"):
            block = getattr(self, name)
            if not block:
                continue
            shared, fields = hosting.dagster_settings(), type(block).model_fields
            block = block.model_copy(update={k: v for k, v in shared.items() if getattr(block, k) in (None, fields[k].default)})
            if (name == "tool" or block.backend == "dagster") and not (block.graphql_url and block.location_name):
                raise ValueError(f"The hosting connection {self.hosting_resource_key!r} has no graphql_url or location_name, and this page's {name} needs both")
            update[name] = block
        return self.model_copy(update=update)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        branded = _use_connection(self, _brand_context(self, context), {"accent": "accent_color", "logo_url": "logo_url", "logo_path": "logo_path", "font_family": "font_family", "font_files": "font_files", "chart_colors": "chart_colors", "company_name": "company_name", "footer": "footer"}, key="branding_key")
        look = _brand_context(self, context)
        self = _settle_brand(self, branded, look)
        d = self.chat.direct if self.chat else None
        if d and d.skill_dir and not os.path.isabs(d.skill_dir):
            base = Path(getattr(context, "path", "") or ".")
            base = base.parent if base.is_file() else base
            cand = (base / d.skill_dir).resolve()
            if cand.exists():
                object.__setattr__(d, "skill_dir", str(cand))
        ins: Dict[str, dg.AssetIn] = {}
        if self.upstream_asset_key:
            ins["rows"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))
        if self.content_asset_key:
            ins["content"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.content_asset_key))
        page_ins: Dict[str, str] = {}  # input name -> a page's own upstream_asset_key
        table_keys = [t.upstream_asset_key for wbc in [self.workbook] + [pg.workbook for pg in self.pages or []] if wbc for t in wbc.tables or []]
        for key in dict.fromkeys([pg.upstream_asset_key for pg in (self.pages or []) if pg.upstream_asset_key] + table_keys):
            name = f"page_rows_{len(page_ins)}"
            page_ins[name] = key
            ins[name] = dg.AssetIn(key=dg.AssetKey.from_user_string(key))

        sources = [dg.AssetKey.from_user_string(k) for k in (self.tool.source_asset_keys if self.tool else None) or []]
        taken = {i.key for i in ins.values()}

        @dg.asset(name=self.asset_name, ins=ins, deps=[k for k in sources if k not in taken], group_name=self.group_name, kinds={"html"},
                  required_resource_keys={self.hosting_resource_key} if self.hosting_resource_key else set(),
                  description=self.description or f"Static {self.site_type} site rendered into {self.output_dir}.")
        def _site(context: dg.AssetExecutionContext, **kwargs):
            never = [k.to_user_string() for k in sources if not context.instance.get_latest_materialization_event(k)]
            if never:
                raise dg.Failure(f"{' and '.join(never)} {'has' if len(never) == 1 else 'have'} never been made here, so this page could only fail. "
                                 f"Run {'it' if len(never) == 1 else 'them'} once, or together with {context.asset_key.to_user_string()}.")
            component = self.with_hosting(getattr(context.resources, self.hosting_resource_key)) if self.hosting_resource_key else self
            result = component.write(kwargs.get("rows"), kwargs.get("content"),
                                     page_rows={key: kwargs[name] for name, key in page_ins.items()} or None)
            context.add_output_metadata({"index_path": dg.MetadataValue.path(result["index_path"]), "pages": result["pages"],
                                         "files": dg.MetadataValue.json(result["files"]),
                                         "site_type": self.site_type, "site_title": self.site_title or self.asset_name})  # what a list of a deployment's pages shows
            return result

        return dg.Definitions(assets=[_site])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""


SITE_TEMPLATE = r"""<!DOCTYPE html>
{#- static_site built-in template: one file for every page type. Rendered by Jinja2 (the Dagster asset) and, unchanged,
    by Nunjucks (the DCC agent's live preview): keep to syntax both share (no slices, no Python methods).
    Filters: md (safe markdown), rich (inline), host, json.
    Context: site{title,tagline,nav,footer,logo_url,base_url} kind page{title,description} theme theme_toggle accent colors
    font_family custom_css preview_banner root (relative path to the site root, "" or "../")
    kind = blog_index (posts) | article (post, prev, next) | directory (items, filters, sort_options, intro) | detail (item)
         | landing (doc) | changelog (entries, intro) | map (points, intro) | chat (chat{examples,placeholder,welcome,...}, intro) | tool (tool{fields,submit_label,...}, intro)
         | dashboard (dashboard{tiles,filters,time_column,...}, dashboard_data{columns,types,rows}, dashboard_js, intro). -#}
{%- set themes = {
  "light": {"bg": "#ffffff", "surface": "#f8fafc", "card": "#ffffff", "border": "#e2e8f0", "text": "#0f172a", "muted": "#64748b"},
  "dark": {"bg": "#0b0f17", "surface": "#111723", "card": "#141b29", "border": "#232c3d", "text": "#e6e9ef", "muted": "#8f99ad"}
} -%}
{%- set base = "dark" if theme == "dark" else "light" -%}
{%- set other = "light" if base == "dark" else "dark" -%}
{%- set c = colors or {} -%}
{%- set words = accent_text or {} -%}
{%- set r = root or "" -%}
{%- macro palette(p, o) -%}
--bg:{{ o.bg or p.bg }};--surface:{{ o.surface or p.surface }};--card:{{ o.card or p.card }};--border:{{ o.border or p.border }};--text:{{ o.text or p.text }};--muted:{{ o.muted or p.muted }};
{%- endmacro -%}
{%- macro tags_list(tags) -%}{% if tags %}<div class="tags">{% for t in tags %}<span class="tag">{{ t }}</span>{% endfor %}</div>{% endif %}{%- endmacro -%}
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{% if page and page.title and page.title != site.title %}{{ page.title }} · {% endif %}{{ site.title }}</title>
{% if page and page.description %}<meta name="description" content="{{ page.description }}">{% endif %}
{% if kind == "blog_index" or kind == "article" or kind == "changelog" %}<link rel="alternate" type="application/rss+xml" title="{{ site.title }}" href="{{ r }}feed.xml">{% endif %}
{%- if theme_toggle %}
<script>try{var s=localStorage.getItem("site-theme");if(s==="light"||s==="dark")document.documentElement.setAttribute("data-theme",s)}catch(e){}</script>
{%- endif %}
{% if kind == "map" %}<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">{% endif %}
{%- if kind == "chat" %}
<script>if(/[?&]embed=1(&|$)/.test(location.search)){document.documentElement.className+=" embed";var eb=document.createElement("base");eb.target="_blank";document.head.appendChild(eb)}</script>
{%- endif %}
{% if font_css %}<link rel="stylesheet" href="{{ r }}fonts.css">{% endif %}{% if chart_js %}<script>{{ chart_js|safe }}</script>{% endif %}
<style>
:root{--accent:{{ c.accent or accent or "#4f46e5" }};--on-accent:{{ on_accent or "#fff" }};--accent-text:{{ words[base] or "var(--accent)" }};--plate:{{ "#fff" if logo_plate and base == "dark" else "transparent" }};--font:{{ (font_family or 'Inter,-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif')|safe }};{{ palette(themes[base], c) }}}
html[data-theme="{{ other }}"]{--accent-text:{{ words[other] or "var(--accent)" }};--plate:{{ "#fff" if logo_plate and other == "dark" else "transparent" }}; {{- palette(themes[other], {}) -}} }
{% if theme == "auto" %}@media (prefers-color-scheme: dark){html:not([data-theme]){--accent-text:{{ words["dark"] or "var(--accent)" }};--plate:{{ "#fff" if logo_plate else "transparent" }}; {{- palette(themes["dark"], {}) -}} }}
{% endif -%}
*{box-sizing:border-box}html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--text);font:16px/1.65 var(--font);-webkit-font-smoothing:antialiased}
a{color:var(--accent-text);text-decoration:none}a:hover{text-decoration:underline}
img{max-width:100%;height:auto;display:block}
.preview-banner{background:#f59e0b;color:#111;text-align:center;font:600 12px/1.4 var(--font);padding:6px 10px}
.wrap{max-width:1120px;margin:0 auto;padding:0 22px}.narrow{max-width:720px}
.nav{position:sticky;top:0;z-index:20;background:var(--bg);border-bottom:1px solid var(--border)}
.nav .wrap{display:flex;align-items:center;gap:18px;height:60px}
.brand{display:flex;align-items:center;gap:10px;min-width:0;line-height:1.2;font-weight:750;color:var(--text);letter-spacing:-.01em;font-size:17px}
.brand img{background:var(--plate);box-shadow:0 0 0 4px var(--plate);border-radius:2px;max-height:26px;width:auto;max-width:min(240px,60vw);flex:none}.brand span{display:-webkit-box;-webkit-box-orient:vertical;-webkit-line-clamp:2;overflow:hidden}.brand:hover{text-decoration:none}
.nav .links{margin-left:auto;display:flex;gap:18px;align-items:center;font-size:14.5px}.nav .links a{color:var(--muted)}.nav .links a:hover{color:var(--text);text-decoration:none}.nav .links a.on{color:var(--text);font-weight:600;box-shadow:inset 0 -2px 0 var(--accent);padding-bottom:3px}
.theme-btn{background:var(--surface);color:var(--text);border:1px solid var(--border);border-radius:999px;padding:4px 11px;font:inherit;font-size:13px;cursor:pointer}
.page-head{padding:56px 0 28px}.eyebrow{color:var(--accent-text);font-size:13px;font-weight:700;letter-spacing:.12em;text-transform:uppercase;margin-bottom:10px}
h1{font-size:clamp(30px,4.2vw,46px);line-height:1.1;letter-spacing:-.025em;margin:0 0 12px;font-weight:780}
.lede{color:var(--muted);font-size:19px;margin:0;max-width:680px}
h2{font-size:26px;letter-spacing:-.015em;line-height:1.2;margin:0 0 12px}h3{font-size:18px;margin:0 0 6px}
.muted{color:var(--muted)}.small{font-size:13.5px}
.btn{display:inline-flex;align-items:center;gap:8px;background:var(--accent);color:var(--on-accent);border-radius:10px;padding:11px 18px;font-weight:650;font-family:inherit;font-size:15px;border:0;cursor:pointer}
.btn:hover{text-decoration:none;filter:brightness(1.08)}.btn.ghost{background:transparent;color:var(--text);border:1px solid var(--border)}
.tags{display:flex;flex-wrap:wrap;gap:6px}.tag{font-size:12px;padding:2px 9px;border-radius:999px;background:var(--surface);border:1px solid var(--border);color:var(--muted)}
.prose{font-size:17.5px;line-height:1.75}.prose h2{font-size:24px;margin:36px 0 10px}.prose h3{font-size:19px;margin:28px 0 8px}
.prose p{margin:0 0 18px}.prose ul,.prose ol{margin:0 0 18px;padding-left:24px}.prose li{margin:6px 0}
.prose blockquote{margin:0 0 18px;padding:4px 18px;border-left:3px solid var(--accent);color:var(--muted)}
.prose code{background:var(--surface);border:1px solid var(--border);border-radius:5px;padding:1px 5px;font-size:.9em}
.prose img{border-radius:12px;margin:8px 0 18px}
.posts{display:grid;gap:28px;padding-bottom:60px}
.post-card{display:grid;grid-template-columns:240px 1fr;gap:24px;align-items:start;color:inherit}.post-card:hover{text-decoration:none}.post-card:hover h2{color:var(--accent-text)}
.post-card.noimg{grid-template-columns:1fr}.post-card img{border-radius:12px;aspect-ratio:16/10;object-fit:cover;width:100%}
.post-card h2{font-size:22px;margin:4px 0 8px;transition:color .15s}.post-card p{margin:0 0 10px;color:var(--muted)}
@media (max-width:680px){.post-card{grid-template-columns:1fr}}
.byline{color:var(--muted);font-size:14.5px;margin-top:14px}.hero-img{border-radius:16px;margin:0 0 34px;width:100%;aspect-ratio:2/1;object-fit:cover}
.pager{display:flex;justify-content:space-between;gap:16px;border-top:1px solid var(--border);margin:40px 0 70px;padding-top:22px;font-size:15px}
.toolbar{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin:0 0 22px}
.search{flex:1 1 260px;padding:11px 14px;border-radius:10px;border:1px solid var(--border);background:var(--card);color:var(--text);font:inherit;font-size:15px}
.chip{padding:6px 12px;border-radius:999px;border:1px solid var(--border);background:var(--card);color:var(--muted);font:inherit;font-size:13.5px;cursor:pointer}
.chip.on{background:var(--accent);border-color:var(--accent);color:var(--on-accent)}
select.sort{padding:9px 10px;border-radius:10px;border:1px solid var(--border);background:var(--card);color:var(--text);font:inherit;font-size:14px}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:18px;padding-bottom:70px}
.card{background:var(--card);border:1px solid var(--border);border-radius:16px;overflow:hidden;display:flex;flex-direction:column;transition:transform .15s,box-shadow .15s;color:inherit}
a.card:hover{text-decoration:none;transform:translateY(-2px);box-shadow:0 10px 30px rgba(15,23,42,.10)}
.card img{aspect-ratio:16/10;object-fit:cover;width:100%}.card .body{padding:16px 18px 18px;display:flex;flex-direction:column;gap:8px;flex:1}
.card .top{display:flex;justify-content:space-between;gap:10px;align-items:flex-start}.card h3{font-size:18px;line-height:1.3}
.rank{font-weight:800;color:var(--accent-text);margin-right:6px}.badge{font-size:12px;font-weight:700;padding:3px 9px;border-radius:999px;background:var(--surface);border:1px solid var(--border);white-space:nowrap}
.score{font-weight:800;font-size:15px;color:var(--accent-text);white-space:nowrap}
.fields{display:grid;grid-template-columns:repeat(auto-fill,minmax(110px,1fr));gap:8px;margin-top:auto;padding-top:6px}.fields .f.wide{grid-column:1/-1}.fields .v{overflow-wrap:anywhere}
.f .l{font-size:11px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted)}.f .v{font-weight:650;font-size:14.5px}
.empty{display:none;color:var(--muted);padding:30px 0 70px}
.detail{display:grid;grid-template-columns:1.2fr 1fr;gap:36px;padding:44px 0 70px}.detail img{border-radius:16px}
.detail.noimg{grid-template-columns:1fr;max-width:760px}
@media (max-width:820px){.detail{grid-template-columns:1fr}}
.hero{padding:84px 0 64px;text-align:center}.hero .lede{margin:0 auto}.hero h1{font-size:clamp(34px,5.4vw,60px);max-width:900px;margin:0 auto 16px}
.hero .ctas{display:flex;gap:12px;justify-content:center;flex-wrap:wrap;margin-top:28px}.hero img{margin:48px auto 0;border-radius:18px;box-shadow:0 20px 60px rgba(15,23,42,.18)}
.stats{display:flex;flex-wrap:wrap;justify-content:center;gap:48px;padding:10px 0 50px}.stat .v{font-size:34px;font-weight:800;letter-spacing:-.02em}.stat .l{color:var(--muted);font-size:14px}
.band{background:var(--surface);border-top:1px solid var(--border);border-bottom:1px solid var(--border);padding:64px 0}
.section{padding:64px 0}.center{text-align:center}.center .lede{margin:0 auto 34px}
.features{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:18px}
.feature{background:var(--card);border:1px solid var(--border);border-radius:16px;padding:22px}.feature .icon{font-size:26px;margin-bottom:10px}.feature p{margin:0;color:var(--muted)}
.quotes{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:18px}.quote{background:var(--card);border:1px solid var(--border);border-radius:16px;padding:22px}
.quote p{margin:0 0 14px;font-size:17px}.quote .who{font-weight:650}.quote .role{color:var(--muted);font-size:14px}
.faq details{border-bottom:1px solid var(--border);padding:16px 0}.faq summary{font-weight:650;cursor:pointer;font-size:17px}.faq p{color:var(--muted);margin:10px 0 0}
.form-card{max-width:620px;margin:0 auto;background:var(--card);border:1px solid var(--border);border-radius:18px;padding:28px}
.form-grid{display:grid;grid-template-columns:1fr 1fr;gap:14px}.form-grid .full{grid-column:1/-1}
@media (max-width:560px){.form-grid{grid-template-columns:1fr}}
label{display:block;font-size:14px;font-weight:600;margin-bottom:6px}
input[type=text],input[type=email],input[type=tel],input[type=number],input[type=date],select.in,textarea{width:100%;padding:10px 12px;border-radius:10px;border:1px solid var(--border);background:var(--bg);color:var(--text);font:inherit;font-size:15px}
textarea{min-height:96px}.check{display:flex;gap:8px;align-items:center;font-weight:500}
.cta-band{background:var(--accent);color:var(--on-accent);border-radius:22px;padding:48px 32px;text-align:center;margin:0 0 70px}.cta-band h2{color:var(--on-accent)}.cta-band .btn{background:var(--on-accent);color:var(--accent)}
.timeline{padding-bottom:70px}.release{display:grid;grid-template-columns:170px 1fr;gap:26px;padding:28px 0;border-top:1px solid var(--border)}
@media (max-width:680px){.release{grid-template-columns:1fr;gap:8px}}
.release .ver{font-weight:800;font-size:19px}.release .date{color:var(--muted);font-size:14px}.release h3{font-size:19px;margin-bottom:10px}
.change{display:flex;gap:10px;align-items:baseline;margin:7px 0}.ctype{font-size:11px;font-weight:800;text-transform:uppercase;letter-spacing:.06em;padding:2px 8px;border-radius:6px;min-width:74px;text-align:center}
.ctype.added{background:#dcfce7;color:#166534}.ctype.fixed{background:#dbeafe;color:#1e40af}.ctype.changed{background:#fef3c7;color:#92400e}
.ctype.removed{background:#fee2e2;color:#991b1b}.ctype.security{background:#ede9fe;color:#5b21b6}.ctype.other{background:var(--surface);color:var(--muted)}
.mapwrap{display:grid;grid-template-columns:1fr 340px;gap:18px;padding-bottom:60px}#map{height:560px;border-radius:16px;border:1px solid var(--border);z-index:1}
@media (max-width:860px){.mapwrap{grid-template-columns:1fr}#map{height:420px}}
.plist{max-height:560px;overflow:auto;display:flex;flex-direction:column;gap:10px}.pitem{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:12px 14px;cursor:pointer}
.pitem:hover{border-color:var(--accent)}.pitem h3{font-size:15.5px;margin:0 0 3px}.pitem p{margin:0;font-size:13.5px;color:var(--muted)}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:var(--accent);margin-right:6px}
.sumwrap{max-width:1100px;padding-bottom:50px}.sumper{color:var(--muted);font-size:13.5px;margin-top:4px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:14px;margin:8px 0 22px}
.kpi{border:1px solid var(--border);border-radius:14px;padding:16px 18px;background:var(--card,var(--bg))}.kpi .kl{color:var(--muted);font-size:13px}
.kpi .kv{font-size:32px;font-weight:700;letter-spacing:-.02em;margin:4px 0 6px}.kpi .kd{display:flex;gap:8px;align-items:center;font-size:12.5px}
.kpi .chip{border-radius:999px;padding:2px 8px;background:var(--border)}.kpi.tone-good .chip{background:#dcf5e3;color:#17803d}.kpi.tone-bad .chip{background:#fde2e1;color:#b42318}
.kpi .kp{color:var(--muted)}.kpi .ks{margin-top:8px;color:var(--accent-text)}.kpi.tone-bad .ks{color:#d64545}.kpi.tone-good .ks{color:#22a052}
.sumtext{border:1px solid var(--border);border-radius:14px;padding:6px 22px 14px;margin-bottom:22px;background:var(--card,var(--bg))}.sumtext h2{font-size:17px}.sumtext .hl li{margin:4px 0}
.tops{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:14px;margin-bottom:22px}.topcard{border:1px solid var(--border);border-radius:14px;padding:4px 18px 12px;background:var(--card,var(--bg))}
.topcard h3{font-size:15px}.topcard table{width:100%;border-collapse:collapse;font-size:14px}.topcard td{padding:6px 4px;border-top:1px solid var(--border)}.topcard .tn{color:var(--muted);width:22px}
.topcard .tv{text-align:right;font-weight:600;font-variant-numeric:tabular-nums}.topcard .tp{text-align:right;color:var(--muted);font-size:12px;white-space:nowrap;width:90px}
.topcard .tag{font-size:10.5px;border-radius:4px;padding:1px 5px;background:color-mix(in srgb,var(--accent) 15%,transparent);color:var(--accent-text)}.mv.up{color:#17803d}.mv.down{color:#b42318}
.golinks{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:14px}.golink{display:block;border:1px solid var(--border);border-radius:14px;padding:16px 18px;color:var(--text);background:var(--card,var(--bg))}
.golink:hover{border-color:var(--accent);text-decoration:none}.golink b{display:block;color:var(--accent-text);font-size:16px}.golink span{display:block;color:var(--muted);font-size:13.5px;margin-top:4px}
.dashwrap{max-width:1440px;margin:0 auto;padding:0 22px 50px}body:has(.dashwrap) .nav .wrap,body:has(.dashwrap) .site-foot .wrap{max-width:1440px}.dashwrap .lede{max-width:920px}.dgrid>.dtile:has(.dbig):not(:has(.dcanvas)){align-self:start}.dashwrap .page-head{padding:34px 0 14px}
.dfilters{display:flex;flex-wrap:wrap;gap:10px 18px;align-items:center;padding:12px 14px;background:var(--card);border:1px solid var(--border);border-radius:12px;margin-bottom:10px;font-size:13.5px}
.dfilter{display:inline-flex;gap:6px;align-items:center}.dflabel{color:var(--muted);font-weight:600}
.dfilters select,.dfilters input,.dctl select{width:auto;padding:4px 8px;border:1px solid var(--border);border-radius:8px;background:var(--bg);color:var(--text);font:inherit;font-size:13px}
.dfilters input[type=number]{width:90px}.dfilters input[type=search]{width:150px}
.ddrop{position:relative}.ddrop summary{list-style:none;cursor:pointer;padding:4px 10px;border:1px solid var(--border);border-radius:8px;background:var(--bg);min-width:90px}.ddrop summary::-webkit-details-marker{display:none}
.ddrop summary::after{content:" \25BE";color:var(--muted)}.ddpanel{position:absolute;z-index:20;top:calc(100% + 4px);left:0;background:var(--card);border:1px solid var(--border);border-radius:10px;padding:8px;width:260px;box-shadow:0 8px 24px rgba(0,0,0,.12)}
.ddpanel input[type=search]{width:100%!important;margin-bottom:6px}.ddopt input{width:auto!important;flex:none;margin:0}.ddlist{max-height:260px;overflow:auto}.ddopt{display:flex;gap:6px;align-items:center;padding:2px 4px;border-radius:6px;cursor:pointer;font-size:13px;overflow-wrap:break-word;text-align:left}.ddopt:hover{background:var(--surface)}
.dbtn{background:var(--bg);color:var(--text);border:1px solid var(--border);border-radius:8px;padding:3px 10px;cursor:pointer;font:inherit;font-size:13px}.dbtn:hover{border-color:var(--accent)}a.dbtn{text-decoration:none;display:inline-block}
.dcount{color:var(--muted);margin-left:auto}.dchips{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:10px}.dchips:empty{display:none}
.dchip{background:var(--accent);color:var(--on-accent);border:0;border-radius:999px;padding:3px 12px;font:inherit;font-size:13px;cursor:pointer}
.dgrid{display:grid;grid-template-columns:repeat(4,1fr);gap:14px}.dtile{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:12px 14px;display:flex;flex-direction:column;min-width:0}
.dtile.w1{grid-column:span 1}.dtile.w2{grid-column:span 2}.dtile.w3{grid-column:span 3}.dtile.w4{grid-column:span 4}
@media (max-width:900px){.dgrid{grid-template-columns:repeat(2,1fr)}.dtile.w3,.dtile.w4{grid-column:span 2}}
@media (max-width:560px){.dgrid{grid-template-columns:1fr}.dtile.w1,.dtile.w2,.dtile.w3,.dtile.w4{grid-column:span 1}}
.dthead{display:flex;align-items:center;gap:8px}.dthead h3{font-size:14.5px;margin:0;flex:1}.dmenu{padding:0 8px;line-height:1.5}.dtdesc{margin:2px 0 0;color:var(--muted);font-size:12.5px}
.dctl{display:flex;flex-wrap:wrap;gap:6px 10px;align-items:center;margin:8px 0 0;padding:8px;background:var(--surface);border-radius:8px;font-size:12.5px;color:var(--muted)}.dctl[hidden]{display:none}
.dtbody{flex:1 0 auto;position:relative;margin-top:8px}.h-s .dtbody{height:110px}.h-m .dtbody{height:280px}.h-l .dtbody{height:420px}
.dcanvas{position:absolute;inset:0}.dbig{font-size:38px;font-weight:800;letter-spacing:-.02em;line-height:1.1}.dsub{color:var(--muted);font-size:13px}
.dspark{height:46px;margin-top:6px;position:relative}.h-m .dspark,.h-l .dspark{height:60%}.dempty{color:var(--muted);font-size:14px;padding:30px 0;text-align:center}
.ddelta{color:var(--muted);font-size:12.5px;margin-top:2px}.ddelta b{font-weight:700;margin-right:4px}.ddelta.dd-good b{color:#17803d}.ddelta.dd-bad b{color:#b42318}
.dbig.drule,.dtable td.drule{border-radius:6px}.dbig.drule{display:inline-block;padding:0 8px}
.ddrill{position:fixed;z-index:50;background:var(--card);color:var(--text);border:1px solid var(--border);border-radius:10px;box-shadow:0 8px 24px rgba(0,0,0,.18);padding:4px;min-width:210px;max-width:300px;max-height:70vh;overflow:auto;font-size:13px}
.ddrill .ddh{padding:6px 10px;color:var(--muted);font-size:12px;border-bottom:1px solid var(--border);margin-bottom:2px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.ddrill .ddh2{padding:6px 10px 2px;color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.04em}
.ddi{display:block;width:100%;text-align:left;background:none;border:0;padding:6px 10px;border-radius:6px;font:inherit;color:var(--text);cursor:pointer}.ddi:hover,.ddi:focus{background:var(--surface);outline:none}.ddi.ddsub{padding-left:18px}
.dmodal{position:fixed;inset:0;z-index:60;background:rgba(15,23,42,.45);display:flex;align-items:center;justify-content:center;padding:24px}
.dmcard{background:var(--card);color:var(--text);border-radius:12px;width:min(1100px,100%);max-height:100%;display:flex;flex-direction:column;box-shadow:0 20px 50px rgba(0,0,0,.3)}
.dmhead{display:flex;gap:8px;align-items:center;padding:12px 16px;border-bottom:1px solid var(--border);flex-wrap:wrap}.dmhead h3{margin:0;font-size:15px;flex:1;min-width:200px}
.dmbody{overflow:auto;padding:0 16px 12px;min-height:120px}.dmbody table{border-collapse:collapse;width:100%;font-size:13px}.dmbody th{position:sticky;top:0;background:var(--surface);text-align:left;padding:6px 8px}.dmbody td{padding:5px 8px;border-top:1px solid var(--border);white-space:nowrap}
.dcrumb{font-size:12px;color:var(--muted);margin-top:2px}.dcrumb button{background:none;border:0;padding:0;color:var(--accent-text);cursor:pointer;font:inherit}.dcrumb button:hover{text-decoration:underline}.ddopt .ddn{color:var(--muted);font-size:11.5px;margin-left:6px}
.deditbar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:0 0 12px;padding:8px 12px;border:1px dashed var(--accent);border-radius:10px;font-size:13px;color:var(--muted)}.deditbar[hidden],.dedbar[hidden]{display:none}
.dedbar{display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin:-4px -6px 8px;padding:6px;background:var(--surface);border-radius:8px;font-size:12.5px}
.dedbar input{flex:1;min-width:110px;padding:4px 8px;border:1px solid var(--border);border-radius:8px;background:var(--bg);color:var(--text);font:inherit;font-size:13px}
.dedbar select{padding:4px 6px;border:1px solid var(--border);border-radius:8px;background:var(--bg);color:var(--text);font:inherit;font-size:12.5px}.dedbar .dbtn{padding:2px 8px}
.dhandle{cursor:grab;user-select:none;touch-action:none;padding:0 4px;color:var(--muted);font-size:16px}.dedit .dtile{outline:1px dashed var(--border);outline-offset:2px}
.dtile.ddragging{opacity:.4}.dtile.ddropto{outline:2px dashed var(--accent);outline-offset:2px}.dedbtn{border-color:var(--accent);color:var(--accent-text)}
textarea.dtext{width:100%;min-height:110px;padding:8px;border:1px solid var(--border);border-radius:8px;background:var(--bg);color:var(--text);font:inherit;font-size:13px}
.dask{display:inline-flex;gap:6px;align-items:center;flex:1 1 320px}.dfilters .dask input{flex:1;min-width:200px}.dask .dcount{white-space:normal}.dask .dbad{color:var(--bad,#b42318)}
.dyaml{width:100%;min-height:50vh;margin-top:12px;padding:10px;border:1px solid var(--border);border-radius:8px;background:var(--bg);color:var(--text);font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12.5px;white-space:pre}
.dmd{font-size:14px;line-height:1.55}.dmd h4,.dmd h5,.dmd h6{margin:.3em 0 .2em}.dmd p{margin:.3em 0}.dmd ul{margin:.3em 0;padding-left:1.2em}.dmd code{background:var(--surface);padding:1px 4px;border-radius:4px;font-size:.92em}
.dtable{position:absolute;inset:0;overflow:auto}.dtable table{border-collapse:collapse;width:100%;font-size:13px}.dtable th{position:sticky;top:0;background:var(--surface);text-align:left;font-weight:600}
.dtable th,.dtable td{border-bottom:1px solid var(--border);padding:5px 8px;white-space:nowrap}.dtable tr.click{cursor:pointer}.dtable tr.click:hover td{background:var(--surface)}.dtable tr.on td{background:var(--accent);color:#fff}
.dmap{position:absolute;inset:0;border-radius:8px;z-index:1}.dec{position:absolute;inset:0}
.dzone{display:flex;flex-wrap:wrap;gap:4px;align-items:center;width:100%;padding:4px 6px;border:1px dashed var(--border);border-radius:8px;min-height:30px}.dzone.over{border-color:var(--accent);background:var(--bg)}
.dzl{font-weight:600;margin-right:4px;min-width:62px}.dzchip{display:inline-flex;align-items:center;gap:2px;padding:2px 8px;border-radius:999px;background:var(--bg);border:1px solid var(--border);cursor:grab;color:var(--text)}
.dzx{border:0;background:none;color:var(--muted);cursor:pointer;padding:0 0 0 4px;font-size:14px;line-height:1}.dzpal{border-style:solid}
.dpivot td.pc{text-align:right;cursor:pointer;font-variant-numeric:tabular-nums}.dpivot td.pc:hover{outline:2px solid var(--accent);outline-offset:-2px}.dpivot .dim{opacity:.35}
.dpivot th.prh{text-align:left;cursor:pointer;background:var(--surface)}.dpivot th.prh.rep{border-bottom-color:transparent}.dpivot th.pch{text-align:center}
.dpivot .ptot{font-weight:700;text-align:right;background:var(--surface)}.dpivot tr.ptotr th,.dpivot tr.ptotr td{position:sticky;bottom:0;background:var(--surface)}
.dlegend{background:var(--bg);color:var(--text);padding:6px 8px;border-radius:8px;font-size:12px;box-shadow:0 1px 4px rgba(0,0,0,.2);display:flex;flex-wrap:wrap;gap:4px 10px;align-items:center;max-width:260px}
.dlegend i{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:4px}.dgrad{display:inline-block;width:90px;height:10px;border-radius:4px;background:linear-gradient(90deg,rgba(79,67,221,.08),rgba(79,67,221,.9))}
.dmiss{width:100%;color:var(--muted);font-size:11px}
.dtabs{display:flex;gap:2px;margin:0 0 14px;box-shadow:inset 0 -1px 0 var(--border);overflow-x:auto;overflow-y:hidden;scrollbar-width:thin}
.dtab{border:0;background:none;color:var(--muted);font:inherit;font-weight:600;padding:9px 14px;cursor:pointer;border-bottom:2px solid transparent;white-space:nowrap;flex:none}
.dlink{color:var(--accent-text);text-decoration:none}.dlink:hover{text-decoration:underline}.dtab:hover{color:var(--text)}.dtab[aria-selected=true]{color:var(--accent-text);border-bottom-color:var(--accent)}.dtile[hidden]{display:none}
.dfacets{position:absolute;inset:0;display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));grid-auto-rows:minmax(90px,1fr);gap:8px;overflow:auto}
.dfacet{display:flex;flex-direction:column;min-height:0}.dfacet.dim{opacity:.35}.dfh{font-size:11.5px;font-weight:600;color:var(--muted);cursor:pointer;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.dfc{flex:1;position:relative;min-height:60px}
.dwaffle{position:absolute;inset:0;display:flex;gap:14px;align-items:center;justify-content:center;flex-wrap:wrap}.dwgrid{display:grid;grid-template-columns:repeat(10,1fr);gap:3px;height:min(100%,240px);aspect-ratio:1}
.dwgrid i{border-radius:3px;cursor:pointer}.dwleg{display:flex;flex-direction:column;gap:4px;font-size:12.5px}.dwleg span{cursor:pointer}.dwleg i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:6px}
.leaflet-tooltip{background:rgba(17,24,39,.94);color:#f9fafb;border:0;border-radius:6px;padding:6px 8px;font:12px/1.45 inherit;box-shadow:0 4px 14px rgba(0,0,0,.25)}
.leaflet-tooltip-top:before,.leaflet-tooltip-bottom:before,.leaflet-tooltip-left:before,.leaflet-tooltip-right:before{display:none}
.dcount.dtrunc{color:#b45309;cursor:help}.dliveerr{border:1px solid var(--border);border-radius:8px;padding:12px}
.dvennwrap{position:absolute;inset:0;display:flex;align-items:center;justify-content:center}.dvenn{width:100%;height:100%;max-height:100%}
.charts figure.chart{margin:12px 0 4px;padding:10px;background:var(--surface);border:1px solid var(--border);border-radius:10px;max-width:640px}
.chartctl{display:flex;flex-wrap:wrap;gap:6px 10px;align-items:center;margin-top:8px;font-size:12.5px;color:var(--muted)}.chartctl label{display:inline-flex;gap:4px;align-items:center}
.chartctl select,.chartctl input[type=date]{width:auto;padding:2px 6px;border:1px solid var(--border);border-radius:7px;background:var(--bg);color:var(--text);font:inherit;font-size:12.5px}
.chartctl button{background:var(--bg);color:var(--text);border:1px solid var(--border);border-radius:7px;padding:2px 9px;cursor:pointer;font:inherit;font-size:12.5px}.chartctl button:hover{border-color:var(--accent)}.chartctl [hidden]{display:none}
.rate{display:inline-flex;gap:4px;margin-left:10px;vertical-align:middle}.rate button{background:transparent;border:1px solid var(--border);border-radius:8px;padding:0 7px;cursor:pointer;font-size:13px;line-height:1.6;opacity:.75}.rate button:hover{opacity:1}.rate button.on{border-color:var(--accent);background:var(--surface);opacity:1}
.toolwrap{max-width:860px;margin:0 auto;padding:0 22px 50px}.toolwrap .page-head{padding:40px 0 18px}
.hitlwrap{max-width:900px;margin:0 auto;padding:0 22px 50px}.hitlwrap .page-head{padding:40px 0 14px}
.hitlme{margin-top:8px;font-size:13px;color:var(--muted)}
.hitltabs{display:flex;gap:8px;align-items:center;margin:6px 0 16px;flex-wrap:wrap}.hitltabs .chip.on{background:var(--accent);color:var(--on-accent);border-color:var(--accent)}
.hcard{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:18px 20px;margin:0 0 14px}
.hcard h3{margin:0 0 4px;font-size:17px}.hmeta{font-size:12.5px;color:var(--muted);display:flex;gap:10px;flex-wrap:wrap}
.hmeta .due{color:#b45309}.hmeta .late{color:#b91c1c}.hq{white-space:pre-wrap;margin:12px 0 4px}
.hcard details{margin-top:10px}.hcard summary{cursor:pointer;font-size:13px;color:var(--muted)}
.hctx{white-space:pre-wrap;word-break:break-word;max-height:360px;overflow:auto;background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:10px 12px;font-size:12.5px;margin:8px 0 0}
.hvotes{margin:10px 0 0;padding:0;list-style:none;font-size:13px}.hvotes li{margin:3px 0}
.hform{display:flex;flex-direction:column;gap:10px;margin-top:14px;border-top:1px solid var(--border);padding-top:14px}
.hform label{font-size:13px;font-weight:600}.hform textarea,.hform input[type=text]{width:100%;box-sizing:border-box;font:inherit;padding:8px 10px;border:1px solid var(--border);border-radius:8px;background:var(--bg);color:var(--text)}
.hform textarea{min-height:80px}.hform textarea.hedit{min-height:160px;font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12.5px}
.hchoices{display:flex;gap:8px;flex-wrap:wrap}.hchoices label{font-weight:400;border:1px solid var(--border);border-radius:999px;padding:5px 12px;cursor:pointer}
.hchoices input{margin-right:6px}.hbtns{display:flex;gap:10px;align-items:center;flex-wrap:wrap}
.btn.reject{background:transparent;color:#b91c1c;border:1px solid #b91c1c}.herr{color:#b91c1c;font-size:13px}
.hstatus{display:inline-block;font-size:12px;font-weight:600;border-radius:999px;padding:2px 9px;margin-left:8px;vertical-align:middle;background:var(--surface);border:1px solid var(--border)}
.hstatus.approved{color:#047857;border-color:#047857}.hstatus.rejected{color:#b91c1c;border-color:#b91c1c}
.htrail{font-size:12.5px;margin:8px 0 0;padding-left:18px}.htrail li{margin:2px 0}
.toolform{display:flex;flex-direction:column;gap:16px;background:var(--card);border:1px solid var(--border);border-radius:16px;padding:22px}.toolform[hidden],.toolwrap .lede[hidden]{display:none}
.backlink{display:inline-block;margin:0 0 12px;font-size:14px}
.pbar{height:8px;border-radius:99px;background:var(--surface);border:1px solid var(--border);overflow:hidden;margin:10px 0 4px}.pbar>div{height:100%;width:0;background:var(--accent);transition:width .4s}.pbar[hidden]{display:none}
.tf label{display:block;font-weight:600;font-size:14px;margin:0 0 6px}.tf .help{font-size:12.5px;color:var(--muted);margin-top:5px}
.tf input[type=text],.tf input[type=url],.tf input[type=password],.tf select,.tf textarea{width:100%;box-sizing:border-box;padding:10px 12px;border:1px solid var(--border);border-radius:10px;background:var(--bg);color:var(--text);font:inherit}
.tf textarea{min-height:90px;resize:vertical}.tf .req{color:#b91c1c;margin-left:3px}.tf[hidden],.tfgroup[hidden]{display:none}
.tfgroup{border:1px solid var(--border);border-radius:12px;padding:10px 14px}.tfgroup>summary{cursor:pointer;font-weight:600;font-size:14px}.tfgroup .tfg{display:flex;flex-direction:column;gap:14px;margin-top:12px}
.drop{border:2px dashed var(--border);border-radius:12px;padding:22px;text-align:center;color:var(--muted);cursor:pointer}.drop.over{border-color:var(--accent);color:var(--text)}.drop b{color:var(--text)}
.toolnote{font-size:12.5px;color:var(--muted)}.toolerr{color:#b91c1c;font-size:14px}
.runbox{margin-top:22px;background:var(--card);border:1px solid var(--border);border-radius:16px;padding:20px}.runbox[hidden]{display:none}
.runhead{display:flex;flex-wrap:wrap;gap:10px;align-items:center;justify-content:space-between}.runstate{font-weight:650}
.runstate.ok{color:#17803d}.runstate.bad{color:#b42318}.runlog{margin:14px 0 0;max-height:260px;overflow:auto;background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:10px 12px;font:12.5px/1.5 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;white-space:pre-wrap}
.counts{display:flex;flex-wrap:wrap;gap:8px;margin:16px 0 8px}.count{border:1px solid var(--border);border-radius:12px;padding:8px 14px;font-size:13.5px}.count b{font-size:20px;display:block}
.count.tone-good b,.tone-good{color:#17803d}.count.tone-warn b,.tone-warn{color:#b45309}.count.tone-bad b,.tone-bad{color:#b42318}
.checks{display:flex;flex-wrap:wrap;gap:8px;margin:8px 0}.check{border:1px solid var(--border);border-radius:99px;padding:2px 10px;font-size:13px}.rsummary{margin:6px 0 10px}.rsummary p{margin:0 0 8px}
.rtable{overflow-x:auto;margin-top:10px}.rtable table{border-collapse:collapse;width:100%;font-size:13.5px}.rtable th,.rtable td{border-bottom:1px solid var(--border);padding:7px 8px;text-align:left;vertical-align:top}
.rtable td ul{margin:0;padding-left:16px}.rfilter{display:flex;gap:6px;flex-wrap:wrap;margin-top:10px}.rfilter .chip.on{border-color:var(--accent);color:var(--on-accent)}
.runactions[hidden]{display:none}.runactions{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin-top:16px}.linkbtn{background:none;border:0;color:var(--muted);text-decoration:underline;cursor:pointer;font:inherit;font-size:13px}
.chatwrap{max-width:820px;margin:0 auto;padding:0 22px 40px;display:flex;flex-direction:column;min-height:calc(100vh - 170px)}
.chatwrap .page-head{padding:40px 0 18px}.chatlog{flex:1;display:flex;flex-direction:column;gap:14px;padding:6px 0 20px}
.msg{max-width:88%;padding:12px 16px;border-radius:16px;border:1px solid var(--border);background:var(--card);font-size:15.5px;line-height:1.6;overflow-wrap:anywhere}
.msg.user{align-self:flex-end;background:var(--accent);border-color:var(--accent);color:var(--on-accent);white-space:pre-wrap}
.msg.bot p{margin:0 0 10px}.msg.bot p:last-child{margin:0}.msg.bot ul,.msg.bot ol{margin:0 0 10px;padding-left:22px}
.msg.bot pre{background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:10px 12px;overflow:auto;font-size:13.5px}
.msg.bot code{background:var(--surface);border-radius:5px;padding:1px 5px;font-size:.9em}.msg.bot pre code{background:none;padding:0}
.msg.bot .tbl{overflow-x:auto;margin:0 0 10px}.msg.bot table{border-collapse:collapse;font-size:14px;width:max-content;max-width:none}.msg.bot th,.msg.bot td{border:1px solid var(--border);padding:5px 10px;text-align:left;vertical-align:top;overflow-wrap:normal}.msg.bot th{background:var(--surface);font-weight:600}
.msg.bot h3,.msg.bot h4{font-size:16px;margin:12px 0 6px}.msg .meta{margin-top:8px;font-size:12.5px;color:var(--muted)}
.msg.err{border-color:#fca5a5;background:#fef2f2;color:#991b1b}.thinking{color:var(--muted);font-style:italic}
.sharebar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 10px}.sharebar .chip{font-size:12.5px;padding:4px 10px}
.sharebar[hidden],.sharelink[hidden]{display:none}.sharenote{font-size:12.5px;color:var(--muted)}.sharenote.err{color:#b91c1c}
.sharelink{display:flex;gap:6px;align-items:center;flex-basis:100%}.sharelink input{flex:1;min-width:0;padding:5px 8px;font:inherit;font-size:12.5px;border:1px solid var(--border);border-radius:8px;background:var(--surface);color:var(--text)}
.msg.note{align-self:center;max-width:100%;background:var(--surface);color:var(--muted);font-size:13.5px;text-align:center}
.examples{display:flex;flex-wrap:wrap;gap:8px;margin:0 0 14px}
.askbar{position:sticky;bottom:0;background:var(--bg);padding:12px 0 6px;display:flex;gap:10px;align-items:flex-end;border-top:1px solid var(--border)}
.askbar textarea{flex:1;min-height:48px;max-height:180px;resize:vertical;padding:12px 14px;border-radius:12px;border:1px solid var(--border);background:var(--card);color:var(--text);font:inherit;font-size:15.5px}
.embedlink{display:inline-block;background:none;border:0;padding:0;margin-top:10px;color:var(--muted);font:inherit;font-size:13px;text-decoration:underline;cursor:pointer}.embedlink:hover{color:var(--accent-text)}
dialog.embeddlg{max-width:640px;width:calc(100% - 32px);border:1px solid var(--border);border-radius:14px;background:var(--card);color:var(--text);padding:20px 22px}dialog.embeddlg::backdrop{background:rgba(15,23,42,.45)}
.embeddlg h2{font-size:18px;margin:0 0 6px}.embeddlg p{font-size:13.5px;color:var(--muted);margin:6px 0 8px}.embeddlg code{font-size:12.5px}.embeddlg .row{display:flex;gap:8px;margin:6px 0 14px}
.embeddlg textarea{width:100%;box-sizing:border-box;font:12.5px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;padding:8px 10px;border:1px solid var(--border);border-radius:8px;background:var(--surface);color:var(--text);resize:vertical}
html.embed header.nav,html.embed .site-foot,html.embed .preview-banner,html.embed .chatwrap .page-head,html.embed .embedlink{display:none}
html.embed .chatwrap{max-width:none;min-height:100vh;padding:0 14px 6px}html.embed .chatlog{padding-top:14px}html.embed .msg{font-size:14.5px;max-width:94%}html.embed .askbar textarea{font-size:14.5px;min-height:42px}
.site-foot{border-top:1px solid var(--border);padding:28px 0 40px;color:var(--muted);font-size:14px}.site-foot .wrap{display:flex;justify-content:space-between;gap:16px;flex-wrap:wrap}
{{ (custom_css or "")|safe }}
</style>
</head>
<body>
{% if preview_banner %}<div class="preview-banner">{{ preview_banner }}</div>{% endif %}
<header class="nav"><div class="wrap">
  <a class="brand" href="{{ r }}index.html">{% if site.logo_url %}<img src="{{ site.logo_url }}" alt="{% if site.logo_only %}{{ site.title }}{% endif %}">{% endif %}{% if not site.logo_only %}<span>{{ site.title }}</span>{% endif %}</a>
  <nav class="links">{% for n in site.nav or [] %}<a href="{{ n.href }}"{% if n.active %} class="on" aria-current="page"{% endif %}>{{ n.label }}</a>{% endfor %}
  {% if theme_toggle %}<button class="theme-btn" type="button" id="theme-btn" aria-label="Switch light or dark mode">&#9680;</button>{% endif %}</nav>
</div></header>
<main>
{% if kind == "blog_index" %}
<div class="wrap narrow">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>{% if intro %}<div class="lede">{{ intro|rich }}</div>{% endif %}</div>
  <div class="posts">
  {% for p in posts %}
    <a class="post-card{% if not p.image %} noimg{% endif %}" href="{{ p.href }}">
      {% if p.image %}<img src="{{ p.image }}" alt="" loading="lazy">{% endif %}
      <div><div class="muted small">{{ p.date_label }}{% if p.author %} · {{ p.author }}{% endif %}</div><h2>{{ p.title }}</h2>{% if p.summary %}<p>{{ p.summary }}</p>{% endif %}{{ tags_list(p.tags) }}</div>
    </a>
  {% endfor %}
  {% if not posts %}<p class="muted">No posts yet.</p>{% endif %}
  </div>
</div>
{% elif kind == "article" %}
<article class="wrap narrow">
  <div class="page-head">{% if post.tags %}<div class="eyebrow">{{ post.tags[0] }}</div>{% endif %}<h1>{{ post.title }}</h1>{% if post.summary %}<p class="lede">{{ post.summary }}</p>{% endif %}
    <div class="byline">{% if post.author %}{{ post.author }} · {% endif %}{{ post.date_label }}</div></div>
  {% if post.image %}<img class="hero-img" src="{{ post.image }}" alt="">{% endif %}
  <div class="prose">{{ post.body|md }}</div>
  {% if post.sources %}<p class="muted small">Sources: {% for s in post.sources %}<a href="{{ s.url }}">{{ s.title or (s.url|host) }}</a>{% if not loop.last %} · {% endif %}{% endfor %}</p>{% endif %}
  <div class="pager"><div>{% if prev %}<a href="{{ prev.href }}">&larr; {{ prev.title }}</a>{% endif %}</div><div>{% if next %}<a href="{{ next.href }}">{{ next.title }} &rarr;</a>{% endif %}</div></div>
</article>
{% elif kind == "directory" %}
<div class="wrap">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>{% if intro %}<div class="lede">{{ intro|rich }}</div>{% endif %}</div>
  <div class="toolbar">
    <input class="search" id="q" type="search" placeholder="Search {{ items|length }} {{ noun or 'items' }}…" aria-label="Search">
    {% if sort_options %}<select class="sort" id="sort" aria-label="Sort">{% for o in sort_options %}<option value="{{ o.key }}">{{ o.label }}</option>{% endfor %}</select>{% endif %}
  </div>
  {% for f in filters or [] %}<div class="toolbar" data-filter="{{ f.key }}"><span class="muted small">{{ f.label }}:</span><button class="chip on" type="button" data-value="">All</button>{% for v in f.options %}<button class="chip" type="button" data-value="{{ v }}">{{ v }}</button>{% endfor %}</div>{% endfor %}
  <div class="cards" id="cards">
  {% for it in items %}
    <{{ "a" if it.href else "div" }} class="card"{% if it.href %} href="{{ it.href }}"{% endif %} data-text="{{ it.search_text }}"{% for f in filters or [] %} data-{{ f.key }}="{{ it.facets[f.key] if it.facets else '' }}"{% endfor %}{% for o in sort_options or [] %} data-sort-{{ o.key }}="{{ it.sort[o.key] if it.sort else '' }}"{% endfor %}>
      {% if it.image %}<img src="{{ it.image }}" alt="" loading="lazy">{% endif %}
      <div class="body">
        <div class="top"><h3>{% if it.rank %}<span class="rank">#{{ it.rank }}</span>{% endif %}{{ it.title }}</h3>{% if it.score_label %}<span class="score">{{ it.score_label }}</span>{% elif it.badge %}<span class="badge">{{ it.badge }}</span>{% endif %}</div>
        {% if it.subtitle %}<div class="muted small">{{ it.subtitle }}</div>{% endif %}
        {% if it.summary %}<div>{{ it.summary|rich }}</div>{% endif %}
        {{ tags_list(it.tags) }}
        {% if it.fields %}<div class="fields">{% for f in it.fields %}<div class="f{% if f.wide %} wide{% endif %}"><div class="l">{{ f.label }}</div><div class="v">{{ f.value }}</div></div>{% endfor %}</div>{% endif %}
      </div>
    </{{ "a" if it.href else "div" }}>
  {% endfor %}
  </div>
  <p class="empty" id="empty">Nothing matches those filters.</p>
</div>
{% elif kind == "detail" %}
<div class="wrap"><div class="detail{% if not item.image %} noimg{% endif %}">
  {% if item.image %}<div><img src="{{ item.image }}" alt=""><div class="prose" style="margin-top:22px">{{ item.body|md }}</div></div>{% endif %}
  <div><div class="muted small"><a href="{{ r }}index.html">&larr; All {{ noun or 'items' }}</a></div>
    <h1 style="margin-top:14px">{% if item.rank %}<span class="rank">#{{ item.rank }}</span>{% endif %}{{ item.title }}</h1>
    {% if item.subtitle %}<p class="lede">{{ item.subtitle }}</p>{% endif %}
    {% if item.badge %}<p><span class="badge">{{ item.badge }}</span></p>{% endif %}
    {{ tags_list(item.tags) }}
    {% if item.fields %}<div class="fields" style="margin-top:20px">{% for f in item.fields %}<div class="f{% if f.wide %} wide{% endif %}"><div class="l">{{ f.label }}</div><div class="v">{{ f.value }}</div></div>{% endfor %}</div>{% endif %}
    {% if item.url %}<p style="margin-top:24px"><a class="btn" href="{{ item.url }}" rel="noopener">Visit &rarr;</a></p>{% endif %}
    {% if not item.image %}<div class="prose" style="margin-top:28px">{{ item.body|md }}</div>{% endif %}
  </div>
</div></div>
{% elif kind == "landing" %}
{% set d = doc or {} %}
<section class="hero"><div class="wrap">
  {% if d.hero and d.hero.eyebrow %}<div class="eyebrow">{{ d.hero.eyebrow }}</div>{% endif %}
  <h1>{{ (d.hero and d.hero.headline) or site.title }}</h1>
  {% if d.hero and d.hero.subhead %}<p class="lede">{{ d.hero.subhead }}</p>{% endif %}
  <div class="ctas">{% if d.hero and d.hero.cta %}<a class="btn" href="{{ d.hero.cta.href }}">{{ d.hero.cta.label }}</a>{% endif %}{% if d.hero and d.hero.secondary %}<a class="btn ghost" href="{{ d.hero.secondary.href }}">{{ d.hero.secondary.label }}</a>{% endif %}</div>
  {% if d.hero and d.hero.image %}<img src="{{ d.hero.image }}" alt="">{% endif %}
</div></section>
{% if d.stats %}<div class="wrap stats">{% for s in d.stats %}<div class="stat center"><div class="v">{{ s.value }}</div><div class="l">{{ s.label }}</div></div>{% endfor %}</div>{% endif %}
{% if d.features %}<section class="band"><div class="wrap center">{% if d.features_title %}<h2>{{ d.features_title }}</h2>{% endif %}{% if d.features_intro %}<p class="lede">{{ d.features_intro }}</p>{% endif %}
  <div class="features" style="text-align:left">{% for f in d.features %}<div class="feature">{% if f.icon %}<div class="icon">{{ f.icon }}</div>{% endif %}<h3>{{ f.title }}</h3><p>{{ f.body|rich }}</p></div>{% endfor %}</div></div></section>{% endif %}
{% for s in d.sections or [] %}<section class="section"><div class="wrap narrow"><h2>{{ s.heading }}</h2><div class="prose">{{ s.body|md }}</div></div></section>{% endfor %}
{% if d.testimonials %}<section class="section"><div class="wrap"><div class="quotes">{% for t in d.testimonials %}<div class="quote"><p>&ldquo;{{ t.quote }}&rdquo;</p><div class="who">{{ t.name }}</div>{% if t.role %}<div class="role">{{ t.role }}</div>{% endif %}</div>{% endfor %}</div></div></section>{% endif %}
{% if d.form %}<section class="band" id="{{ d.form.id or 'signup' }}"><div class="wrap">
  <div class="center"><h2>{{ d.form.title or "Sign up" }}</h2>{% if d.form.intro %}<p class="lede">{{ d.form.intro }}</p>{% endif %}</div>
  <form class="form-card" method="post"{% if d.form.action %} action="{{ d.form.action }}"{% endif %}><div class="form-grid">
  {% for fld in d.form.fields or [] %}
    <div class="{{ 'full' if fld.type == 'textarea' or fld.full else '' }}">
    {% if fld.type == "checkbox" %}<label class="check"><input type="checkbox" name="{{ fld.name }}"{% if fld.required %} required{% endif %}> {{ fld.label }}</label>
    {% else %}<label for="f-{{ fld.name }}">{{ fld.label }}{% if fld.required %} *{% endif %}</label>
      {% if fld.type == "textarea" %}<textarea id="f-{{ fld.name }}" name="{{ fld.name }}"{% if fld.required %} required{% endif %}></textarea>
      {% elif fld.type == "select" %}<select class="in" id="f-{{ fld.name }}" name="{{ fld.name }}"{% if fld.required %} required{% endif %}>{% for o in fld.options or [] %}<option>{{ o }}</option>{% endfor %}</select>
      {% else %}<input id="f-{{ fld.name }}" name="{{ fld.name }}" type="{{ fld.type if fld.type in ['email','tel','number','date'] else 'text' }}"{% if fld.required %} required{% endif %}>{% endif %}
    {% endif %}</div>
  {% endfor %}
  <div class="full"><button class="btn" type="submit"{% if not d.form.action %} disabled title="Set form.action to a form endpoint"{% endif %}>{{ d.form.submit_label or "Submit" }}</button>
  {% if d.form.note %}<p class="muted small" style="margin:10px 0 0">{{ d.form.note }}</p>{% endif %}</div>
  </div></form>
</div></section>{% endif %}
{% if d.faq %}<section class="section"><div class="wrap narrow"><h2>{{ d.faq_title or "Questions" }}</h2><div class="faq">{% for q in d.faq %}<details><summary>{{ q.q }}</summary><p>{{ q.a|rich }}</p></details>{% endfor %}</div></div></section>{% endif %}
{% if d.cta and (d.cta.headline or d.cta.body or d.cta.label) %}<div class="wrap"><div class="cta-band"><h2>{{ d.cta.headline }}</h2>{% if d.cta.body %}<p>{{ d.cta.body }}</p>{% endif %}{% if d.cta.label %}<a class="btn" href="{{ d.cta.href }}">{{ d.cta.label }}</a>{% endif %}</div></div>{% endif %}
{% elif kind == "changelog" %}
<div class="wrap narrow">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or "Changelog" }}</h1>{% if intro %}<div class="lede">{{ intro|rich }}</div>{% endif %}</div>
  <div class="timeline">
  {% for e in entries %}
    <section class="release" id="{{ e.anchor }}"><div><div class="ver">{{ e.version }}</div><div class="date">{{ e.date_label }}</div></div>
      <div>{% if e.title %}<h3>{{ e.title }}</h3>{% endif %}{% if e.summary %}<p class="muted">{{ e.summary|rich }}</p>{% endif %}
      {% for ch in e.changes %}<div class="change">{% if ch.type != 'other' %}<span class="ctype {{ ch.type if ch.type in ['added','fixed','changed','removed','security'] else 'other' }}">{{ ch.type }}</span>{% endif %}<span>{{ ch.text|rich }}</span></div>{% endfor %}</div>
    </section>
  {% endfor %}
  </div>
</div>
{% elif kind == "map" %}
<div class="wrap">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>{% if intro %}<div class="lede">{{ intro|rich }}</div>{% endif %}</div>
  <div class="mapwrap"><div id="map" role="region" aria-label="Map"></div>
    <div class="plist">{% for p in points %}<div class="pitem" data-i="{{ loop.index0 }}"><h3><span class="dot" style="background:{{ p.color or 'var(--accent)' }}"></span>{{ p.title }}</h3>{% if p.subtitle %}<p>{{ p.subtitle }}</p>{% endif %}</div>{% endfor %}</div>
  </div>
  <script type="application/json" id="points">{{ points|json }}</script>
</div>
{% elif kind == "summary" %}
<div class="wrap sumwrap">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>
    <div class="sumper">{{ summary.period }} · to {{ summary.end }}</div>{% if intro %}<div class="lede">{{ intro|rich }}</div>{% endif %}</div>
  <div class="kpis">
  {% for m in summary.metrics %}
    <div class="kpi tone-{{ m.tone }}"><div class="kl">{{ m.label }}</div><div class="kv">{{ m.text }}</div>
      <div class="kd">{% if m.delta %}<span class="chip">{{ "▲" if m.up else ("▼" if m.tone != "flat" else "") }} {{ m.delta }}</span>{% endif %}<span class="kp">was {{ m.prev_text }}</span></div>
      <div class="ks">{{ m.spark|safe }}</div></div>
  {% endfor %}
  </div>
  {% if summary.highlights or writeup %}
  <div class="sumtext">
    {% if summary.highlights %}<h2>What changed</h2><ul class="hl">{% for h in summary.highlights %}<li>{{ h }}</li>{% endfor %}</ul>{% endif %}
    {% if writeup %}<div class="prose">{{ writeup|rich }}</div>{% endif %}
  </div>
  {% endif %}
  {% if summary.tops %}
  <div class="tops">
  {% for tp in summary.tops %}
    <div class="topcard"><h3>{{ tp.title }}</h3>{% if tp.rows %}<table>{% for r in tp.rows %}<tr><td class="tn">{{ loop.index }}</td><td>{{ r.name }}{% if r.move == "new" %} <span class="tag">new</span>{% elif r.move %} <span class="mv {{ r.move }}">{{ "↑" if r.move == "up" else "↓" }}</span>{% endif %}</td><td class="tv">{{ r.text }}</td><td class="tp">was {{ r.prev_text }}</td></tr>{% endfor %}</table>{% else %}<p class="muted">Nothing in this period.</p>{% endif %}</div>
  {% endfor %}
  </div>
  {% endif %}
  {% if links %}
  <div class="golinks">{% for l in links %}<a class="golink" href="{{ l.href }}"><b>{{ l.label }} →</b>{% if l.description %}<span>{{ l.description }}</span>{% endif %}</a>{% endfor %}</div>
  {% endif %}
</div>
{% elif kind == "workbook" %}
<div class="dashwrap wbwrap">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>{% if intro %}<div class="lede">{{ intro|rich }}</div>{% endif %}</div>
  <div id="wb"></div>
  <script type="application/json" id="wbcfg">{{ workbook|json }}</script>
  <script>{{ workbook_js|safe }}</script>
</div>
{% elif kind == "dashboard" %}
<div class="dashwrap">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>{% if intro %}<div class="lede">{{ intro|rich }}</div>{% endif %}</div>
  <div id="dash"></div>
  <script type="application/json" id="dashcfg">{{ dashboard|json }}</script>
  <script type="application/json" id="dashdata">{{ dashboard_data|json }}</script>
  <script>{{ dashboard_js|safe }}</script>
</div>
{% elif kind == "tool" %}
<div class="toolwrap">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>{% if intro %}<div class="lede">{{ intro|md }}</div>{% endif %}</div>
  <form class="toolform" id="toolform" novalidate>
    {%- for it in tool["items"] %}
    {%- if it.group %}<details class="tfgroup"><summary>{{ it.group }}</summary><div class="tfg">{% endif %}
    {%- for f in it.fields %}
    <div class="tf" id="tf_{{ f.name }}">
      {%- if f.type == "checkbox" %}
      <label><input type="checkbox" name="{{ f.name }}"{% if f.default %} checked{% endif %}> {{ f.label }}</label>
      {%- else %}
      <label for="f_{{ f.name }}">{{ f.label }}{% if f.required %}<span class="req">*</span>{% endif %}</label>
      {%- if f.type == "file" %}
      <div class="drop" id="drop_{{ f.name }}" tabindex="0"><b>Drop a file here</b> or click to choose{% if f.accept %} ({{ f.accept }}){% endif %}<div class="dropname"></div></div>
      <input type="file" id="f_{{ f.name }}" name="{{ f.name }}" data-kind="file"{% if f.accept %} accept="{{ f.accept }}"{% endif %} hidden>
      {%- elif f.type == "select" %}
      <select id="f_{{ f.name }}" name="{{ f.name }}">{% for o in f.options %}<option value="{{ o.value }}"{% if o.value == f.default %} selected{% endif %}>{{ o.label }}</option>{% endfor %}</select>
      {%- elif f.type in ("date", "number") %}
      <input type="{{ f.type }}" id="f_{{ f.name }}" name="{{ f.name }}" {% if f.type == "date" %}data-day="{{ f.default }}"{% else %}step="any" value="{{ f.default }}" placeholder="{{ f.placeholder }}"{% endif %}>
      {%- elif f.type == "textarea" %}
      <textarea id="f_{{ f.name }}" name="{{ f.name }}" placeholder="{{ f.placeholder }}">{{ f.default }}</textarea>
      {%- else %}
      <input type="{% if f.type == 'secret' %}password{% elif f.type == 'url' %}url{% else %}text{% endif %}" id="f_{{ f.name }}" name="{{ f.name }}" value="{{ f.default }}" placeholder="{{ f.placeholder }}" autocomplete="{% if f.type == 'secret' %}new-password{% else %}off{% endif %}">
      {%- endif %}
      {%- endif %}
      {% if f.help %}<div class="help">{{ f.help|rich }}</div>{% endif %}
    </div>
    {%- endfor %}
    {%- if it.group %}</div></details>{% endif %}
    {%- endfor %}
    <div><button class="btn" type="submit" id="toolsubmit">{{ tool.submit_label }}</button> <span class="toolerr" id="toolerr" aria-live="polite"></span></div>
    <div class="toolnote">{{ tool.privacy_note|rich }}</div>
  </form>
  <section class="runbox" id="runbox" hidden aria-live="polite">
    <a class="backlink" id="newrun" href="?">&larr; New run</a>
    <div class="runhead"><div><span class="runstate" id="runstate">Starting…</span> <span class="toolnote" id="runtime"></span></div><a id="runlink" class="toolnote" target="_blank" rel="noopener" hidden>Open the run in Dagster</a></div>
    <div class="pbar" id="pbar" hidden role="progressbar" aria-valuemin="0" aria-valuemax="100"><div></div></div>
    <div id="report"></div>
    <div class="runactions" id="runactions" hidden><a class="btn" id="dl">{{ tool.result_label }}</a><button type="button" class="linkbtn" id="del">Delete the result now</button><span class="toolnote" id="delnote"></span></div>
    <details id="logwrap"{% if not tool.rows %} open{% endif %}><summary class="toolnote">Progress</summary><div class="runlog" id="runlog"></div></details>
  </section>
  <script type="application/json" id="toolcfg">{{ tool|json }}</script>
</div>
{% elif kind == "hitl" %}
<div class="hitlwrap">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>{% if intro %}<div class="lede">{{ intro|md }}</div>{% endif %}<div class="hitlme" id="hitlme"></div></div>
  <div class="hitltabs"><button type="button" class="chip on" data-tab="pending" id="tab-pending">Waiting</button><button type="button" class="chip" data-tab="decided" id="tab-decided">Decided</button><span class="toolnote" id="hitlnote" aria-live="polite"></span></div>
  <div id="hitllist" aria-live="polite"><p class="muted">Loading…</p></div>
  <script type="application/json" id="hitlcfg">{{ hitl|json }}</script>
</div>
{% elif kind == "chat" %}
<div class="chatwrap">
  <div class="page-head">{% if site.tagline %}<div class="eyebrow">{{ site.tagline }}</div>{% endif %}<h1>{{ page.title or site.title }}</h1>{% if intro %}<div class="lede">{{ intro|rich }}</div>{% endif %}
    {%- if chat.embed %}<button type="button" class="embedlink" id="embedbtn">Embed this chat</button>{% endif %}</div>
  <div class="chatlog" id="chatlog" aria-live="polite">{% if chat.welcome %}<div class="msg bot">{{ chat.welcome|md }}</div>{% endif %}</div>
  {% if chat.examples %}<div class="examples" id="examples">{% for q in chat.examples %}<button type="button" class="chip" data-q="{{ q }}">{{ q }}</button>{% endfor %}</div>{% endif %}
  <div class="sharebar" id="sharebar" hidden><button type="button" class="chip" id="copymd">Copy as Markdown</button>{% if chat.share %}<button type="button" class="chip" id="sharebtn">Share link</button>{% endif %}<span class="sharenote" id="sharenote" aria-live="polite"></span>
    <div class="sharelink" id="sharelink" hidden><input id="shareurl" readonly aria-label="Share link"><button type="button" class="chip" id="sharecopy">Copy</button><button type="button" class="chip" id="shareoff">Stop sharing</button></div></div>
  <form class="askbar" id="askform"><textarea id="q" rows="1" maxlength="{{ chat.max_question_chars }}" placeholder="{{ chat.placeholder }}" aria-label="Your question"></textarea>
    <button class="btn" type="submit" id="askbtn">Ask</button></form>
  {%- if chat.embed %}
  <dialog class="embeddlg" id="embeddlg" aria-labelledby="embedh"><h2 id="embedh">Embed this chat</h2>
    <p>A launcher button that opens a side panel. Paste it before <code>&lt;/body&gt;</code>. Options: <code>data-position</code> (right or left), <code>data-title</code>, <code>data-accent</code>, <code>data-open</code> (true opens it on load) and <code>data-width</code> (e.g. 480px).</p>
    <textarea id="embedjs" rows="3" readonly aria-label="Launcher snippet"></textarea><div class="row"><button type="button" class="chip" data-copy="embedjs">Copy</button></div>
    <p>Or a plain iframe, sized by your page:</p>
    <textarea id="embedframe" rows="3" readonly aria-label="Iframe snippet"></textarea><div class="row"><button type="button" class="chip" data-copy="embedframe">Copy</button></div>
    <p>It works only on <span id="embedwhere"></span>, the sites in <code>chat.embed_allowed_origins</code>.</p>
    <form method="dialog"><button class="btn" type="submit">Done</button></form></dialog>
  {%- endif %}
  <script type="application/json" id="chatcfg">{{ chat|json }}</script>
  {% if chart_js %}<script>window.ChartData = (function () { {{ chart_js|safe }}
    return { bucketRecords: bucketRecords, categoryCounts: categoryCounts, fieldValues: fieldValues }; })();</script>{% endif %}
</div>
{% endif %}
</main>
<footer class="site-foot"><div class="wrap"><div>{% if site.footer %}{{ site.footer|rich }}{% else %}&copy; {{ site.title }}{% endif %}</div>{% if generated_at %}<div>Updated {{ generated_at }}</div>{% endif %}</div></footer>
{% if kind == "map" %}<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>{% endif %}
{% if kind == "directory" or kind == "map" or theme_toggle %}
<script>
(function () {
  var btn = document.getElementById("theme-btn");
  if (btn) btn.addEventListener("click", function () {
    var root = document.documentElement;
    var cur = root.getAttribute("data-theme") ||
      ({{ "true" if theme == "auto" else "false" }} && window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "{{ base }}");
    var next = cur === "dark" ? "light" : "dark";
    root.setAttribute("data-theme", next);
    try { localStorage.setItem("site-theme", next); } catch (e) {}
  });
  var cards = document.getElementById("cards");
  if (cards) {
    var q = document.getElementById("q"), sort = document.getElementById("sort"), empty = document.getElementById("empty");
    var active = {};
    var apply = function () {
      var term = (q.value || "").toLowerCase().trim(), shown = 0;
      Array.prototype.forEach.call(cards.children, function (el) {
        var ok = !term || (el.getAttribute("data-text") || "").indexOf(term) !== -1;
        Object.keys(active).forEach(function (k) {
          if (active[k] && ("|" + (el.getAttribute("data-" + k) || "") + "|").indexOf("|" + active[k] + "|") === -1) ok = false;
        });
        el.style.display = ok ? "" : "none"; if (ok) shown++;
      });
      empty.style.display = shown ? "none" : "block";
    };
    q.addEventListener("input", apply);
    document.querySelectorAll("[data-filter]").forEach(function (bar) {
      bar.addEventListener("click", function (ev) {
        var b = ev.target.closest(".chip"); if (!b) return;
        bar.querySelectorAll(".chip").forEach(function (x) { x.classList.remove("on"); }); b.classList.add("on");
        active[bar.getAttribute("data-filter")] = b.getAttribute("data-value"); apply();
      });
    });
    if (sort) sort.addEventListener("change", function () {
      var k = sort.value, els = Array.prototype.slice.call(cards.children);
      els.sort(function (a, b) {
        var x = a.getAttribute("data-sort-" + k) || "", y = b.getAttribute("data-sort-" + k) || "";
        var nx = parseFloat(x), ny = parseFloat(y);
        if (!isNaN(nx) && !isNaN(ny)) return k.indexOf("asc") !== -1 ? nx - ny : ny - nx;
        return x.localeCompare(y);
      });
      els.forEach(function (el) { cards.appendChild(el); });
    });
  }
  var mapEl = document.getElementById("map");
  if (mapEl && window.L) {
    var pts = JSON.parse(document.getElementById("points").textContent);
    var map = L.map(mapEl, {scrollWheelZoom: false});
    L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {maxZoom: 18, attribution: "&copy; OpenStreetMap contributors"}).addTo(map);
    var accent = getComputedStyle(document.documentElement).getPropertyValue("--accent").trim();
    var markers = pts.map(function (p) {
      var m = L.circleMarker([p.lat, p.lon], {radius: 8, color: "#fff", weight: 2, fillColor: p.color || accent, fillOpacity: .95}).addTo(map);
      var box = document.createElement("div");
      var h = document.createElement("strong"); h.textContent = p.title; box.appendChild(h);
      if (p.subtitle) { var s = document.createElement("div"); s.textContent = p.subtitle; box.appendChild(s); }
      if (p.body) { var t = document.createElement("div"); t.style.marginTop = "4px"; t.textContent = p.body; box.appendChild(t); }
      if (p.url) { var a = document.createElement("a"); a.href = p.url; a.textContent = "Details"; a.rel = "noopener"; box.appendChild(a); }
      m.bindPopup(box); return m;
    });
    if (markers.length) map.fitBounds(L.featureGroup(markers).getBounds().pad(0.15)); else map.setView([20, 0], 2);
    document.querySelectorAll(".pitem").forEach(function (el) {
      el.addEventListener("click", function () { var m = markers[+el.getAttribute("data-i")]; map.setView(m.getLatLng(), 12); m.openPopup(); });
    });
  }
})();
</script>
{% endif %}
{% if kind == "hitl" %}
<script>
(function () {
  var cfg = JSON.parse(document.getElementById("hitlcfg").textContent), api = "{{ r }}api/hitl";
  var list = document.getElementById("hitllist"), note = document.getElementById("hitlnote"), meEl = document.getElementById("hitlme");
  var tab = "pending", data = null, drafts = {}, sending = false;
  var LABEL = {approved: "Approved", rejected: "Rejected", pending: "Waiting", resolved_elsewhere: "Answered in another channel",
               withdrawn: "Withdrawn", stale: "Stale (asked again)", expired: "Expired"};
  var VERB = {approve: "approved", reject: "rejected", requested: "requested", reopened: "asked again", applied: "written to Dagster",
              timeout: "timed out", resolved_elsewhere: "answered in another channel", withdrawn: "withdrawn", stale: "marked stale"};
  function el(tag, cls, text) { var e = document.createElement(tag); if (cls) e.className = cls; if (text != null) e.textContent = text; return e; }
  function ago(iso) {
    if (!iso) return ""; var s = Math.round((Date.now() - Date.parse(iso)) / 1000);
    if (s < 60) return "just now"; if (s < 3600) return Math.round(s / 60) + " min ago"; if (s < 86400) return Math.round(s / 3600) + " h ago";
    return Math.round(s / 86400) + " d ago";
  }
  function when(iso) { return iso ? new Date(iso).toLocaleString() : ""; }
  function due(iso) {
    var ms = Date.parse(iso) - Date.now(), h = Math.abs(ms) / 3600000;
    var t = h < 1 ? Math.round(h * 60) + " min" : h < 48 ? Math.round(h) + " h" : Math.round(h / 24) + " d";
    return ms < 0 ? {text: "deadline passed " + t + " ago", cls: "late"} : {text: "due in " + t, cls: h < 4 ? "due" : ""};
  }
  function pretty(r) {
    if (r.context_format !== "json") return r.context || "";
    try { return JSON.stringify(JSON.parse(r.context), null, 2); } catch (e) { return r.context || ""; }
  }
  function typing() { var a = document.activeElement; return a && list.contains(a) && (a.tagName === "TEXTAREA" || a.tagName === "INPUT"); }
  function load(force) {
    if (!force && (typing() || sending)) return;
    fetch(api, {credentials: "same-origin"}).then(function (r) {
      return r.json().catch(function () { return {error: "api/hitl returned " + r.status + " (it runs on Vercel, next to this page)"}; });
    }).then(function (b) {
      if (b.error) { note.textContent = b.error; if (!data) list.innerHTML = ""; return; }
      data = b; note.textContent = ""; paint();
    }).catch(function (e) { note.textContent = "Couldn't load the queue: " + e.message; });
  }
  function meta(r) {
    var m = el("div", "hmeta");
    m.appendChild(el("span", "", r.source + (r.partition_key ? " · " + r.partition_key : "")));
    m.appendChild(el("span", "", "asked " + ago(r.created_at)));
    if (r.status === "pending" && r.deadline) { var d = due(r.deadline); m.appendChild(el("span", d.cls, d.text)); }
    var n = r.events.filter(function (e) { return e.action === "approve"; }).length;
    if (r.status === "pending") m.appendChild(el("span", "", n + " of " + (r.required_approvers || 1) + " approval" + ((r.required_approvers || 1) > 1 ? "s" : "")));
    if (r.run_url) { var a = el("a", "", "Open the run"); a.href = r.run_url; a.target = "_blank"; a.rel = "noopener"; m.appendChild(a); }
    return m;
  }
  function body(c, r) {
    if (r.question) c.appendChild(el("div", "hq", r.question));
    if (r.context) {
      var d = el("details"), s = el("summary", "", r.kind === "agentic" ? "What the step would do" : "Context");
      if (r.status === "pending" && r.context.length < 4000) d.open = true;
      d.appendChild(s); d.appendChild(el("pre", "hctx", pretty(r))); c.appendChild(d);
    }
  }
  function votes(c, r) {
    var vs = r.events.filter(function (e) { return e.action === "approve" || e.action === "reject"; });
    if (!vs.length) return;
    var ul = el("ul", "hvotes");
    vs.forEach(function (v) { ul.appendChild(el("li", "", v.actor + " " + VERB[v.action] + " " + ago(v.at) + (v.reason ? " — " + v.reason : ""))); });
    c.appendChild(ul);
  }
  function field(id, key, dflt) { var k = id + "|" + key; return k in drafts ? drafts[k] : dflt; }
  function keep(input, id, key) { input.addEventListener("input", function () { drafts[id + "|" + key] = input.type === "radio" ? input.value : input.value; }); }
  function form(c, r) {
    var f = el("form", "hform"); f.noValidate = true;
    if (r.choices && r.choices.length) {
      f.appendChild(el("label", "", "Your choice"));
      var g = el("div", "hchoices"), cur = field(r.id, "answer", "");
      r.choices.forEach(function (o) {
        var l = el("label"), i = document.createElement("input"); i.type = "radio"; i.name = "answer"; i.value = o.value; i.checked = cur === o.value;
        i.addEventListener("change", function () { drafts[r.id + "|answer"] = o.value; });
        l.appendChild(i); l.appendChild(document.createTextNode(o.label)); g.appendChild(l);
      });
      f.appendChild(g);
    } else if (r.answer_mode && r.answer_mode !== "none") {
      f.appendChild(el("label", "", r.answer_mode === "required" ? "Your answer (needed to approve)" : "Your answer (optional)"));
      var t = el("textarea"); t.name = "answer"; t.value = field(r.id, "answer", ""); keep(t, r.id, "answer"); f.appendChild(t);
    }
    if (r.allow_edit) {
      f.appendChild(el("label", "", "Edit before approving (what goes downstream)"));
      var e = el("textarea", "hedit"); e.name = "edited_output"; e.value = field(r.id, "edited_output", pretty(r)); keep(e, r.id, "edited_output"); f.appendChild(e);
    }
    f.appendChild(el("label", "", "Reason (kept in the audit trail)"));
    var why = document.createElement("input"); why.type = "text"; why.name = "reason"; why.maxLength = 2000; why.value = field(r.id, "reason", "");
    keep(why, r.id, "reason"); f.appendChild(why);
    var b = el("div", "hbtns"), ok = el("button", "btn", "Approve"), no = el("button", "btn reject", "Reject"), err = el("span", "herr");
    ok.type = "button"; no.type = "button";
    ok.addEventListener("click", function () { send(r, "approve", f, err, [ok, no]); });
    no.addEventListener("click", function () { send(r, "reject", f, err, [ok, no]); });
    b.appendChild(ok); b.appendChild(no); b.appendChild(err); f.appendChild(b);
    c.appendChild(f);
  }
  function send(r, action, f, err, btns) {
    var picked = f.querySelector("input[name=answer]:checked"), ans = f.querySelector("textarea[name=answer]"), ed = f.querySelector("textarea[name=edited_output]");
    var payload = {id: r.id, action: action, reason: f.querySelector("input[name=reason]").value};
    if (picked) payload.answer = picked.value; else if (ans) payload.answer = ans.value;
    if (ed && action === "approve" && ed.value !== pretty(r)) payload.edited_output = ed.value;
    err.textContent = ""; sending = true; btns.forEach(function (x) { x.disabled = true; });
    fetch(api, {method: "POST", credentials: "same-origin", headers: {"Content-Type": "application/json"}, body: JSON.stringify(payload)})
      .then(function (res) { return res.json().catch(function () { return {error: "HTTP " + res.status}; }); })
      .then(function (b) {
        sending = false; btns.forEach(function (x) { x.disabled = false; });
        if (b.error) { err.textContent = b.error; return; }
        ["answer", "edited_output", "reason"].forEach(function (k) { delete drafts[r.id + "|" + k]; });
        note.textContent = b.status === "pending" ? "Vote recorded: " + b.votes + " of " + b.required + " so far." :
          "Decision recorded: " + LABEL[b.status].toLowerCase() + ". Dagster picks it up on its next check.";
        load(true);
      }).catch(function (e) { sending = false; btns.forEach(function (x) { x.disabled = false; }); err.textContent = e.message; });
  }
  function pendingCard(r) {
    var c = el("article", "hcard"); c.appendChild(el("h3", "", r.title || r.id)); c.appendChild(meta(r)); body(c, r); votes(c, r);
    if (r.can_vote) form(c, r);
    else c.appendChild(el("p", "muted small", r.my_vote ? "You " + VERB[r.my_vote] + " this; waiting for more votes." :
      data.me ? "You are not a reviewer for this request." : "Sign in to decide."));
    return c;
  }
  function decidedCard(r) {
    var c = el("article", "hcard"), h = el("h3", "", r.title || r.id), st = el("span", "hstatus " + r.status, LABEL[r.status] || r.status);
    h.appendChild(st); c.appendChild(h);
    var m = el("div", "hmeta");
    m.appendChild(el("span", "", r.source + (r.partition_key ? " · " + r.partition_key : "")));
    if (r.decided_by) m.appendChild(el("span", "", "by " + r.decided_by.split(",").join(", ")));
    if (r.decided_at) m.appendChild(el("span", "", when(r.decided_at)));
    m.appendChild(el("span", "", r.applied_at ? "applied in Dagster" : "waiting for Dagster to pick it up"));
    c.appendChild(m);
    if (r.reason) c.appendChild(el("div", "hq", r.reason));
    if (r.answer) c.appendChild(el("div", "hq", "Answer: " + r.answer));
    if (r.edited_output) { var d = el("details"); d.appendChild(el("summary", "", "Edited version")); d.appendChild(el("pre", "hctx", r.edited_output)); c.appendChild(d); }
    body(c, r);
    var t = el("details"); t.appendChild(el("summary", "", "Audit trail (" + r.events.length + ")"));
    var ol = el("ol", "htrail");
    r.events.forEach(function (e) {
      ol.appendChild(el("li", "", when(e.at) + " · " + (e.actor || "") + " " + (VERB[e.action] || e.action) + (e.channel && e.channel !== "dagster" ? " (" + e.channel + ")" : "") +
        (e.answer ? " · answer: " + e.answer : "") + (e.edited_output ? " · with an edit" : "") + (e.reason ? " — " + e.reason : "")));
    });
    t.appendChild(ol); c.appendChild(t);
    return c;
  }
  function paint() {
    meEl.textContent = data.me ? "Signed in as " + data.me + (data.can_review ? "" : " (you can read but not decide here)") :
      "Not signed in: you can read the queue but not decide (publish with static_site_publish vercel_signin).";
    var pend = data.requests.filter(function (r) { return r.status === "pending"; }), done = data.requests.filter(function (r) { return r.status !== "pending"; });
    done.sort(function (a, b) { return String(b.decided_at || b.updated_at).localeCompare(String(a.decided_at || a.updated_at)); });
    pend.sort(function (a, b) { return String(a.deadline || "9").localeCompare(String(b.deadline || "9")) || String(a.created_at).localeCompare(String(b.created_at)); });
    document.getElementById("tab-pending").textContent = "Waiting (" + pend.length + ")";
    document.getElementById("tab-decided").textContent = "Decided (" + done.length + ")";
    var rows = tab === "pending" ? pend : done;
    list.innerHTML = "";
    if (!rows.length) list.appendChild(el("p", "muted", tab === "pending" ? "Nothing is waiting for a decision." : "No decisions in the last " + cfg.history_days + " days."));
    rows.forEach(function (r) { list.appendChild(tab === "pending" ? pendingCard(r) : decidedCard(r)); });
  }
  Array.prototype.forEach.call(document.querySelectorAll(".hitltabs .chip"), function (b) {
    b.addEventListener("click", function () {
      tab = b.getAttribute("data-tab");
      Array.prototype.forEach.call(document.querySelectorAll(".hitltabs .chip"), function (x) { x.classList.toggle("on", x === b); });
      if (data) paint();
    });
  });
  setInterval(function () { if (!document.hidden) load(false); }, Math.max(5, cfg.refresh_seconds) * 1000);
  load(true);
})();
</script>
{% endif %}
{% if kind == "tool" %}
<script>
(function () {
  var cfg = JSON.parse(document.getElementById("toolcfg").textContent), api = "{{ r }}api/tool";
  var form = document.getElementById("toolform"), err = document.getElementById("toolerr"), submit = document.getElementById("toolsubmit");
  var box = document.getElementById("runbox"), state = document.getElementById("runstate"), logEl = document.getElementById("runlog");
  var report = document.getElementById("report"), actions = document.getElementById("runactions"), runtime = document.getElementById("runtime");
  var files = {};
  function fieldValue(name) {
    var el = form.elements[name]; if (!el) return "";
    return el.type === "checkbox" ? (el.checked ? "true" : "false") : String(el.value);
  }
  function shown(f) {
    var w = f.show_when || {};
    return Object.keys(w).every(function (k) { return w[k].indexOf(fieldValue(k)) >= 0; });
  }
  function applyShow() {
    cfg.fields.forEach(function (f) { var d = document.getElementById("tf_" + f.name); if (d) d.hidden = !shown(f); });
    Array.prototype.forEach.call(form.querySelectorAll(".tfgroup"), function (g) {
      g.hidden = !g.querySelector(".tf:not([hidden])");
    });
  }
  // A date field starts on a fixed day, or on today / today-30 / today+7 where the visitor is.
  form.querySelectorAll("[data-day]").forEach(function (el) {
    var d = el.getAttribute("data-day"), m = /^today\s*([+-]\s*\d+)?$/.exec(d);
    if (m) {
      var t = new Date(); t.setDate(t.getDate() + (m[1] ? Number(m[1].replace(/\s/g, "")) : 0));
      d = t.getFullYear() + "-" + ("0" + (t.getMonth() + 1)).slice(-2) + "-" + ("0" + t.getDate()).slice(-2);
    }
    el.value = d;
  });
  form.addEventListener("change", applyShow); applyShow();
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"]/g, function (c) { return {"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]; }); }
  document.querySelectorAll("input[data-kind=file]").forEach(function (inp) {
    var drop = document.getElementById("drop_" + inp.name), label = drop.querySelector(".dropname");
    function take(f) { if (!f) return; if (f.size > cfg.max_upload_mb * 1048576) { err.textContent = "That file is over " + cfg.max_upload_mb + " MB; use a URL instead."; return; }
      files[inp.name] = f; label.textContent = f.name + " (" + Math.ceil(f.size / 1024) + " KB)"; err.textContent = ""; }
    drop.addEventListener("click", function () { inp.click(); });
    drop.addEventListener("keydown", function (e) { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); inp.click(); } });
    inp.addEventListener("change", function () { take(inp.files[0]); });
    drop.addEventListener("dragover", function (e) { e.preventDefault(); drop.classList.add("over"); });
    drop.addEventListener("dragleave", function () { drop.classList.remove("over"); });
    drop.addEventListener("drop", function (e) { e.preventDefault(); drop.classList.remove("over"); take(e.dataTransfer.files[0]); });
  });
  function call(url, opts) {
    return fetch(url, opts).then(function (r) { return r.json().catch(function () { return {}; }).then(function (b) { if (!r.ok) throw new Error(b.error || ("HTTP " + r.status)); return b; }); });
  }
  form.addEventListener("submit", function (e) {
    e.preventDefault(); err.textContent = "";
    var values = {}, missing = [];
    cfg.fields.forEach(function (f) {
      var el = form.elements[f.name]; if (!el || f.type === "file" || !shown(f)) return;
      values[f.name] = f.type === "checkbox" ? (el.checked ? "true" : "false") : el.value.trim();
    });
    var fileField = cfg.fields.filter(function (f) { return f.type === "file"; })[0], urlField = cfg.fields.filter(function (f) { return f.type === "url"; })[0];
    var file = fileField && files[fileField.name], url = urlField && values[urlField.name];
    var inputRequired = cfg.fields.some(function (f) { return (f.type === "file" || f.type === "url") && f.required; });
    if (inputRequired && !file && !url) missing.push(fileField && urlField ? "a file or a URL" : (fileField ? fileField.label : urlField.label));
    cfg.fields.forEach(function (f) { if (f.required && f.type !== "file" && f.type !== "url" && shown(f) && !values[f.name]) missing.push(f.label); });
    var odd = cfg.fields.filter(function (f) { var el = form.elements[f.name]; return shown(f) && el && el.validity && el.validity.badInput; })[0];
    if (odd) { err.textContent = odd.label + (odd.type === "date" ? " isn't a full date" : " isn't a number"); return; }
    if (missing.length) { err.textContent = "Needed: " + missing.join(", "); return; }
    submit.disabled = true; submit.textContent = file ? "Uploading…" : "Starting…";
    var up = file ? call(api + "?op=upload", { method: "POST", headers: { "Content-Type": "application/octet-stream", "X-Filename": file.name }, body: file }) : Promise.resolve({});
    up.then(function (u) { return call(api, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ fields: values, input: u.input || "" }) }); })
      .then(function (r) {
        cfgSecretsClear(); try { localStorage.setItem("tool_last_run", r.run_id); } catch (x) {}
        history.pushState(null, "", "?run=" + r.run_id); watch(r.run_id);
      })
      .catch(function (x) { err.textContent = x.message; })
      .then(function () { submit.disabled = false; submit.textContent = cfg.submit_label; });
  });
  function cfgSecretsClear() { cfg.fields.forEach(function (f) { if (f.type === "secret" && form.elements[f.name]) form.elements[f.name].value = ""; }); }
  var timer = null;
  function watch(runId) {
    if (timer) clearTimeout(timer);
    showRun(true); logEl.textContent = ""; report.innerHTML = ""; actions.hidden = true; state.className = "runstate"; state.textContent = "Queued…";
    var cursor = null, t0 = Date.now(), done = false, stepFrac = 0, pbar = document.getElementById("pbar");
    pbar.hidden = true; pbar.firstChild.style.width = "0"; watch.lastDone = 0;
    // Progress = finished steps (a chain of assets) plus the current step's own `progress: N%` / `progress: 3/10` log lines.
    function setBar(pct) { pbar.hidden = false; pct = Math.max(0, Math.min(100, pct)); pbar.firstChild.style.width = pct + "%"; pbar.setAttribute("aria-valuenow", Math.round(pct)); }
    document.getElementById("dl").href = api + "?download=" + runId;
    document.getElementById("del").onclick = function () {
      call(api + "?op=delete", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ run_id: runId }) })
        .then(function () { document.getElementById("delnote").textContent = "Deleted."; document.getElementById("dl").removeAttribute("href"); })
        .catch(function (x) { document.getElementById("delnote").textContent = x.message; });
    };
    function tick() {
      call(api + "?run_id=" + runId + (cursor ? "&after=" + encodeURIComponent(cursor) : ""))
        .then(function (s) {
          if (box.hidden) return;                       // left the run view while this poll was in flight
          cursor = s.cursor || cursor;
          (s.logs || []).forEach(function (l) {
            var pm = /^progress:\s*(?:(\d+(?:\.\d+)?)%|(\d+)\s*\/\s*(\d+))/.exec(l.msg);
            if (pm) { stepFrac = pm[1] != null ? pm[1] / 100 : (+pm[3] ? pm[2] / pm[3] : 0); return; }
            logEl.textContent += new Date(l.t).toLocaleTimeString() + "  " + l.msg + "\n";
          });
          if (s.steps) {
            if (s.steps.done > (watch.lastDone || 0)) stepFrac = 0;
            watch.lastDone = s.steps.done;
            if (s.steps.total > 1 || stepFrac > 0 || s.status === "SUCCESS") setBar(100 * (Math.min(s.steps.done, s.steps.total) + (s.steps.done < s.steps.total ? stepFrac : 0)) / s.steps.total);
          }
          logEl.scrollTop = logEl.scrollHeight;
          if (s.run_url) { var a = document.getElementById("runlink"); a.href = s.run_url; a.hidden = false; }
          var labels = { QUEUED: "Queued…", NOT_STARTED: "Starting…", STARTING: "Starting…", STARTED: "Running…", SUCCESS: "Done", FAILURE: "Failed", CANCELED: "Canceled", CANCELING: "Canceling…" };
          state.textContent = labels[s.status] || s.status;
          runtime.textContent = Math.round((Date.now() - t0) / 1000) + "s";
          if (s.report) drawReport(s.report, s.skill, s.skill_commit);
          else if (cfg.rows && s.status === "SUCCESS") drawRows(s.rows, s.total);
          done = ["SUCCESS", "FAILURE", "CANCELED"].indexOf(s.status) >= 0;
          if (done) {
            state.className = "runstate " + (s.status === "SUCCESS" ? "ok" : "bad");
            if (s.result && !cfg.rows) actions.hidden = false; // rows have their own download, once there are some
            if (cfg.rows && s.status !== "SUCCESS") report.innerHTML = "<p>" + (s.status === "CANCELED" ? "This was stopped before it finished." : "This didn't work, so there are no rows to show. Try again in a few minutes. If it keeps happening, tell whoever sent you this page.") + "</p>";
          } else if (Date.now() - t0 < cfg.timeout_minutes * 60000) timer = setTimeout(tick, 3000);
        })
        .catch(function (x) { state.textContent = x.message; if (Date.now() - t0 < cfg.timeout_minutes * 60000) timer = setTimeout(tick, 6000); });
    }
    tick();
  }
  // Any job's report: {title, summary, counts, checks: [{name, passed, detail}], columns, rows: [{status, ...}],
  // status_tones: {<status>: good|warn|bad}}. Common status words get a colour without status_tones.
  var TONES = { good: ["ok", "passed", "pass", "success", "succeeded", "converted", "done", "complete", "completed", "clean", "valid", "matched", "fixed"],
                warn: ["warning", "warn", "stubbed", "partial", "skipped", "degraded", "review", "needs review", "unknown"],
                bad: ["failed", "fail", "error", "errored", "invalid", "rejected", "missing", "not converted"] };
  function tone(v, rep) {
    var k = String(v == null ? "" : v).toLowerCase(), o = rep.status_tones || {};
    if (o[v] || o[k]) return "tone-" + (o[v] || o[k]);
    for (var t in TONES) if (TONES[t].indexOf(k) >= 0) return "tone-" + t;
    return "";
  }
  function drawReport(rep, skill, commit) {
    var h = "";
    if (rep.title) h += "<h3>" + esc(rep.title) + "</h3>";
    if (skill || commit) h += '<div class="toolnote">' + esc(skill || "") + (commit ? " at " + esc(String(commit).slice(0, 12)) : "") + "</div>";
    if (rep.summary) h += '<div class="rsummary">' + String(rep.summary).split(/\n{2,}/).map(function (p) { return "<p>" + esc(p) + "</p>"; }).join("") + "</div>";
    if (rep.counts) {
      h += '<div class="counts">';
      Object.keys(rep.counts).forEach(function (k) { h += '<div class="count ' + tone(k, rep) + '"><b>' + esc(rep.counts[k]) + "</b>" + esc(k) + "</div>"; });
      h += "</div>";
    }
    if (Array.isArray(rep.checks) && rep.checks.length) h += '<div class="checks">' + rep.checks.map(function (c) {
      return '<span class="check" title="' + esc(c.detail || "") + '">' + esc(c.name) + ': <b class="' + (c.passed ? "tone-good" : "tone-bad") + '">' + (c.passed ? "passed" : "failed") + "</b></span>"; }).join("") + "</div>";
    var rows = rep.rows || [];
    if (rows.length) {
      var cols = rep.columns || Object.keys(rows[0]);
      var statuses = []; rows.forEach(function (r) { if (r.status && statuses.indexOf(r.status) < 0) statuses.push(r.status); });
      h += '<div class="rfilter">' + (statuses.length > 1 ? '<button type="button" class="chip on" data-st="">All ' + rows.length + "</button>" + statuses.map(function (s) {
        return '<button type="button" class="chip" data-st="' + esc(s) + '">' + esc(s) + " " + rows.filter(function (r) { return r.status === s; }).length + "</button>"; }).join("") : "") + "</div>";
      h += '<div class="rtable"><table><thead><tr>' + cols.map(function (c) { return "<th>" + esc(c) + "</th>"; }).join("") + "</tr></thead><tbody>";
      rows.forEach(function (r) {
        h += '<tr data-st="' + esc(r.status || "") + '">' + cols.map(function (c) {
          var v = r[c];
          if (Array.isArray(v)) {
            var ul = "<ul>" + v.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul>";
            return "<td>" + (!v.length ? "" : v.length <= 2 ? ul : "<details><summary>" + v.length + " notes</summary>" + ul + "</details>") + "</td>";
          }
          return '<td class="' + (c === "status" ? tone(v, rep) : "") + '">' + esc(v) + "</td>";
        }).join("") + "</tr>";
      });
      h += "</tbody></table></div>";
    }
    report.innerHTML = h;
    report.querySelectorAll(".rfilter .chip").forEach(function (b) {
      b.addEventListener("click", function () {
        var st = b.getAttribute("data-st");
        report.querySelectorAll(".rfilter .chip").forEach(function (o) { o.classList.toggle("on", o === b); });
        report.querySelectorAll("tbody tr").forEach(function (tr) { tr.hidden = st && tr.getAttribute("data-st") !== st; });
      });
    });
  }
  // rows_from: the rows this run made, as a table and a CSV file. The file is made here, from the exact values.
  function drawRows(rows, total) {
    if (!Array.isArray(rows)) { report.innerHTML = '<p class="toolnote">It finished, but this run has no table to show.</p>'; return; }
    if (!rows.length) { report.innerHTML = "<p>Nothing matched. Go back and change what you asked for.</p>"; return; }
    var cols = cfg.columns.length ? cfg.columns : Object.keys(rows[0]), midnight = /^(\d{4}-\d{2}-\d{2})T00:00:00(\.0+)?$/;
    // A column of plain dates arrives with a midnight on each.
    var days = cols.filter(function (c) { return rows.some(function (r) { return r[c] != null; }) && rows.every(function (r) { return r[c] == null || midnight.test(r[c]); }); });
    if (days.length) rows = rows.map(function (r) { r = Object.assign({}, r); days.forEach(function (c) { if (r[c] != null) r[c] = r[c].slice(0, 10); }); return r; });
    var n = Math.max(total || 0, rows.length), fmt = function (x) { return x.toLocaleString(); };
    var shownRows = rows.slice(0, 500);
    drawReport({ columns: cols, rows: shownRows });
    var note = document.createElement("p"); note.className = "toolnote"; note.id = "rowcount";
    note.textContent = n > rows.length ? "The first " + fmt(rows.length) + " of " + fmt(n) + " rows. Narrow what you ask for to get them all."
      : fmt(n) + (n === 1 ? " row" : " rows") + (shownRows.length < rows.length ? ", the first " + shownRows.length + " here and all of them in the download" : "");
    report.insertBefore(note, report.firstChild);
    report.querySelectorAll("th").forEach(function (th) { var t = th.textContent.replace(/_/g, " ").trim(); th.textContent = t.charAt(0).toUpperCase() + t.slice(1); });
    var cell = function (v) {
      if (v == null) return "";
      var s = typeof v === "object" ? JSON.stringify(v) : String(v);
      if (typeof v === "string" && /^[=+\-@\t\r]/.test(s)) s = "'" + s;      // text a spreadsheet would run as a formula
      return /[",\r\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
    };
    var csv = [cols].concat(rows.map(function (r) { return cols.map(function (c) { return r[c]; }); })).map(function (r) { return r.map(cell).join(","); }).join("\r\n");
    var dl = document.getElementById("dl");
    if (drawRows.url) URL.revokeObjectURL(drawRows.url);
    dl.href = drawRows.url = URL.createObjectURL(new Blob(["\ufeff" + csv + "\r\n"], { type: "text/csv;charset=utf-8" }));
    dl.download = cfg.file_name; document.getElementById("del").hidden = true; actions.hidden = false;
  }
  // The run gets a view of its own (?run=<id>, so it can be bookmarked or shared with yourself): the form hides while
  // it shows, and "New run" or the back button brings the form back.
  var lede = document.querySelector(".toolwrap .lede");
  function showRun(on) { form.hidden = on; box.hidden = !on; if (lede) lede.hidden = on; window.scrollTo(0, 0); }
  function route() {
    var m = /[?&]run=([0-9a-f-]{36})/.exec(location.search);
    if (m) watch(m[1]); else { if (timer) clearTimeout(timer); showRun(false); }
  }
  document.getElementById("newrun").addEventListener("click", function (e) { e.preventDefault(); history.pushState(null, "", location.pathname); route(); });
  window.addEventListener("popstate", route);
  route();
})();
</script>
{% endif %}
{% if kind == "chat" %}
<script>
(function () {
  var cfg = JSON.parse(document.getElementById("chatcfg").textContent);
  var log = document.getElementById("chatlog"), form = document.getElementById("askform"), box = document.getElementById("q"), btn = document.getElementById("askbtn");
  var api = "{{ r }}api/ask", history = [], busy = false;
  // transcript: what Copy as Markdown and Share link use ({q, a, charts}); history is what api/ask gets.
  var transcript = [], curCharts = null;
  // ?embed=1 (an iframe on another site): tell api/ask which site frames the page, for its embed_allowed_origins check.
  var embedOrigin = null;
  if (/(^| )embed( |$)/.test(document.documentElement.className)) {
    try { embedOrigin = (location.ancestorOrigins && location.ancestorOrigins[0]) || (document.referrer ? new URL(document.referrer).origin : null); } catch (e) {}
  }
  function askBody(q) {
    var o = {question: q, history: history.slice(-cfg.history_turns)};
    if (embedOrigin) o.embed_origin = embedOrigin;
    return JSON.stringify(o);
  }
  (function embedDialog() {
    var open = document.getElementById("embedbtn"), dlg = document.getElementById("embeddlg");
    if (!open || !dlg) return;
    var base = location.origin + location.pathname.replace(/[^\/]*$/, "");
    var name = ((document.querySelector(".chatwrap h1") || {}).textContent || document.title).trim();
    document.getElementById("embedjs").value = '<script src="' + base + 'embed.js" data-position="right" data-title="' + esc(name) + '" defer></' + 'script>';
    document.getElementById("embedframe").value = '<iframe src="' + base + '?embed=1" title="' + esc(name) + '" allow="clipboard-write"\n  style="width:100%;max-width:480px;height:640px;border:1px solid #e2e8f0;border-radius:12px"></iframe>';
    document.getElementById("embedwhere").textContent = cfg.embed_origins.indexOf("*") >= 0 ? "any site" : cfg.embed_origins.join(", ");
    open.addEventListener("click", function () { if (dlg.showModal) dlg.showModal(); else dlg.setAttribute("open", ""); });
    Array.prototype.forEach.call(dlg.querySelectorAll("[data-copy]"), function (b) {
      b.addEventListener("click", function () {
        var t = document.getElementById(b.getAttribute("data-copy"));
        var done = function () { b.textContent = "Copied"; setTimeout(function () { b.textContent = "Copy"; }, 1500); };
        t.select();
        (navigator.clipboard ? navigator.clipboard.writeText(t.value) : Promise.reject()).then(done, function () { try { document.execCommand("copy"); done(); } catch (e) {} });
      });
    });
  })();
  function esc(t) { return String(t).replace(/[&<>"']/g, function (ch) { return {"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[ch]; }); }
  function safeUrl(u) { return /^https?:\/\//i.test(u) ? u : null; }
  function inline(t) {
    var codes = [];
    t = t.replace(/`([^`]+)`/g, function (_, c) { codes.push(c); return "\u0000" + (codes.length - 1) + "\u0000"; });
    t = esc(t);
    t = t.replace(/&lt;(https?:\/\/[^|&]+)\|([^&]+)&gt;/g, function (m, u, label) { return '<a href="' + u + '" target="_blank" rel="noopener">' + label + "</a>"; });
    t = t.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, function (m, label, u) { var s = safeUrl(u.replace(/&amp;/g, "&")); return s ? '<a href="' + esc(s) + '" target="_blank" rel="noopener">' + label + "</a>" : label; });
    t = t.replace(/(^|[\s(])(https?:\/\/[^\s<)]+)/g, function (m, pre, u) { return pre + '<a href="' + u + '" target="_blank" rel="noopener">' + u + "</a>"; });
    t = t.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>").replace(/(^|[^*])\*([^*\n]+)\*/g, "$1<strong>$2</strong>").replace(/(^|\W)_([^_\n]+)_(?=\W|$)/g, "$1<em>$2</em>");
    return t.replace(/\u0000(\d+)\u0000/g, function (_, i) { return "<code>" + esc(codes[+i]) + "</code>"; });
  }
  function md(text) {
    var out = [], lines = String(text || "").replace(/\r/g, "").split("\n"), i = 0, para = [], list = null;
    function flush() { if (para.length) { out.push("<p>" + inline(para.join(" ")) + "</p>"); para = []; } if (list) { out.push("<" + list.t + ">" + list.items.map(function (x) { return "<li>" + inline(x) + "</li>"; }).join("") + "</" + list.t + ">"); list = null; } }
    while (i < lines.length) {
      var l = lines[i];
      if (/^```/.test(l)) { flush(); var code = []; i++; while (i < lines.length && !/^```/.test(lines[i])) code.push(lines[i++]); out.push("<pre><code>" + esc(code.join("\n")) + "</code></pre>"); i++; continue; }
      if (/^\s*\|.*\|\s*$/.test(l) && i + 1 < lines.length && /^\s*\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)*\|?\s*$/.test(lines[i + 1])) {
        flush();
        var cells = function (row) { return row.trim().replace(/^\|/, "").replace(/\|$/, "").split(/(?<!\\)\|/).map(function (c) { return c.trim().replace(/\\\|/g, "|"); }); };
        var head = cells(l), aligns = cells(lines[i + 1]).map(function (c) { return /^:-+:$/.test(c) ? "center" : (/-:$/.test(c) ? "right" : ""); });
        var cell = function (tag, c, k) { return "<" + tag + (aligns[k] ? ' style="text-align:' + aligns[k] + '"' : "") + ">" + inline(c) + "</" + tag + ">"; };
        var body = []; i += 2;
        while (i < lines.length && /^\s*\|/.test(lines[i])) { var r = cells(lines[i++]); body.push("<tr>" + head.map(function (_, k) { return cell("td", r[k] || "", k); }).join("") + "</tr>"); }
        out.push('<div class="tbl"><table><thead><tr>' + head.map(function (c, k) { return cell("th", c, k); }).join("") + "</tr></thead><tbody>" + body.join("") + "</tbody></table></div>");
        continue;
      }
      var h = l.match(/^(#{1,4})\s+(.*)/), ul = l.match(/^\s*[-*•]\s+(.*)/), ol = l.match(/^\s*\d+[.)]\s+(.*)/);
      if (h) { flush(); out.push("<h4>" + inline(h[2]) + "</h4>"); }
      else if (ul || ol) { var t = ul ? "ul" : "ol"; if (para.length) { out.push("<p>" + inline(para.join(" ")) + "</p>"); para = []; } if (!list || list.t !== t) { if (list) flush(); list = {t: t, items: []}; } list.items.push((ul || ol)[1]); }
      else if (!l.trim()) flush();
      else { if (list) flush(); para.push(l.trim()); }
      i++;
    }
    flush(); return out.join("");
  }
  function add(cls, html) { var d = document.createElement("div"); d.className = "msg " + cls; d.innerHTML = html; log.appendChild(d); d.scrollIntoView({block: "end", behavior: "smooth"}); return d; }
  function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }
  var voter = null;
  try { voter = localStorage.getItem("chat_voter"); if (!voter) { voter = (crypto.randomUUID ? crypto.randomUUID() : String(Math.random()).slice(2) + Date.now()); localStorage.setItem("chat_voter", voter); } } catch (e) { voter = "anon-" + Date.now(); }
  function rate(wrap, receiptIds, signal, el) {
    fetch("{{ r }}api/feedback", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({receipt_ids: receiptIds, signal: signal, voter: voter})})
      .then(function (r) { if (r.ok) { [].forEach.call(wrap.querySelectorAll("button"), function (b) { b.classList.toggle("on", b === el); }); } });
  }
  var chartLib = null;
  function loadChartLib() {
    if (!chartLib) chartLib = new Promise(function (ok, bad) { var sc = document.createElement("script"); sc.src = "https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"; sc.onload = function () { ok(window.Chart); }; sc.onerror = bad; document.head.appendChild(sc); });
    return chartLib;
  }
  // A chart can be reworked here without asking again: chart type, and when the answer sent its records, what is on
  // the x axis, the period, the split, count or sum, and the date range. CSV and PNG download what is shown.
  var palette = window.SITE_COLORS || ["#4f43dd", "#e2603f", "#1f9d8b", "#d4a017", "#8e44ad", "#2c7be5", "#c0392b", "#7f8c8d", "#16a085", "#e67e22", "#34495e", "#95a5a6"];
  function chartFile(spec, ext) { return ((spec.title || "chart").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "") || "chart") + "." + ext; }
  function download(name, href) { var a = document.createElement("a"); a.href = href; a.download = name; document.body.appendChild(a); a.click(); a.remove(); }
  function drawChart(where, spec) {
    var box = document.createElement("figure"); box.className = "chart"; var cv = document.createElement("canvas"); box.appendChild(cv); where.appendChild(box);
    var chart = null, D = window.ChartData, data = D && spec.data && spec.data.records ? spec.data : null;
    function paint(Chart) {
      var pie = spec.kind === "pie";
      if (chart) chart.destroy();
      chart = new Chart(cv, {type: pie ? "pie" : (spec.kind === "area" ? "line" : spec.kind), data: {labels: spec.labels, datasets: spec.series.map(function (s, i) {
        var c = palette[i % palette.length]; return {label: s.name, data: s.values, borderColor: c, backgroundColor: pie ? palette : (spec.kind === "area" ? c + "55" : c), fill: spec.kind === "area", tension: 0.2};
      })}, options: {responsive: true, animation: false, interaction: pie ? {mode: "nearest", intersect: true} : {mode: "index", intersect: false},
        plugins: {title: {display: !!spec.title, text: spec.title}, legend: {display: pie || spec.series.length > 1}},
        scales: pie ? {} : {x: {title: {display: !!spec.x_label, text: spec.x_label}}, y: {beginAtZero: true, title: {display: !!spec.y_label, text: spec.y_label}}}}});
    }
    function opt(sel, value, text, on) { var o = document.createElement("option"); o.value = value; o.textContent = text; if (on) o.selected = true; sel.appendChild(o); return o; }
    function control(bar, label, el) { var l = document.createElement("label"); l.textContent = label + " "; l.appendChild(el); bar.appendChild(l); return l; }
    function controls(Chart) {
      var bar = document.createElement("div"); bar.className = "chartctl"; box.appendChild(bar);
      var kind = document.createElement("select");
      ["line", "bar", "area", "pie"].forEach(function (k) { opt(kind, k, k, k === spec.kind); });
      control(bar, "Type", kind);
      kind.addEventListener("change", function () { spec.kind = kind.value; paint(Chart); });
      if (data) {
        var v = data.view, f = data.fields;
        var x = document.createElement("select"), period = document.createElement("select"), split = document.createElement("select");
        var measure = document.createElement("select"), from = document.createElement("input"), to = document.createElement("input");
        f.time.forEach(function (n) { opt(x, "t:" + n, n + " (over time)", v.x_time && v.x === n); });
        f.category.forEach(function (n) { opt(x, "c:" + n, n, !v.x_time && v.x === n); });
        ["hour", "day", "week", "month"].forEach(function (b) { opt(period, b, b, v.bucket === b); });
        opt(split, "", "nothing", !v.group); f.category.forEach(function (n) { opt(split, n, n, v.group === n); });
        opt(measure, "", "count", !v.value); f.number.forEach(function (n) { opt(measure, n, "sum of " + n, v.value === n); });
        from.type = to.type = "date"; from.value = String(v.from || "").slice(0, 10); to.value = String(v.to || "").slice(0, 10);
        control(bar, "X", x); var lp = control(bar, "Per", period); control(bar, "Split by", split);
        var lm = control(bar, "Measure", measure); var lf = control(bar, "From", from), lt = control(bar, "To", to);
        if (!f.number.length) lm.hidden = true;
        var rangeField = v.x_time ? v.x : (f.time[0] || "");  // the date range applies to the last time field on the x axis
        var sync = function () { lp.hidden = !v.x_time; lf.hidden = lt.hidden = !rangeField; };
        sync();
        var redo = function () {
          v.x_time = x.value.charAt(0) === "t"; v.x = x.value.slice(2); v.bucket = period.value; v.group = split.value === v.x ? "" : split.value;
          v.value = measure.value; v.from = from.value; v.to = to.value ? to.value + "T23:59:59Z" : "";
          if (v.x_time) rangeField = v.x;
          var lo = v.from ? new Date(v.from).getTime() : null, hi = v.to ? new Date(v.to).getTime() : null;
          var recs = v.x_time || !rangeField || (lo === null && hi === null) ? data.records : data.records.filter(function (r) {
            var raw = D.fieldValues(r, rangeField)[0], t = new Date(typeof raw === "number" && raw < 1e12 ? raw * 1000 : raw).getTime();
            return !isNaN(t) && (lo === null || t >= lo) && (hi === null || t <= hi);
          });
          var r = v.x_time ? D.bucketRecords(recs, v.x, v.group || null, v.bucket, v.value || null, null, v.from || null, v.to || null)
                           : D.categoryCounts(recs, v.x, v.group || null, v.value || null, null);
          spec.labels = r.labels; spec.series = r.series;
          spec.x_label = v.x_time ? v.bucket : v.x; spec.y_label = v.value ? "sum of " + v.value : "count";
          sync(); paint(Chart);
        };
        [x, period, split, measure, from, to].forEach(function (el) { el.addEventListener("change", redo); });
      }
      var csv = document.createElement("button"), png = document.createElement("button");
      csv.type = png.type = "button"; csv.textContent = "CSV"; png.textContent = "PNG"; bar.appendChild(csv); bar.appendChild(png);
      csv.addEventListener("click", function () {
        var q = function (t) { t = String(t); return /[",\n]/.test(t) ? '"' + t.replace(/"/g, '""') + '"' : t; };
        var rows = [[spec.x_label || "label"].concat(spec.series.map(function (s) { return s.name; }))].concat(
          spec.labels.map(function (l, i) { return [l].concat(spec.series.map(function (s) { return s.values[i]; })); }));
        download(chartFile(spec, "csv"), URL.createObjectURL(new Blob([rows.map(function (r) { return r.map(q).join(","); }).join("\n") + "\n"], {type: "text/csv"})));
      });
      png.addEventListener("click", function () {
        var out = document.createElement("canvas"); out.width = cv.width; out.height = cv.height;
        var g = out.getContext("2d"); g.fillStyle = getComputedStyle(box).backgroundColor || "#fff"; g.fillRect(0, 0, out.width, out.height); g.drawImage(cv, 0, 0);
        download(chartFile(spec, "png"), out.toDataURL("image/png"));
      });
    }
    loadChartLib().then(function (Chart) { paint(Chart); controls(Chart); }).catch(function () { box.textContent = "Couldn't load the chart library."; });
  }
  async function askDirect(q, bot, t0) {
    var r = await fetch(api, {method: "POST", headers: {"Content-Type": "application/json"}, body: askBody(q)});
    if (!r.ok || !r.body) { var j = await r.json().catch(function () { return {error: "HTTP " + r.status}; }); throw new Error(j.error || ("HTTP " + r.status)); }
    bot.innerHTML = "";
    var body = document.createElement("div"), charts = document.createElement("div"); charts.className = "charts";
    bot.appendChild(body); bot.appendChild(charts);
    body.innerHTML = '<span class="thinking">Searching the docs…</span>'; curCharts = [];
    var reader = r.body.getReader(), dec = new TextDecoder(), buf = "", text = "", fin = null, first = null, status = "";
    function paint() { body.innerHTML = md(text) + (status ? '<div class="thinking">' + esc(status) + "</div>" : ""); }
    while (true) {
      var chunk = await reader.read();
      if (chunk.done) break;
      buf += dec.decode(chunk.value, {stream: true});
      var nl;
      while ((nl = buf.indexOf("\n")) !== -1) {
        var line = buf.slice(0, nl); buf = buf.slice(nl + 1);
        if (!line.trim()) continue;
        var ev = JSON.parse(line);
        if (ev.type === "delta") { if (first === null && ev.text.trim()) first = Date.now() - t0; text += ev.text; status = ""; paint(); }
        else if (ev.type === "tool") { status = ev.label || "Working…"; paint(); }
        else if (ev.type === "chart") { drawChart(charts, ev.spec); if (curCharts) curCharts.push(ev.spec); }
        else if (ev.type === "done") fin = ev;
        else if (ev.type === "error") throw new Error(ev.error);
      }
    }
    status = ""; paint();
    if (!text.trim()) throw new Error("no answer came back");
    history.push({q: q, a: text}); remember(q, text, curCharts);
    var meta = document.createElement("div"); meta.className = "meta";
    meta.textContent = "Answered in " + ((Date.now() - t0) / 1000).toFixed(1) + "s" + (first !== null ? " (first words " + (first / 1000).toFixed(1) + "s)" : "");
    var rids = fin ? (fin.receipt_ids && fin.receipt_ids.length ? fin.receipt_ids : (fin.receipt_id ? [fin.receipt_id] : [])) : [];
    if (cfg.feedback && rids.length) {
      var wrap = document.createElement("span"); wrap.className = "rate";
      [["thumbs_up", "\ud83d\udc4d", "Helpful"], ["thumbs_down", "\ud83d\udc4e", "Not helpful"]].forEach(function (b) {
        var el = document.createElement("button"); el.type = "button"; el.textContent = b[1]; el.title = b[2]; el.setAttribute("aria-label", b[2]);
        el.addEventListener("click", function () { rate(wrap, rids, b[0], el); }); wrap.appendChild(el);
      });
      meta.appendChild(wrap);
    }
    bot.appendChild(meta);
  }
  async function ask(q) {
    if (busy || !q.trim()) return; busy = true; btn.disabled = true; box.value = "";
    add("user", esc(q));
    var bot = add("bot", '<span class="thinking">' + (cfg.backend === "direct" ? "Thinking…" : "Starting a Dagster run…") + "</span>"), t0 = Date.now();
    if (cfg.backend === "direct") {
      try { await askDirect(q, bot, t0); }
      catch (e) { bot.className = "msg err"; bot.textContent = "Couldn't answer: " + e.message + (location.protocol === "file:" ? " (open the hosted site: the api/ask function runs on the host)" : ""); }
      busy = false; btn.disabled = false; box.focus(); return;
    }
    try {
      var r = await fetch(api, {method: "POST", headers: {"Content-Type": "application/json"}, body: askBody(q)});
      var j = await r.json().catch(function () { return {error: "HTTP " + r.status}; });
      if (!r.ok) throw new Error(j.error || ("HTTP " + r.status));
      var runId = j.run_id, status = "QUEUED", res = {};
      while (Date.now() - t0 < cfg.timeout_seconds * 1000) {
        await sleep(1500);
        var g = await fetch(api + "?run_id=" + encodeURIComponent(runId));
        res = await g.json().catch(function () { return {}; });
        status = res.status || status;
        bot.innerHTML = '<span class="thinking">' + ({QUEUED: "Queued", NOT_STARTED: "Queued", STARTING: "Starting", STARTED: "Thinking"}[status] || "Working") + "… " + Math.round((Date.now() - t0) / 1000) + "s</span>";
        if (["SUCCESS", "FAILURE", "CANCELED"].indexOf(status) !== -1) break;
      }
      var link = res.run_url ? ' · <a href="' + esc(res.run_url) + '" target="_blank" rel="noopener">Dagster run</a>' : "";
      var took = Math.round((Date.now() - t0) / 1000) + "s";
      if (status === "SUCCESS" && res.answer) { bot.innerHTML = md(res.answer) + '<div class="meta">Answered in ' + took + link + "</div>"; history.push({q: q, a: res.answer}); remember(q, res.answer, null); }
      else if (status === "SUCCESS" || status === "FAILURE" || status === "CANCELED") { bot.className = "msg err"; bot.innerHTML = "The run " + (status === "SUCCESS" ? "finished without an answer" : "ended: " + status.toLowerCase()) + "." + link; }
      else { bot.className = "msg err"; bot.innerHTML = "No answer after " + cfg.timeout_seconds + "s; the run may still be queued." + link; }
    } catch (e) {
      bot.className = "msg err"; bot.textContent = "Couldn't ask: " + e.message + (location.protocol === "file:" ? " (open the hosted site: the api/ask function runs on the host)" : "");
    }
    busy = false; btn.disabled = false; box.focus();
  }
  // Copy as Markdown / Share link. A share is a frozen snapshot: messages after it don't reach the link.
  var shareBar = document.getElementById("sharebar"), note = document.getElementById("sharenote"), shareRow = document.getElementById("sharelink");
  var shareUrl = document.getElementById("shareurl"), shareBtn = document.getElementById("sharebtn"), shared = null;
  var heading = (document.querySelector(".chatwrap h1") || {}).textContent || document.title;
  function say(t, err) { note.textContent = t; note.className = "sharenote" + (err ? " err" : ""); if (!err) setTimeout(function () { if (note.textContent === t) note.textContent = ""; }, 3000); }
  function remember(q, a, charts) {
    transcript.push(charts && charts.length ? {q: q, a: a, charts: charts} : {q: q, a: a});
    shareBar.hidden = false;
    if (shared && shareBtn) shareBtn.textContent = "Share updated link";
  }
  function toMarkdown() {
    return "# " + heading.trim() + "\n\n" + transcript.map(function (t) {
      var ch = (t.charts || []).map(function (c) { return "\n\n*(chart: " + (c.title || c.kind) + ")*"; }).join("");
      return "## You\n\n" + t.q.trim() + "\n\n## Answer\n\n" + t.a.trim() + ch;
    }).join("\n\n") + "\n";
  }
  function copyText(t, done) {
    if (!navigator.clipboard) { say("Couldn't reach the clipboard.", true); return; }
    navigator.clipboard.writeText(t).then(function () { say(done); }, function () { say("Couldn't reach the clipboard; select and copy the link.", true); });
  }
  document.getElementById("copymd").addEventListener("click", function () { copyText(toMarkdown(), "Copied as Markdown."); });
  var myShares = {};
  try { myShares = JSON.parse(localStorage.getItem("chat_shares") || "{}") || {}; } catch (e) {}
  function saveMine() { try { localStorage.setItem("chat_shares", JSON.stringify(myShares)); } catch (e) {} }
  function linkFor(id) { return location.origin + location.pathname + "?share=" + encodeURIComponent(id); }
  if (shareBtn) shareBtn.addEventListener("click", function () {
    shareBtn.disabled = true; say("Sharing…");
    fetch("{{ r }}api/share", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({turns: transcript, title: transcript[0] && transcript[0].q.slice(0, 200)})})
      .then(function (r) { return r.json().catch(function () { return {}; }).then(function (j) { if (!r.ok) throw new Error(j.error || ("HTTP " + r.status)); return j; }); })
      .then(function (j) {
        shared = j; myShares[j.id] = j.delete_token; saveMine();
        shareUrl.value = linkFor(j.id); shareRow.hidden = false; shareBtn.textContent = "Share again";
        copyText(shareUrl.value, "Link copied. Anyone with it can read this conversation.");
      })
      .catch(function (e) { say("Couldn't share: " + e.message, true); })
      .then(function () { shareBtn.disabled = false; });
  });
  if (shareBtn) {
    shareUrl.addEventListener("focus", function () { shareUrl.select(); });
    document.getElementById("sharecopy").addEventListener("click", function () { copyText(shareUrl.value, "Link copied."); });
    document.getElementById("shareoff").addEventListener("click", function () {
      if (!shared) return;
      fetch("{{ r }}api/share?id=" + encodeURIComponent(shared.id) + "&token=" + encodeURIComponent(shared.delete_token), {method: "DELETE"})
        .then(function (r) {
          if (!r.ok && r.status !== 404) throw new Error("HTTP " + r.status);
          delete myShares[shared.id]; saveMine(); shared = null; shareRow.hidden = true; shareBtn.textContent = "Share link";
          say("Stopped sharing. The link no longer works.");
        })
        .catch(function (e) { say("Couldn't stop sharing: " + e.message, true); });
    });
  }
  // Opened from a share link: show the snapshot, then follow-ups continue it (they aren't added to the link).
  var shareId = cfg.share ? new URLSearchParams(location.search).get("share") : null;
  if (shareId) {
    var ex0 = document.getElementById("examples"); if (ex0) ex0.hidden = true;
    var loading = add("note", "Loading the shared conversation…");
    fetch("{{ r }}api/share?id=" + encodeURIComponent(shareId))
      .then(function (r) { return r.json().catch(function () { return {}; }).then(function (j) { if (!r.ok) throw new Error(j.error || ("HTTP " + r.status)); return j; }); })
      .then(function (j) {
        loading.textContent = "A conversation shared " + new Date(j.created_at).toLocaleString() + ". Ask a follow-up to continue it; your messages stay in this browser.";
        j.turns.forEach(function (t) {
          add("user", esc(t.q));
          var b = add("bot", md(t.a));
          if (t.charts && t.charts.length) { var c = document.createElement("div"); c.className = "charts"; b.appendChild(c); t.charts.forEach(function (sp) { drawChart(c, sp); }); }
          history.push({q: t.q, a: t.a}); remember(t.q, t.a, t.charts);
        });
        if (myShares[shareId]) { shared = {id: shareId, delete_token: myShares[shareId]}; shareUrl.value = linkFor(shareId); shareRow.hidden = false; if (shareBtn) shareBtn.textContent = "Share again"; }
      })
      .catch(function (e) { loading.className = "msg err"; loading.textContent = "Couldn't open the shared conversation: " + e.message; });
  }
  form.addEventListener("submit", function (e) { e.preventDefault(); ask(box.value); });
  box.addEventListener("keydown", function (e) { if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); ask(box.value); } });
  var ex = document.getElementById("examples");
  if (ex) ex.addEventListener("click", function (e) { var b = e.target.closest("[data-q]"); if (b) ask(b.getAttribute("data-q")); });
})();
</script>
{% endif %}
</body>
</html>
"""


CHAT_FUNCTION_JS = r"""// api/ask.js -- written by the static_site component (site_type: chat). A Vercel serverless function (Node 18+).
// POST {question, history}  -> launches one Dagster run of the configured asset, returns {run_id}.
// GET  ?run_id=...          -> {status, answer, run_url} for a run this page launched.
// The Dagster+ API token comes from the host's env (CFG.token_env_var) and never reaches the browser;
// the function can only launch the one asset below, with the question as a run tag.
// Signed in (static_site_publish vercel_signin): the run also gets chat/user = the verified email from the session cookie
// (never from the request body), so the agent can use the asker's own context ({tag.chat/user}), and only that person
// can read the answer back.
const CFG = __CONFIG__;
const { signedInEmail } = require("./_who.js");

const LAUNCH = `mutation Launch($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename
  ... on LaunchRunSuccess { run { runId } }
  ... on RunConfigValidationInvalid { errors { message } }
  ... on Error { message } } }`;
const RUN = `query Run($id: ID!) { runOrError(runId: $id) { __typename
  ... on Run { status tags { key value } assetMaterializations { assetKey { path }
    metadataEntries { label __typename ... on MarkdownMetadataEntry { mdStr } ... on TextMetadataEntry { text } } } }
  ... on Error { message } } }`;

async function gql(query, variables) {
  const headers = { "Content-Type": "application/json" };
  const token = process.env[CFG.token_env_var];
  if (token) headers["Dagster-Cloud-Api-Token"] = token;
  const r = await fetch(CFG.graphql_url, { method: "POST", headers, body: JSON.stringify({ query, variables }) });
  const text = await r.text();
  let body;
  try { body = JSON.parse(text); } catch (e) { throw new Error(`Dagster API HTTP ${r.status}: ${text.slice(0, 200)}`); }
  if (body.errors && body.errors.length) throw new Error(body.errors[0].message);
  return body.data;
}

function readBody(req) {
  if (req.body && typeof req.body === "object") return req.body;
  try { return JSON.parse(req.body || "{}"); } catch (e) { return {}; }
}

__ORIGIN_CHECK__

async function launch(body, req) {
  const question = String(body.question || "").trim();
  if (!question) return [400, { error: "Ask a question." }];
  if (question.length > CFG.max_question_chars) return [400, { error: `Keep questions under ${CFG.max_question_chars} characters.` }];
  const turns = Array.isArray(body.history) && CFG.history_turns > 0 ? body.history.slice(-CFG.history_turns) : [];
  let history = turns.map((t) => `Q: ${String((t && t.q) || "")}\nA: ${String((t && t.a) || "")}`).join("\n\n");
  if (history.length > CFG.max_history_chars) history = history.slice(-CFG.max_history_chars);
  const tags = Object.assign({}, CFG.run_tags, { "chat/question": question, "chat/history": history || "(none)", "chat/source": "web" });
  delete tags["chat/user"];
  const user = req ? signedInEmail(req) : null;
  if (user) tags["chat/user"] = user;
  const p = {
    selector: { repositoryLocationName: CFG.location_name, repositoryName: CFG.repository_name, jobName: CFG.job_name,
                assetSelection: [{ path: CFG.asset_key }] },
    runConfigData: CFG.in_process ? { execution: { config: { in_process: {} } } } : {},
    executionMetadata: { tags: Object.entries(tags).map(([key, value]) => ({ key, value: String(value) })) },
  };
  const r = (await gql(LAUNCH, { p })).launchRun;
  if (r.__typename !== "LaunchRunSuccess") {
    const msg = r.message || (r.errors || []).map((e) => e.message).join("; ") || r.__typename;
    return [502, { error: `Dagster refused the run: ${msg}` }];
  }
  return [200, { run_id: r.run.runId }];
}

async function result(runId, req) {
  if (!/^[0-9a-f-]{36}$/.test(runId)) return [400, { error: "bad run_id" }];
  const run = (await gql(RUN, { id: runId })).runOrError;
  if (run.__typename !== "Run" || !run.tags.some((t) => t.key === "chat/source" && t.value === "web")) return [404, { error: "not found" }];
  const owner = run.tags.find((t) => t.key === "chat/user");  // a signed-in person's answer may use their own context
  if (owner && owner.value !== (req ? signedInEmail(req) : null)) return [404, { error: "not found" }];
  const key = CFG.asset_key.join("/");
  const mat = run.assetMaterializations.find((m) => m.assetKey.path.join("/") === key);
  const entry = mat && mat.metadataEntries.find((e) => e.label === CFG.answer_metadata_key);
  const answer = entry ? (entry.mdStr != null ? entry.mdStr : entry.text != null ? entry.text : null) : null;
  const run_url = CFG.run_url_base ? CFG.run_url_base.replace(/\/$/, "") + "/runs/" + runId : null;
  return [200, { status: run.status, answer, run_url }];
}

async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  try {
    let out;
    if (req.method === "POST") {
      const body = readBody(req), refused = originError(req, body);
      out = refused ? [403, { error: refused }] : await launch(body, req);
    }
    else if (req.method === "GET") out = await result(String((req.query || {}).run_id || ""), req);
    else { res.setHeader("Allow", "GET, POST"); out = [405, { error: "method not allowed" }]; }
    res.status(out[0]).json(out[1]);
  } catch (e) {
    res.status(502).json({ error: String((e && e.message) || e).slice(0, 300) });
  }
}

module.exports = handler;
module.exports.CFG = CFG;
module.exports.originError = originError;  // for tests
module.exports.launch = launch;
module.exports.result = result;
"""


ORIGIN_CHECK_JS = r"""// Origin check (chat.embed_allowed_origins). Off when that is unset. On, api/ask answers only a browser on this site
// (the page, or the page framed by an allowed site): the Origin header must be this host or an allowed origin, and the
// framing site the embedded page reports (embed_origin) must be allowed. A script can fake both headers, so this stops
// other web pages from spending the model key, not a determined caller: for that, keep daily_questions_* limits on.
function originError(req, body) {
  const allowed = CFG.embed_allowed_origins;
  if (!allowed || !allowed.length) return null;
  const h = (req && req.headers) || {};
  const get = (k) => String((typeof h.get === "function" ? h.get(k) : h[k]) || "");
  const self = (get("x-forwarded-host") || get("host")).split(",")[0].trim().toLowerCase();
  const ok = (o) => {
    let u;
    try { u = new URL(o); } catch (e) { return false; }
    return u.host.toLowerCase() === self || allowed.includes("*") || allowed.some((a) => a.toLowerCase() === u.origin.toLowerCase());
  };
  const origin = get("origin");
  if (!origin || !ok(origin)) return "This chat answers only its own page and the sites allowed to embed it.";
  const parent = body && body.embed_origin;
  if (parent && !ok(String(parent))) return "This site is not allowed to embed this chat.";
  return null;
}
"""

CHAT_EMBED_JS = r"""// embed.js -- written by the static_site component (site_type chat, chat.embed_allowed_origins). Puts the chat on
// another site: a launcher button that opens a side panel holding the chat page (?embed=1) in an iframe.
//   <script src="https://chat.example.com/embed.js" data-position="right" data-title="Ask" data-accent="#4f46e5"
//           data-open="false" data-width="420px" defer></script>
// The site must be listed in chat.embed_allowed_origins, or the browser refuses to show the frame.
// window.StaticSiteChat.open() / .close() / .toggle() drive the panel from your own buttons.
(function () {
  var D = __DEFAULTS__;
  if (window.StaticSiteChat) return;
  var me = document.currentScript || (function () { var all = document.querySelectorAll('script[src*="embed.js"]'); return all[all.length - 1]; })();
  if (!me || !me.src) return;
  var ds = me.dataset || {};
  var src = new URL(".", me.src).href + "?embed=1";
  var side = ds.position === "left" ? "left" : "right";
  var title = ds.title || D.title;
  var accent = /^#[0-9a-f]{3,8}$/i.test(ds.accent || "") ? ds.accent : D.accent;
  var full = accent.length < 6 ? accent.replace(/[0-9a-f]/gi, "$&$&") : accent;  // words that can be read on it: black on a light color
  var light = [1, 3, 5].reduce(function (sum, at, n) { return sum + Math.pow(parseInt(full.substr(at, 2), 16) / 255, 2.2) * [0.2126, 0.7152, 0.0722][n]; }, 0) > 0.3;
  var words = light ? "#0b0b0b" : "#fff";
  var width = /^\d+(\.\d+)?(px|rem|em|vw)$/.test(ds.width || "") ? ds.width : "420px";
  var css = ":host{all:initial}" +
    ".launch{position:fixed;bottom:20px;" + side + ":20px;z-index:2147483000;width:56px;height:56px;border-radius:50%;border:0;" +
    "background:" + accent + ";color:" + words + ";box-shadow:0 6px 20px rgba(0,0,0,.25);cursor:pointer;display:flex;align-items:center;" +
    "justify-content:center;transition:transform .15s}.launch:hover{transform:scale(1.06)}.launch svg{width:26px;height:26px}" +
    ".panel{position:fixed;top:0;bottom:0;" + side + ":0;z-index:2147483001;width:min(" + width + ",100vw);background:#fff;" +
    "box-shadow:0 0 30px rgba(0,0,0,.22);display:flex;flex-direction:column;visibility:hidden;" +
    "transform:translateX(" + (side === "left" ? "-" : "") + "100%);transition:transform .25s ease,visibility 0s linear .25s}" +
    ".panel.open{transform:none;visibility:visible;transition:transform .25s ease,visibility 0s}.panel.open+.launch{display:none}" +
    ".bar{display:flex;align-items:center;gap:6px;padding:10px 10px 10px 14px;background:" + accent + ";color:" + words + ";" +
    "font:600 15px/1.3 system-ui,-apple-system,'Segoe UI',Roboto,sans-serif}.t{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}" +
    ".bar a,.bar button{color:inherit;background:transparent;border:0;font:inherit;font-size:18px;line-height:1;cursor:pointer;" +
    "text-decoration:none;padding:4px 7px;border-radius:6px}.bar a:hover,.bar button:hover{background:rgba(255,255,255,.2)}" +
    ".body{flex:1;min-height:0}iframe{width:100%;height:100%;border:0;display:block}@media (max-width:520px){.panel{width:100vw}}";
  var icon = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' +
    '<path d="M21 12a8 8 0 0 1-11.6 7.1L4 20l1-4.6A8 8 0 1 1 21 12z"/></svg>';
  var panel, launch, body, frame, isOpen = false;
  function build() {
    var host = document.createElement("div");
    host.setAttribute("data-static-site-chat", "");
    var root = host.attachShadow ? host.attachShadow({ mode: "open" }) : host;
    root.innerHTML = "<style>" + css + "</style>" +
      '<aside class="panel" role="dialog" aria-hidden="true"><div class="bar"><span class="t"></span>' +
      '<a class="pop" target="_blank" rel="noopener" title="Open in a new tab" aria-label="Open in a new tab">&#8599;</a>' +
      '<button type="button" class="x" title="Close" aria-label="Close">&times;</button></div><div class="body"></div></aside>' +
      '<button type="button" class="launch" aria-expanded="false">' + icon + "</button>";
    panel = root.querySelector(".panel"); launch = root.querySelector(".launch"); body = root.querySelector(".body");
    panel.setAttribute("aria-label", title);
    root.querySelector(".t").textContent = title;
    root.querySelector(".pop").href = src.replace(/\?embed=1$/, "");
    launch.setAttribute("aria-label", "Open " + title);
    launch.title = title;
    launch.addEventListener("click", open);
    root.querySelector(".x").addEventListener("click", close);
    document.addEventListener("keydown", function (e) { if (e.key === "Escape" && isOpen) close(); });
    document.body.appendChild(host);
  }
  function open() {
    if (!panel) build();
    if (!frame) {  // loaded on first open, so pages that never open the chat don't load it
      frame = document.createElement("iframe");
      frame.src = src; frame.title = title; frame.setAttribute("allow", "clipboard-write");
      body.appendChild(frame);
    }
    isOpen = true; panel.classList.add("open"); panel.setAttribute("aria-hidden", "false"); launch.setAttribute("aria-expanded", "true");
    setTimeout(function () { try { frame.focus(); } catch (e) {} }, 260);
  }
  function close() {
    if (!panel) return;
    isOpen = false; panel.classList.remove("open"); panel.setAttribute("aria-hidden", "true"); launch.setAttribute("aria-expanded", "false");
    launch.focus();
  }
  window.StaticSiteChat = { open: open, close: close, toggle: function () { (isOpen ? close : open)(); } };
  function start() { if (!panel) build(); if (ds.open === "true") open(); }
  if (document.body) start(); else document.addEventListener("DOMContentLoaded", start);
})();
"""

DIRECT_SYSTEM_PROMPT = (
    "You answer questions using ONLY the documentation passages in the user's message. Be concise. Use Markdown: **bold**, "
    "`code`, fenced code blocks, and [title](url) links. Never invent APIs, config keys or function names; if the passages "
    "don't cover the question, say so plainly. End with a \"Sources\" list linking every page you used as [title](url)."
)


DIRECT_KB_JS = r"""// api/_kb.js -- written by the static_site component (site_type: chat, backend: direct). Shared by api/ask.js and
// api/feedback.js; files starting with _ are not routes. Keys and the database URL come from the host's env only.
const crypto = require("crypto");
const CFG = __CONFIG__;

let pool = null;
function db() {
  if (!pool) {
    const url = process.env[CFG.db_url_env_var];
    if (!url) throw new Error(`${CFG.db_url_env_var} is not set on the host`);
    const { Pool } = require("pg");
    pool = new Pool({ connectionString: url, max: 3, idleTimeoutMillis: 10000 });
  }
  return pool;
}

const ident = (name) => '"' + String(name).replace(/"/g, '""') + '"';
const tableName = (parts) => parts.map(ident).join(".");
const kbTable = tableName(CFG.table);
const receiptTable = (name) => ident(CFG.receipts.schema) + "." + ident(CFG.receipts.prefix + name);

// Time-sortable ULID, the same scheme context_receipt_store and knowledge_search_server use.
const CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
function newReceiptId() {
  let v = (BigInt(Date.now()) << 80n) | BigInt("0x" + crypto.randomBytes(10).toString("hex"));
  let out = "";
  for (let i = 0; i < 26; i++) { out = CROCKFORD[Number(v & 31n)] + out; v >>= 5n; }
  return out;
}

function readBody(req) {
  if (req.body && typeof req.body === "object") return req.body;
  try { return JSON.parse(req.body || "{}"); } catch (e) { return {}; }
}

// Personal context (CFG.scope): who may see which chunks. The person is the email in a verified vercel_signin session
// cookie, never anything the request says; not signed in means shared chunks only.
function scopeFor(req) {
  if (!CFG.scope) return { person: null, filter: null };
  const user = require("./_who.js").signedInEmail(req);
  const values = [...new Set([user, ...CFG.scope.shared].filter(Boolean))];
  return { person: user, filter: { key: CFG.scope.key, values, include_unscoped: CFG.scope.include_unscoped } };
}

__ORIGIN_CHECK__
module.exports = { CFG, db, ident, tableName, kbTable, receiptTable, newReceiptId, readBody, originError, scopeFor };
"""


DIRECT_ASK_JS = r"""// api/ask.js -- written by the static_site component (site_type: chat, backend: direct). A Vercel function (Node 18+).
// POST {question, history} -> streams newline-delimited JSON: {"type":"delta","text"} ... then {"type":"done","receipt_id"}.
// It embeds the question (OpenAI), searches the pgvector table context_engineering_pipeline built (chunks flagged
// feedback_quarantined by its receipts: policy are skipped), and streams Claude's answer from those passages.
// With receipts configured it records which chunks were retrieved, in the same tables Dagster reads.
const crypto = require("crypto");
const { CFG, db, tableName, kbTable, receiptTable, newReceiptId, readBody, originError, scopeFor } = require("./_kb.js");

let client = null;
function claude() {
  if (!client) {
    const mod = require("@anthropic-ai/sdk");
    const Anthropic = mod.default || mod.Anthropic || mod;
    client = new Anthropic({ apiKey: process.env[CFG.anthropic_api_key_env_var] });
  }
  return client;
}

async function embed(text) {
  if (CFG.embed_provider === "voyage") {
    // input_type "query" pairs with the build's "document" embeddings (Voyage asymmetric retrieval).
    const vkey = process.env[CFG.voyage_api_key_env_var];
    if (!vkey) throw new Error(`${CFG.voyage_api_key_env_var} is not set on the host`);
    const body = { model: CFG.embed_model, input: [text], input_type: "query" };
    if (CFG.output_dimension) body.output_dimension = CFG.output_dimension;
    const vr = await fetch("https://api.voyageai.com/v1/embeddings", {
      method: "POST", headers: { "Content-Type": "application/json", Authorization: `Bearer ${vkey}` },
      body: JSON.stringify(body),
    });
    if (!vr.ok) throw new Error(`embedding failed: HTTP ${vr.status}`);
    return (await vr.json()).data[0].embedding;
  }
  const key = process.env[CFG.openai_api_key_env_var];
  if (!key) throw new Error(`${CFG.openai_api_key_env_var} is not set on the host`);
  const r = await fetch("https://api.openai.com/v1/embeddings", {
    method: "POST", headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` },
    body: JSON.stringify({ model: CFG.embed_model, input: text }),
  });
  if (!r.ok) throw new Error(`embedding failed: HTTP ${r.status}`);
  return (await r.json()).data[0].embedding;
}

async function retrieve(vec, tables, scope) {
  // One table, or several (one per source) searched as one knowledge base: the nearest top_k across them.
  // scope (personal context): only chunks whose owner field is one of scope.values (and, include_unscoped, no owner).
  let list = Array.isArray(tables) ? tables : [tables || kbTable];
  if (list.length > 1) {  // a source not built yet (no table) is skipped rather than failing the whole search
    const { rows: ok } = await db().query("SELECT t FROM unnest($1::text[]) AS t WHERE to_regclass(t) IS NOT NULL",
      [list.map((t) => t.replace(/"/g, ""))]);
    const have = new Set(ok.map((r) => r.t));
    list = list.filter((t) => have.has(t.replace(/"/g, "")));
    if (!list.length) return [];
  }
  const params = ["[" + vec.join(",") + "]", CFG.top_k];
  let owner = "";
  if (scope) {
    params.push(scope.key, scope.values);
    owner = " AND (lower(metadata->>$3) = ANY($4::text[])" + (scope.include_unscoped ? " OR COALESCE(metadata->>$3, '') = ''" : "") + ")";
  }
  const one = (t) => `(SELECT chunk_id, document, metadata, embedding <=> $1::vector AS distance FROM ${t}
      WHERE COALESCE(metadata->>'feedback_quarantined', 'false') <> 'true'${owner} ORDER BY distance LIMIT $2)`;
  const { rows } = await db().query("SELECT * FROM (" + list.map(one).join(" UNION ALL ") + ") AS hits ORDER BY distance LIMIT $2", params);
  return rows.map((r) => ({ id: r.chunk_id, text: r.document, meta: r.metadata || {}, score: Number(r.distance) }));
}

async function recordReceipt(question, hits, contextName) {
  const id = newReceiptId();
  const c = await db().connect();
  try {
    await c.query("BEGIN");
    await c.query(
      `INSERT INTO ${receiptTable("context_receipts")} (receipt_id, created_at, context_name, purpose, query_hash, eligible_count, excluded_count)
       VALUES ($1, now(), $2, 'web_chat', $3, $4, 0)`,
      [id, contextName || CFG.receipts.context_name, crypto.createHash("sha256").update(question).digest("hex"), hits.length]);
    for (let i = 0; i < hits.length; i++) {
      const m = hits[i].meta;
      await c.query(
        `INSERT INTO ${receiptTable("context_receipt_items")} (receipt_id, item_id, source_asset_key, source_version, source_partition,
           source_code_version, rank, score, selection) VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, 'ranked')`,
        [id, m.chunk_id || hits[i].id, m.source_asset_key || null, m.source_version || null, m.source_code_version || null, i, hits[i].score]);
    }
    await c.query("COMMIT");
    return id;
  } catch (e) {
    await c.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    c.release();
  }
}

function passages(hits) {
  return hits.map((h, i) => {
    const title = h.meta[CFG.title_key] || h.meta[CFG.url_key] || h.id;
    const url = h.meta[CFG.url_key] ? ` (${h.meta[CFG.url_key]})` : "";
    return `[${i + 1}] ${title}${url}\n${h.text}`;
  }).join("\n\n");
}

async function handler(req, res) {
  if (req.method !== "POST") { res.setHeader("Allow", "POST"); return res.status(405).json({ error: "method not allowed" }); }
  const body = readBody(req);
  const refused = originError(req, body);
  if (refused) return res.status(403).json({ error: refused });
  const question = String(body.question || "").trim();
  if (!question) return res.status(400).json({ error: "Ask a question." });
  if (question.length > CFG.max_question_chars) return res.status(400).json({ error: `Keep questions under ${CFG.max_question_chars} characters.` });
  if (CFG.limits) {
    const over = await require("./_limit.js").charge(req);
    if (over) return res.status(429).json({ error: over });
  }
  const turns = Array.isArray(body.history) && CFG.history_turns > 0 ? body.history.slice(-CFG.history_turns) : [];
  const messages = [];
  let budget = CFG.max_history_chars;
  for (const t of turns.slice().reverse()) {
    const q = String((t && t.q) || "").slice(0, 2000), a = String((t && t.a) || "").slice(0, 4000);
    if (!q || !a || (budget -= q.length + a.length) < 0) break;
    messages.unshift({ role: "user", content: q }, { role: "assistant", content: a });
  }
  const t0 = Date.now();
  const scope = scopeFor(req);
  const search = (vec, tables) => retrieve(vec, tables, scope.filter);
  let hits;
  try {
    const last = turns.length ? String(turns[turns.length - 1].q || "") : "";
    hits = await search(await embed(last ? `${last}\n${question}` : question));
  } catch (e) {
    return res.status(502).json({ error: String((e && e.message) || e).slice(0, 300) });
  }
  const receipt = CFG.receipts ? recordReceipt(question, hits).catch((e) => { console.error("receipt not recorded:", e.message); return null; }) : null;
  res.writeHead(200, { "Content-Type": "application/x-ndjson; charset=utf-8", "Cache-Control": "no-store", "X-Accel-Buffering": "no" });
  const log = { answer: "", error: null, done: null };
  const send = (o) => {
    if (o.type === "delta") log.answer += o.text || "";
    else if (o.type === "error") log.error = o.error;
    else if (o.type === "done") log.done = o;
    res.write(JSON.stringify(o) + "\n");
  };
  const finish = async () => {
    if (CFG.receipts && CFG.receipts.log_answers) await logAnswer(req, question, log, t0).catch((e) => console.error("answer not logged:", e.message));
    res.end();
  };
  if (CFG.agent) {
    // Agent tools configured: the docs passages above still go in first (one Claude call answers most questions),
    // and Claude may search more knowledge bases, read the skill, ask Dagster+ or draw charts.
    try {
      const out = await require("./_agent.js").run({ claude, embed, retrieve: search, recordReceipt, passages, question, messages, hits, send,
                                                     user: scope.person });
      const ids = [await receipt, ...(await Promise.all(out.receipts))].filter(Boolean);
      send({ type: "done", receipt_id: ids[0] || null, receipt_ids: ids, model: out.model, retrieved: hits.length, tools: out.tools, ms: Date.now() - t0 });
    } catch (e) {
      send({ type: "error", error: String((e && e.message) || e).slice(0, 300) });
    }
    return finish();
  }
  try {
    messages.push({ role: "user", content: `Documentation passages:\n\n${passages(hits)}\n\nQuestion: ${question}` });
    const stream = claude().beta.messages.stream({
      model: CFG.model, max_tokens: CFG.max_tokens, system: CFG.system_prompt, messages,
      output_config: { effort: CFG.effort },
      betas: ["server-side-fallback-2026-07-01"], fallbacks: "default",  // a declined request is retried on a fallback model
    });
    for await (const ev of stream) {
      if (ev.type === "content_block_delta" && ev.delta.type === "text_delta") send({ type: "delta", text: ev.delta.text });
    }
    const final = await stream.finalMessage();
    if (final.stop_reason === "refusal") send({ type: "error", error: "The model declined to answer this one." });
    send({ type: "done", receipt_id: receipt ? await receipt : null, model: final.model, retrieved: hits.length, ms: Date.now() - t0 });
  } catch (e) {
    send({ type: "error", error: String((e && e.message) || e).slice(0, 300) });
  }
  await finish();
}

// One row per question in <prefix>answer_log -- the table slack_reply's log_answers writes too.
let logReady = null;
async function logAnswer(req, question, log, t0) {
  const table = receiptTable("answer_log");
  if (!logReady) {
    logReady = db().query(`CREATE TABLE IF NOT EXISTS ${table} (answer_id TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL,
        channel TEXT NOT NULL, asked_by TEXT, question TEXT, answer TEXT, receipt_ids TEXT, model TEXT, error TEXT,
        latency_ms INTEGER, source_ref TEXT)`).catch((e) => { logReady = null; throw e; });
  }
  await logReady;
  const d = log.done || {};
  const ids = d.receipt_ids || (d.receipt_id ? [d.receipt_id] : []);
  await db().query(`INSERT INTO ${table} (answer_id, created_at, channel, asked_by, question, answer, receipt_ids, model, error, latency_ms, source_ref)
      VALUES ($1, now(), 'web', $2, $3, $4, $5, $6, $7, $8, $9)`,
    ["web-" + newReceiptId(), require("./_who.js").who(req), question, log.answer, JSON.stringify(ids), d.model || null,
     log.error, Date.now() - t0, String((req.headers && (req.headers.origin || req.headers.referer)) || "") || null]);
}

module.exports = handler;
module.exports.retrieve = retrieve;  // for tests
"""


def _direct_mcp_servers(d: "DirectChatConfig") -> List[Dict[str, Any]]:
    """dagster_plus (shorthand) + mcp_servers, as the function's config: header values keep their ${ENV_VAR} placeholders."""
    out = []
    if d.dagster_plus:
        dp = d.dagster_plus
        out.append({"name": "dagster_plus", "url": dp.url, "label": "Dagster+", "read_only": True, "allow": dp.allow or [],
                    "headers": {"Authorization": "Bearer ${" + dp.token_env_var + "}", "Dagster-Cloud-Organization": dp.organization},
                    "instructions": (f"Live, read-only data about the Dagster+ organization {dp.organization}"
                                     + (f" (default deployment {dp.deployment})" if dp.deployment else "")
                                     + ": runs, failures, assets, freshness, schedules, sensors. Report real numbers and the "
                                       "time window you used.")})
    for srv in d.mcp_servers or []:
        out.append({"name": srv.name, "url": srv.url, "label": srv.label or srv.name, "read_only": srv.read_only,
                    "allow": srv.allow or [], "headers": dict(srv.headers or {}), "instructions": srv.instructions or ""})
    return out


DIRECT_AGENT_SYSTEM_PROMPT = (
    "The user's message starts with passages retrieved from the main knowledge base for the question; when they answer it, "
    "answer from them. Use your tools when they don't, or when the question needs them: search_<name> tools for other "
    "knowledge bases, read_skill_file for the guide's reference files, <server>__<tool> tools for live data from connected "
    "services (see below for what each covers; report real numbers and the time window or filter you used), and make_chart "
    "when asked to chart, plot or trend anything: fetch the data with the live tools (collect_pages for many pages), then pass "
    "the result handles (r1, r2 ...) to make_chart with time_field + bucket or category_field; never copy records by hand. "
    "Be concise. Use Markdown: **bold**, `code`, fenced code blocks, tables, [title](url) links. Never invent APIs, config "
    "keys, function names or numbers; if nothing covers the question, say so. End with a \"Sources\" list linking every "
    "page, file, issue or pull request you used as [title](url) (other live data needs no link)."
)


DASHBOARD_JS = r"""// static_site dashboard: tiles over one dataset, a filter bar, cross-filtering (click a bar, slice or table row),
// per-tile controls, CSV/PNG, and every setting kept in the URL so a link reopens the same view.
(function () {
  "use strict";
  var C = JSON.parse(document.getElementById("dashcfg").textContent);
  var D = JSON.parse(document.getElementById("dashdata").textContent);
  var root = document.getElementById("dash");
  var CLICK = C.cross_filter !== false || !!C.drill;  // chart clicks do something: cross-filter, or open the drill menu
  var PALETTE = window.SITE_COLORS || ["#4f43dd", "#e2603f", "#1f9d8b", "#d4a017", "#8e44ad", "#2c7be5", "#c0392b", "#16a085", "#e67e22", "#34495e", "#7f8c8d", "#95a5a6"];
  var RAMP = window.SITE_RAMP || ["#ecebfb", "#a7a1ef", PALETTE[0], "#2a2190"];  // light to dark, for heat maps
  // black or white words, whichever can be read on that color
  function wordsOn(c) { return [1, 3, 5].reduce(function (sum, at, n) { return sum + Math.pow(parseInt(c.substr(at, 2), 16) / 255, 2.2) * [0.2126, 0.7152, 0.0722][n]; }, 0) > 0.3 ? "#0b0b0b" : "#fff"; }
  var col, T, N, times, dataEpoch = 0;
  function setData(d) {  // the rows embedded in the page, or (live mode) the rows api/dash just returned
    D = d; col = {}; D.columns.forEach(function (c, i) { col[c] = i; });
    T = D.types || {}; N = D.rows.length; times = {}; dataEpoch++;
    D.columns.forEach(function (c) {
      if (T[c] === "time") times[c] = D.rows.map(function (r) { var v = r[col[c]]; return v == null ? NaN : (typeof v === "number" ? (v < 1e12 ? v * 1000 : v) : Date.parse(v)); });
    });
  }
  setData(D);
  function cell(i, c) { return D.rows[i][col[c]]; }
  function key(v) { return v == null || v === "" ? "(empty)" : String(v); }
  function esc(s) { return String(s).replace(/[&<>"']/g, function (ch) { return {"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[ch]; }); }
  var WD = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"], MO = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var HOURS = []; for (var h = 0; h < 24; h++) HOURS.push((h < 10 ? "0" : "") + h + ":00");
  var DERIVED = {weekday: WD, hour_of_day: HOURS, month_of_year: MO};  // buckets that fold time into a repeating category
  var LISTS = {path: 1, rows: 1, cols: 1, columns: 1, sets: 1, bands: 1};  // tile settings that hold several columns (comma-separated in the URL)
  function listOf(v) { return v == null || v === "" ? [] : Array.isArray(v) ? v : String(v).split(",").filter(Boolean); }
  function el(tag, cls, text) { var e = document.createElement(tag); if (cls) e.className = cls; if (text != null) e.textContent = text; return e; }

  // ---- state <-> URL: f.<col>=a|b (values), from, to, q.<col> (search), r.<col>=lo~hi (range), t<i>.<setting>
  var S = {f: {}, q: {}, r: {}, from: "", to: "", tiles: {}, tab: ""};
  (function load() {
    var p = new URLSearchParams(location.search);
    p.forEach(function (v, k) {
      if (k.indexOf("f.") === 0) S.f[k.slice(2)] = v.split("|");
      else if (k.indexOf("q.") === 0) S.q[k.slice(2)] = v;
      else if (k.indexOf("r.") === 0) S.r[k.slice(2)] = v.split("~").map(function (x) { return x === "" ? null : Number(x); });
      else if (k === "from" || k === "to" || k === "tab") S[k] = v;
      else { var m = /^t(\d+)\.(\w+)$/.exec(k); if (m) { (S.tiles[m[1]] = S.tiles[m[1]] || {})[m[2]] = v; } }
    });
    if (!p.has("from") && !p.has("to") && C.default_range) S.from = presetFrom(C.default_range);
    if (C.editable && p.get("L")) {  // an edited layout (edit mode): the whole tiles list, base64url JSON
      var t = null; try { t = JSON.parse(decodeURIComponent(escape(atob(p.get("L").replace(/-/g, "+").replace(/_/g, "/"))))); } catch (e) {}
      if (Array.isArray(t)) { C.tiles = t.map(cleanTile).filter(Boolean); S.layout = p.get("L"); }
    }
    S.edit = !!C.editable && p.get("edit") === "1";
  })();
  // a tile that didn't come from YAML (a URL layout, edit mode, Ask): only known settings, a known kind
  function cleanTile(t) {
    if (!t || typeof t !== "object" || Array.isArray(t)) return null;
    var out = {title: String(t.title == null ? "" : t.title)};
    Object.keys(t).forEach(function (k) { if ((C.tile_keys || []).indexOf(k) >= 0 && k !== "title" && t[k] != null && t[k] !== "") out[k] = t[k]; });
    if ((C.tile_kinds || []).indexOf(out.kind) < 0) out.kind = "bar";
    out.width = Math.max(1, Math.min(4, Number(out.width) || 2));
    return out;
  }
  function save() {
    var p = new URLSearchParams();
    Object.keys(S.f).forEach(function (c) { if (S.f[c].length) p.set("f." + c, S.f[c].join("|")); });
    Object.keys(S.q).forEach(function (c) { if (S.q[c]) p.set("q." + c, S.q[c]); });
    Object.keys(S.r).forEach(function (c) { var r = S.r[c]; if (r && (r[0] != null || r[1] != null)) p.set("r." + c, (r[0] == null ? "" : r[0]) + "~" + (r[1] == null ? "" : r[1])); });
    if (S.from) p.set("from", S.from);
    if (S.to) p.set("to", S.to);
    if (S.tab && S.tab !== TABS[0]) p.set("tab", S.tab);
    if (S.layout) p.set("L", S.layout);
    if (S.edit) p.set("edit", "1");
    if (!S.from && !S.to && C.default_range) p.set("from", "");
    Object.keys(S.tiles).forEach(function (i) { var o = S.tiles[i]; Object.keys(o).forEach(function (k) { if (o[k] !== undefined && o[k] !== null) p.set("t" + i + "." + k, o[k]); }); });
    var qs = p.toString();
    try { history.replaceState(null, "", location.pathname + (qs ? "?" + qs : "") + location.hash); } catch (e) {}  // sandboxed previews (srcdoc iframes) refuse URL changes
  }
  // A link into the workbook page (site_type pages / dashboard.workbook_url) that opens the rows these filters (and a
  // tile's where) select. The workbook reads its view from #v=<base64 JSON>; q holds its filters.
  function workbookHref(where, ranges) {
    var q = {};
    Object.keys(S.f).forEach(function (c) { if (S.f[c] && S.f[c].length) q[c] = {v: S.f[c].map(function (v) { return v === "(empty)" ? null : v; })}; });
    Object.keys(S.q).forEach(function (c) { if (S.q[c]) q[c] = {s: S.q[c]}; });
    Object.keys(S.r).forEach(function (c) { var r = S.r[c]; if (r && (r[0] != null || r[1] != null)) q[c] = {lo: r[0] == null ? "" : r[0], hi: r[1] == null ? "" : r[1]}; });
    if (C.time_column && (S.from || S.to)) q[C.time_column] = {from: S.from || "", to: S.to || ""};
    Object.keys(where || {}).forEach(function (c) {
      if (col[c] === undefined) return; var v = where[c];
      if (v && typeof v === "object" && !Array.isArray(v)) {  // a comparison: its bounds as the workbook's range (!= isn't carried)
        var lo = v[">="] != null ? v[">="] : v[">"], hi = v["<="] != null ? v["<="] : v["<"];
        if (lo != null || hi != null) q[c] = T[c] === "time" ? {from: lo == null ? "" : String(lo).slice(0, 10), to: hi == null ? "" : String(hi).slice(0, 10)} : {lo: lo == null ? "" : lo, hi: hi == null ? "" : hi};
        return;
      }
      q[c] = {v: (Array.isArray(v) ? v : [v]).map(function (x) { return x == null ? null : String(x); })};
    });
    Object.keys(ranges || {}).forEach(function (c) { q[c] = {from: ranges[c][0], to: ranges[c][1]}; });
    var v = btoa(unescape(encodeURIComponent(JSON.stringify({q: q})))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
    return String(C.workbook_url).replace(/#.*$/, "") + "#v=" + v;
  }
  function presetFrom(preset) {
    var m = /^(\d+)([dwmy])$/.exec(preset || ""); if (!m) return "";
    var d = new Date(), n = Number(m[1]);
    if (m[2] === "d") d.setUTCDate(d.getUTCDate() - n); else if (m[2] === "w") d.setUTCDate(d.getUTCDate() - 7 * n);
    else if (m[2] === "m") d.setUTCMonth(d.getUTCMonth() - n); else d.setUTCFullYear(d.getUTCFullYear() - n);
    return d.toISOString().slice(0, 10);
  }

  // ---- filtering. A tile ignores value filters on its own x column, so the bars you clicked stay visible (highlighted).
  function rowsFor(skipCol, win) {  // win [lo, hi] (ms) replaces the date range: period-over-period reads an earlier window
    var skip = [].concat(skipCol || []);
    var tc = C.time_column, lo = win ? win[0] : S.from ? Date.parse(S.from) : null, hi = win ? win[1] : S.to ? Date.parse(S.to) + 86399999 : null;
    var fcols = Object.keys(S.f).filter(function (c) { return skip.indexOf(c) < 0 && S.f[c].length && col[c] !== undefined; });
    var fsets = fcols.map(function (c) { var s = {}; S.f[c].forEach(function (v) { s[v] = 1; }); return s; });
    var qcols = Object.keys(S.q).filter(function (c) { return S.q[c] && col[c] !== undefined; });
    var qs = qcols.map(function (c) { return S.q[c].toLowerCase(); });
    var rcols = Object.keys(S.r).filter(function (c) { return S.r[c] && col[c] !== undefined; });
    var out = [];
    for (var i = 0; i < N; i++) {
      if (tc && (lo !== null || hi !== null)) { var t = times[tc][i]; if (isNaN(t) || (lo !== null && t < lo) || (hi !== null && t > hi)) continue; }
      var ok = true, j;
      for (j = 0; ok && j < fcols.length; j++) ok = !!fsets[j][key(cell(i, fcols[j]))];
      for (j = 0; ok && j < qcols.length; j++) ok = String(cell(i, qcols[j]) == null ? "" : cell(i, qcols[j])).toLowerCase().indexOf(qs[j]) >= 0;
      for (j = 0; ok && j < rcols.length; j++) { var v = Number(cell(i, rcols[j])), r = S.r[rcols[j]]; ok = !isNaN(v) && (r[0] == null || v >= r[0]) && (r[1] == null || v <= r[1]); }
      if (ok) out.push(i);
    }
    return out;
  }

  // ---- period over period (tile compare): the window a tile shows and the same window earlier, either the period of the same
  // length just before (previous_period) or an offset (7d, 4w, 1m, 1y). On 'All time' a number compares its last compare_window
  // (7 days by default, ending at the newest row) with the one before, like the summary page.
  var DAY = 86400e3, UNIT = {d: "day", w: "week", m: "month", y: "year"};
  function shiftT(t, n, u) { if (u === "d") return t + n * DAY; if (u === "w") return t + 7 * n * DAY; var d = new Date(t); if (u === "m") d.setUTCMonth(d.getUTCMonth() + n); else d.setUTCFullYear(d.getUTCFullYear() + n); return d.getTime(); }
  function timeSpan(c) { var lo = Infinity, hi = -Infinity, ts = times[c] || []; for (var i = 0; i < ts.length; i++) { if (ts[i] < lo) lo = ts[i]; if (ts[i] > hi) hi = ts[i]; } return lo === Infinity ? null : [lo, hi]; }
  var WINDOWS = {day: [1, "last day"], week: [7, "last 7 days"], month: [30, "last 30 days"], quarter: [90, "last 90 days"]};
  function compareOf(s, chart) {
    var tc = C.time_column;
    if (!s.compare || s.compare === "off" || !tc || !times[tc]) return null;
    var span = timeSpan(tc); if (!span) return null;
    var cur, label = "", windowed = !S.from && !S.to && !chart;
    if (windowed) { var w = WINDOWS[s.compare_window] || WINDOWS.week; cur = [span[1] + 1 - w[0] * DAY, span[1]]; label = w[1]; }
    else cur = [S.from ? Date.parse(S.from) : span[0], S.to ? Date.parse(S.to) + DAY - 1 : Math.max(span[1], Date.now())];
    var m = /^(\d+)([dwmy])$/.exec(s.compare), back, fwd, what;
    if (m) { var n = Number(m[1]); back = function (t) { return shiftT(t, -n, m[2]); }; fwd = function (t) { return shiftT(t, n, m[2]); }; what = (n === 1 ? "a " + UNIT[m[2]] : n + " " + UNIT[m[2]] + "s") + " earlier"; }
    else { var len = cur[1] - cur[0] + 1; back = function (t) { return t - len; }; fwd = function (t) { return t + len; }; what = "previous period"; }
    return {cur: cur, prev: [back(cur[0]), back(cur[1])], fwd: fwd, windowed: windowed, label: label, what: what};
  }
  // the change from prev to cur, as the summary page writes it: +12% (or +1.5 pts for a percent), colored by which way is good
  function changeOf(cur, prev, s) {
    if (cur == null) return {text: "–", tone: "flat"};
    var change = prev == null || prev === 0 ? null : (cur - prev) / Math.abs(prev), moved = prev != null && cur !== prev, text;
    if (s.format === "percent" && prev != null) { var d = (cur - prev) * 100; text = (d >= 0 ? "+" : "−") + Math.abs(d).toFixed(1) + " pts"; }
    else if (change !== null) text = (change >= 0 ? "+" : "−") + (Math.abs(change) * 100).toFixed(Math.abs(change) < 0.1 ? 1 : 0) + "%";
    else text = cur && !prev ? "new" : "±0%";
    if (change !== null && Math.abs(change) < 0.0005) { moved = false; if (s.format !== "percent") text = "±0%"; }
    var good = s.good || "up", tone = !moved || good === "none" ? "flat" : (cur > prev) === (good === "up") ? "good" : "bad";
    return {text: (moved ? (cur > prev ? "▲ " : "▼ ") : "") + text, tone: tone};
  }
  // ---- conditional formatting (tile format_rules): the first rule a value matches gives its text and background color
  var TONE = {good: "#17803d", bad: "#b42318", warn: "#b45309", muted: "#6b7280"}, TONEBG = {good: "#dcf5e3", bad: "#fde2e1", warn: "#fef3c7", muted: "rgba(127,127,127,.15)"};
  function cssColor(v, names) { return names[v] || (/^#[0-9a-f]{3,8}$/i.test(v || "") ? v : ""); }
  function ruleFor(s, c, v) {
    var rules = Array.isArray(s.format_rules) ? s.format_rules : [];
    if (!rules.length || v == null || v === "") return "";
    for (var n = 0; n < rules.length; n++) {
      var r = rules[n] || {}, x = Number(v), t = Number(r.value), ok;
      if (r.column ? r.column !== c : typeof v !== "number") continue;
      if (r.op === "=" || r.op === "!=") { ok = typeof r.value === "number" ? x === t : String(v) === String(r.value); if (r.op === "!=") ok = !ok; }
      else { if (isNaN(x) || isNaN(t)) continue; var op = r.op || ">"; ok = op === ">" ? x > t : op === ">=" ? x >= t : op === "<" ? x < t : op === "<=" ? x <= t : x >= t && x <= Number(r.value2); }
      if (ok) { var fg = cssColor(r.color, TONE), bg = cssColor(r.background, TONEBG); return (fg ? "color:" + fg + ";" : "") + (bg ? "background:" + bg + ";" : ""); }
    }
    return "";
  }
  // ---- top N + Other: the categories past top_n fold into one "Other (n)" entry, which clicks don't filter by
  var OTHERS = {};
  function otherLabel(n) { var l = "Other (" + n + ")"; OTHERS[l] = 1; return l; }
  // ---- text tiles: a small markdown (headings, paragraphs, - lists, **bold**, *italic*, `code`, [links](https://...)), escaped first
  function mdInline(t) {
    return esc(t).replace(/`([^`]+)`/g, "<code>$1</code>").replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>").replace(/\*([^*]+)\*/g, "<i>$1</i>")
      .replace(/\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/g, '<a class="dlink" href="$2" target="_blank" rel="noopener noreferrer">$1</a>');
  }
  function mdHtml(src) {
    var out = [], list = null, para = [];
    function flushPara() { if (para.length) { out.push("<p>" + mdInline(para.join(" ")) + "</p>"); para = []; } }
    function flush() { flushPara(); if (list) { out.push("<ul>" + list.join("") + "</ul>"); list = null; } }
    String(src || "").split(/\r?\n/).forEach(function (line) {
      var h = /^(#{1,3})\s+(.*)$/.exec(line), li = /^\s*[-*]\s+(.*)$/.exec(line);
      if (h) { flush(); var lv = h[1].length + 3; out.push("<h" + lv + ">" + mdInline(h[2]) + "</h" + lv + ">"); }
      else if (li) { flushPara(); (list = list || []).push("<li>" + mdInline(li[1]) + "</li>"); }
      else if (!line.trim()) flush();
      else { if (list) flush(); para.push(line.trim()); }
    });
    flush(); return out.join("");
  }

  // ---- aggregation: count, count_distinct, sum, avg, min, max, median and percentiles (p90: the 90th, linear between the
  // two nearest values like pandas' quantile; those keep every value in v)
  var QUANT = {};
  function quant(agg) {
    if (!(agg in QUANT)) { var m = /^p(\d{1,2})$/.exec(agg || ""); QUANT[agg] = agg === "median" ? 0.5 : m ? Number(m[1]) / 100 : null; }
    return QUANT[agg];
  }
  function pctl(v, q) {
    var a = v.slice().sort(function (x, y) { return x - y; }), p = (a.length - 1) * q, lo = Math.floor(p);
    return lo + 1 < a.length ? a[lo] + (a[lo + 1] - a[lo]) * (p - lo) : a[lo];
  }
  function acc() { return {n: 0, s: 0, lo: Infinity, hi: -Infinity, d: null}; }
  function add(a, v, agg) {
    if (agg === "count") { a.n++; return; }
    if (agg === "count_distinct") { (a.d = a.d || {})[key(v)] = 1; return; }
    var x = Number(v); if (v == null || v === "" || isNaN(x)) return;
    a.n++; a.s += x; if (x < a.lo) a.lo = x; if (x > a.hi) a.hi = x;
    if (quant(agg) !== null) (a.v = a.v || []).push(x);
  }
  function merge(a, b) { a.n += b.n; a.s += b.s; a.lo = Math.min(a.lo, b.lo); a.hi = Math.max(a.hi, b.hi); if (b.d) { a.d = a.d || {}; for (var k in b.d) a.d[k] = 1; } if (b.v) a.v = (a.v || []).concat(b.v); return a; }
  function result(a, agg) {
    if (!a) return agg === "count" || agg === "count_distinct" || agg === "sum" ? 0 : null;
    if (agg === "count") return a.n;
    if (agg === "count_distinct") return a.d ? Object.keys(a.d).length : 0;
    if (agg === "sum") return a.s;
    if (!a.n) return null;
    if (quant(agg) !== null) return a.v ? pctl(a.v, quant(agg)) : null;
    return agg === "avg" ? a.s / a.n : agg === "min" ? a.lo : a.hi;
  }
  var MINUTES = {minute: 1, "5min": 5, "15min": 15};  // sub-hour buckets
  function floorT(t, b) {
    if (MINUTES[b]) { var ms = MINUTES[b] * 60e3; return Math.floor(t / ms) * ms; }
    var d = new Date(t); d.setUTCMinutes(0, 0, 0);
    if (b !== "hour") d.setUTCHours(0);
    if (b === "week") d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7));
    if (b === "month") d.setUTCDate(1);
    return d.getTime();
  }
  function nextT(t, b) { if (MINUTES[b]) return t + MINUTES[b] * 60e3; var d = new Date(t); if (b === "month") { d.setUTCMonth(d.getUTCMonth() + 1); return d.getTime(); } return t + (b === "hour" ? 3600e3 : b === "week" ? 7 * 86400e3 : 86400e3); }
  // a row's value of column c as a category: time columns are bucketed (by period, or folded into weekday/hour/month)
  function axisKey(i, c, b) {
    if (T[c] !== "time") return key(cell(i, c));
    var t = times[c][i]; if (isNaN(t)) return null;
    var d = new Date(t);
    if (b === "weekday") return WD[(d.getUTCDay() + 6) % 7];
    if (b === "hour_of_day") return HOURS[d.getUTCHours()];
    if (b === "month_of_year") return MO[d.getUTCMonth()];
    return fmtT(floorT(t, b || "day"), b || "day");
  }
  // order of an axis's categories: fixed for weekday/hour/month, ascending for time and numbers, biggest first otherwise
  function axisOrder(c, b, keys, total, s) {  // s: the tile, for x_sort / sort (keys then come in first-seen order)
    var how = s && s.x_sort;
    if (how === "label") return labelSort(keys, s.sort);
    if (how === "none") return keys.slice();
    if (how === "value") return keys.slice().sort(function (a, z) { return ((total[z] || 0) - (total[a] || 0)) * (s.sort === "asc" ? -1 : 1) || (a < z ? -1 : 1); });
    if (T[c] === "time" && DERIVED[b]) return DERIVED[b].filter(function (k) { return keys.indexOf(k) >= 0; });
    if (T[c] === "time") return keys.slice().sort();
    if (T[c] === "number") return keys.slice().sort(function (a, z) { return Number(a) - Number(z); });
    return keys.slice().sort(function (a, z) { return (total[z] || 0) - (total[a] || 0) || (a < z ? -1 : 1); });
  }
  // x_sort label: A to Z with digit runs compared as numbers (09:00 < 10:00, 2-Med < 10-Low); sort desc reverses
  var COLLATE = typeof Intl !== "undefined" && Intl.Collator ? new Intl.Collator(undefined, {numeric: true, sensitivity: "base"}) : null;
  function labelCmp(a, z) { a = String(a); z = String(z); return COLLATE ? COLLATE.compare(a, z) : a < z ? -1 : a > z ? 1 : 0; }
  function labelSort(keys, dir) {
    var out = keys.slice().sort(labelCmp);
    return dir === "desc" ? out.reverse() : out;
  }
  function fmtT(t, b) { var s = new Date(t).toISOString(); return MINUTES[b] ? s.slice(0, 16).replace("T", " ") : b === "hour" ? s.slice(0, 13).replace("T", " ") + ":00" : b === "month" ? s.slice(0, 7) : s.slice(0, 10); }

  // A tile's spec with its URL overrides applied (and its drill-by steps: each narrows to what was clicked and re-splits by a column).
  function spec(i) { var t = C.tiles[i], o = S.tiles[i] || {}, s = {}; for (var k in t) s[k] = t[k]; for (var k2 in o) s[k2] = o[k2] === "" ? null : o[k2];
    for (var l in LISTS) if (o[l] !== undefined) s[l] = listOf(o[l]);
    delete s.drill; if (o.drill) applyDrill(s, drillSteps(o.drill));
    return s; }
  function drillSteps(v) { try { var st = typeof v === "string" ? JSON.parse(v) : v; return Array.isArray(st) ? st : []; } catch (e) { return []; } }
  function pairKey(p) { return p[2] ? p[0] + "@" + p[2] : p[0]; }  // a time bucket matches by its label: "ordered_at@month" = "2026-10"
  function applyDrill(s, steps) {
    steps.forEach(function (st) {
      if (!st || !st.x || col[st.x] === undefined) return;
      var w = {}, k; for (k in s.where || {}) w[k] = s.where[k];
      (st.where || []).forEach(function (p) { w[pairKey(p)] = p[1]; if (p[0] === s.group) s.group = null; });
      s.where = w; s.x = st.x; s.compare = null; s.facet = null;
      if ((s.kind === "line" || s.kind === "area") && T[st.x] !== "time") s.kind = "bar";
    });
  }
  // rows whose column equals a value or one of a list ({status: FAILURE}); a "col@bucket" key matches a time bucket's label.
  // {col: {">=": 60, "<": 300}} compares (numbers, or dates on a time column); {col: {"!=": x or [x, y]}} leaves those out.
  // On a time column an ISO string matches that instant and a date alone (2026-12-01) the whole UTC day.
  var DATE_ONLY = /^\d{4}-\d{2}-\d{2}$/;
  function timeMatcher(want) {
    var spans = want.map(function (w) { var t = Date.parse(w); return isNaN(t) ? null : [t, t + (DATE_ONLY.test(w) ? 86400e3 : 1)]; }).filter(Boolean);
    return function (t) { return !isNaN(t) && spans.some(function (r) { return t >= r[0] && t < r[1]; }); };
  }
  function whereFilter(idx, where) {
    function strs(v) { return [].concat(v).map(function (x) { return x === true ? "true" : x === false ? "false" : String(x); }); }
    function matcher(cc, bk, want) {  // row n -> whether column cc equals one of want
      if (bk) return function (n) { return want.indexOf(axisKey(n, cc, bk)) >= 0; };
      var tm = T[cc] === "time" && times[cc] ? timeMatcher(want) : null;
      return function (n) { return want.indexOf(key(cell(n, cc))) >= 0 || (tm !== null && tm(times[cc][n])); };
    }
    Object.keys(where || {}).forEach(function (c) {
      var at = c.lastIndexOf("@"), bk = col[c] === undefined && at > 0 && col[c.slice(0, at)] !== undefined ? c.slice(at + 1) : null, cc = bk ? c.slice(0, at) : c;
      var w = where[c];
      if (w && typeof w === "object" && !Array.isArray(w)) {
        if (col[cc] === undefined) return;
        Object.keys(w).forEach(function (op) {
          if (op === "!=") { var is = matcher(cc, null, strs(w[op])); idx = idx.filter(function (n) { return !is(n); }); return; }
          var tm = T[cc] === "time", ref = tm ? Date.parse(w[op]) : Number(w[op]);
          if (isNaN(ref) || [">", ">=", "<", "<="].indexOf(op) < 0) return;
          if (tm && DATE_ONLY.test(String(w[op])) && (op === "<=" || op === ">")) { ref += 86400e3; op = op === "<=" ? "<" : ">="; }  // a date alone is its whole day
          idx = idx.filter(function (n) {
            var raw = tm ? null : cell(n, cc), x = tm ? times[cc][n] : (raw == null || raw === "" ? NaN : Number(raw));
            return !isNaN(x) && (op === ">" ? x > ref : op === ">=" ? x >= ref : op === "<" ? x < ref : x <= ref);
          });
        });
        return;
      }
      var is = matcher(cc, bk, strs(w));
      idx = idx.filter(is);
    });
    return idx;
  }
  function measureOf(s, i, c) { return s.value ? cell(i, s.value) : (aggOf(s) === "count_distinct" ? cell(i, c) : 1); }
  function aggOf(s) { return s.agg || (s.value ? "sum" : "count"); }

  // {labels, keys, series[{name, values}]} for a chart tile; keys are the raw x values (for clicks).
  function series(s, idx, shift) {  // shift(t): move each row's time first (an earlier period laid over this one)
    var b = s.bucket || "day", derived = s.x && T[s.x] === "time" && DERIVED[b];
    var agg = aggOf(s), isTime = s.x && T[s.x] === "time" && !derived;
    var groups = {}, totals = {}, xs = {}, seen = [], lo = Infinity, hi = -Infinity;
    for (var n = 0; n < idx.length; n++) {
      var i = idx[n], x;
      if (isTime) { var t = times[s.x][i]; if (isNaN(t)) continue; x = floorT(shift ? shift(t) : t, b); if (x < lo) lo = x; if (x > hi) hi = x; }
      else { x = axisKey(i, s.x, b); if (x == null) continue; }
      var g = s.group ? key(cell(i, s.group)) : (s.value ? s.value : "count");
      var gm = groups[g] || (groups[g] = {}), a = gm[x] || (gm[x] = acc());
      add(a, s.value ? cell(i, s.value) : (agg === "count_distinct" ? cell(i, s.x) : 1), agg);
      if (!xs[x]) { xs[x] = 1; seen.push(x); }
    }
    var keys;
    if (isTime) {
      if (lo === Infinity) return {labels: [], keys: [], series: []};
      if (S.from && C.time_column === s.x) lo = Math.min(lo, floorT(Date.parse(S.from), b));
      if (S.to && C.time_column === s.x && Date.parse(S.to) <= Date.now()) hi = Math.max(hi, floorT(Date.parse(S.to), b));
      var cap = MINUTES[b] ? 1440 : 1000;  // a day of minutes
      keys = []; for (var k = lo; k <= hi && keys.length < cap; k = nextT(k, b)) keys.push(k);
    } else if (derived) {
      keys = derived.slice();
    } else {
      var tot = {};
      Object.keys(groups).forEach(function (g) { Object.keys(groups[g]).forEach(function (x) { var a = tot[x] || (tot[x] = acc()); merge(a, groups[g][x]); }); });
      keys = Object.keys(xs);
      var byValue = function (a, c) { var d = (result(tot[c], agg) || 0) - (result(tot[a], agg) || 0); return s.sort === "asc" ? -d : d; };
      if (s.x_sort === "value") keys.sort(byValue);
      else if (s.x_sort === "label" || s.x_sort === "none") keys = seen.slice();
      else if (T[s.x] === "number" && !s.sort) keys.sort(function (a, c) { return Number(a) - Number(c); });
      else keys.sort(byValue);
      var topN = Number(s.top_n) || 0;
      if (topN && keys.length > topN) {
        var big = s.x_sort === "label" || s.x_sort === "none" ? keys.slice().sort(byValue) : keys, keep = {};
        big.slice(0, topN).forEach(function (x) { keep[x] = 1; });
        var rest = keys.filter(function (x) { return !keep[x]; }), ol = otherLabel(rest.length);
        keys = keys.filter(function (x) { return keep[x]; }); if (s.x_sort === "label") keys = labelSort(keys, s.sort); keys = keys.concat([ol]);
        Object.keys(groups).forEach(function (g) { var o = null; rest.forEach(function (x) { if (groups[g][x]) o = merge(o || acc(), groups[g][x]); }); if (o) groups[g][ol] = o; });
      } else { if (s.x_sort === "label") keys = labelSort(keys, s.sort); keys = keys.slice(0, Number(s.limit) || 25); }
    }
    var names = Object.keys(groups);
    names.forEach(function (g) { totals[g] = 0; keys.forEach(function (x) { totals[g] += Math.abs(result(groups[g][x], agg) || 0); }); });
    names.sort(function (a, c) { return totals[c] - totals[a]; });
    if (names.length > 12) {
      var other = {};
      names.slice(11).forEach(function (g) { keys.forEach(function (x) { if (groups[g][x]) { other[x] = merge(other[x] || acc(), groups[g][x]); } }); });
      groups["other"] = other; names = names.slice(0, 11).concat(["other"]);
    }
    return {labels: keys.map(function (x) { return isTime ? fmtT(x, b) : x; }), keys: keys,
            series: names.map(function (g) { return {name: g, values: keys.map(function (x) { return result(groups[g][x], agg); })}; })};
  }

  function fmtNum(v, f) {
    if (v == null || isNaN(v)) return "–";
    if (f === "percent") return (v * 100).toLocaleString(undefined, {maximumFractionDigits: 1}) + "%";
    if (f === "currency") return v.toLocaleString(undefined, {style: "currency", currency: C.currency || "USD", maximumFractionDigits: Math.abs(v) >= 100 ? 0 : 2});
    if (f === "duration") { var s = Math.round(v); return s >= 3600 ? (s / 3600).toFixed(1) + " h" : s >= 60 ? (s / 60).toFixed(1) + " min" : s + " s"; }
    if (f === "compact") return v.toLocaleString(undefined, {notation: "compact", maximumFractionDigits: 1});
    return v.toLocaleString(undefined, {maximumFractionDigits: Math.abs(v) >= 100 ? 0 : 2});
  }

  // ---- libraries, loaded once and only when a tile needs them
  var libs = {};
  function load(name, src, css) {
    if (!libs[name]) libs[name] = new Promise(function (ok, bad) {
      [].concat(css || []).forEach(function (href) { var l = document.createElement("link"); l.rel = "stylesheet"; l.href = href; document.head.appendChild(l); });
      var s = document.createElement("script"); s.crossOrigin = "anonymous"; s.src = src; s.onload = function () { ok(); }; s.onerror = bad; document.head.appendChild(s);
    });
    return libs[name];
  }
  var chartLib = function () { return load("chart", "https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"); };
  var ecLib = function () { return load("echarts", "https://cdn.jsdelivr.net/npm/echarts@6.1.0/dist/echarts.min.js"); };
  var heatLib = function () { return mapLib().then(function () { return load("heat", "https://cdn.jsdelivr.net/npm/leaflet.heat@0.2.0/dist/leaflet-heat.js"); }); };
  var clusterLib = function () {
    return mapLib().then(function () {
      return load("cluster", "https://cdn.jsdelivr.net/npm/leaflet.markercluster@1.5.3/dist/leaflet.markercluster.js",
                  ["https://cdn.jsdelivr.net/npm/leaflet.markercluster@1.5.3/dist/MarkerCluster.css", "https://cdn.jsdelivr.net/npm/leaflet.markercluster@1.5.3/dist/MarkerCluster.Default.css"]);
    });
  };
  var GEO = {world: "https://cdn.jsdelivr.net/gh/nvkelso/natural-earth-vector@v5.1.2/geojson/ne_110m_admin_0_countries.geojson",
             us_states: "https://cdn.jsdelivr.net/gh/PublicaMundi/MappingAPI@master/data/geojson/us-states.json"};
  var geoCache = {};
  function geojson(src) { var u = GEO[src] || src; return geoCache[u] || (geoCache[u] = fetch(u).then(function (r) { if (!r.ok) throw new Error("GeoJSON " + r.status); return r.json(); })); }
  var mapLib = function () { return load("leaflet", "https://unpkg.com/leaflet@1.9.4/dist/leaflet.js", "https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"); };

  // ---- filter bar
  var bar = el("div", "dfilters"); root.appendChild(bar);
  var chipsRow = el("div", "dchips"); root.appendChild(chipsRow);
  // tabs: tiles with a tab name show on that tab; tiles without one show on every tab. Filters apply across tabs.
  var TABS = []; C.tiles.forEach(function (t) { if (t.tab && TABS.indexOf(t.tab) < 0) TABS.push(t.tab); });
  var tabBar = el("div", "dtabs"); tabBar.setAttribute("role", "tablist");
  if (TABS.length) root.appendChild(tabBar);
  function activeTab() { return TABS.indexOf(S.tab) >= 0 ? S.tab : TABS[0]; }
  function drawTabs() {
    tabBar.innerHTML = "";
    TABS.forEach(function (name) {
      var b = el("button", "dtab", name); b.type = "button"; b.setAttribute("role", "tab"); b.setAttribute("aria-selected", String(name === activeTab()));
      b.addEventListener("click", function () { S.tab = name; refresh(); });
      tabBar.appendChild(b);
    });
  }
  var editBar = el("div", "deditbar"); editBar.hidden = true; if (C.editable) root.appendChild(editBar);
  var grid = el("div", "dgrid"); root.appendChild(grid);
  function distinct(c) {
    var cnt = {}; for (var i = 0; i < N; i++) { var k = key(cell(i, c)); cnt[k] = (cnt[k] || 0) + 1; }
    return Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a] || (a < b ? -1 : 1); }).slice(0, 500);
  }
  // a cascading filter (depends_on) lists the values left by the filters it depends on, with counts; picked values stay listed
  function cascadeValues(c, deps) {
    var skip = Object.keys(S.f).concat(Object.keys(S.q), Object.keys(S.r)).filter(function (k) { return deps.indexOf(k) < 0; }).concat([c]);
    var idx = rowsFor(skip, deps.indexOf(C.time_column) >= 0 ? null : [null, null]), cnt = {};
    idx.forEach(function (n) { var k = key(cell(n, c)); cnt[k] = (cnt[k] || 0) + 1; });
    var out = Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a] || (a < b ? -1 : 1); }).slice(0, 500);
    (S.f[c] || []).forEach(function (v) { if (!cnt[v]) { out.unshift(v); cnt[v] = 0; } });
    return {vals: out, cnt: cnt};
  }
  function filterType(f) { if (f.type) return f.type; var t = T[f.column]; return t === "time" ? "date_range" : t === "number" ? "range" : "multiselect"; }
  var filterUi = [];
  function buildFilters() {
    var fs = (C.filters || []).slice();
    if (C.time_column && !fs.some(function (f) { return f.column === C.time_column; })) fs.unshift({column: C.time_column, type: "date_range"});
    fs.forEach(function (f) {
      var type = filterType(f), lab = el("div", "dfilter"), name = el("span", "dflabel", f.label || (f.column.charAt(0).toUpperCase() + f.column.slice(1)).replace(/_+/g, " ")); lab.appendChild(name);
      if (type === "date_range") {
        var preset = el("select"), from = el("input"), to = el("input");
        [["", "All time"], ["7d", "Last 7 days"], ["30d", "Last 30 days"], ["90d", "Last 90 days"], ["1y", "Last year"], ["custom", "Custom"]].forEach(function (o) { var op = el("option", null, o[1]); op.value = o[0]; preset.appendChild(op); });
        from.type = to.type = "date"; from.setAttribute("aria-label", "From"); to.setAttribute("aria-label", "To");
        lab.appendChild(preset); lab.appendChild(from); lab.appendChild(to);
        var sync = function () {
          from.value = S.from; to.value = S.to;
          var match = ["7d", "30d", "90d", "1y"].filter(function (p) { return presetFrom(p) === S.from && !S.to; })[0];
          preset.value = !S.from && !S.to ? "" : match || "custom";
        };
        preset.addEventListener("change", function () { if (preset.value !== "custom") { S.from = presetFrom(preset.value); S.to = ""; } refresh(); });
        from.addEventListener("change", function () { S.from = from.value; refresh(); });
        to.addEventListener("change", function () { S.to = to.value; refresh(); });
        filterUi.push(sync);
      } else if (type === "range") {
        var lo = el("input"), hi = el("input"); lo.type = hi.type = "number"; lo.placeholder = "min"; hi.placeholder = "max";
        lab.appendChild(lo); lab.appendChild(hi);
        var setR = function () { S.r[f.column] = [lo.value === "" ? null : Number(lo.value), hi.value === "" ? null : Number(hi.value)]; refresh(); };
        lo.addEventListener("change", setR); hi.addEventListener("change", setR);
        filterUi.push(function () { var r = S.r[f.column] || [null, null]; lo.value = r[0] == null ? "" : r[0]; hi.value = r[1] == null ? "" : r[1]; });
      } else if (type === "search") {
        var q = el("input"); q.type = "search"; q.placeholder = "contains…"; lab.appendChild(q);
        var timer = null;
        q.addEventListener("input", function () { clearTimeout(timer); timer = setTimeout(function () { S.q[f.column] = q.value; refresh(); }, 250); });
        filterUi.push(function () { if (document.activeElement !== q) q.value = S.q[f.column] || ""; });
      } else {  // multiselect / select: a dropdown of values, most common first
        var dd = el("details", "ddrop"), sum = el("summary"), panel = el("div", "ddpanel"), find = el("input"), list = el("div", "ddlist");
        find.type = "search"; find.placeholder = "Find…"; panel.appendChild(find); panel.appendChild(list); dd.appendChild(sum); dd.appendChild(panel); lab.appendChild(dd);
        var vals = null, valsEpoch = -1, single = type === "select", deps = listOf(f.depends_on), counts = null;
        var draw = function () {
          if (deps.length) { var cv = cascadeValues(f.column, deps); vals = cv.vals; counts = cv.cnt; }
          else if (valsEpoch !== dataEpoch) { vals = distinct(f.column); valsEpoch = dataEpoch; }
          var sel = S.f[f.column] || [], needle = find.value.toLowerCase();
          list.innerHTML = "";
          vals.filter(function (v) { return !needle || v.toLowerCase().indexOf(needle) >= 0; }).slice(0, 200).forEach(function (v) {
            var row = el("label", "ddopt"), box = el("input"); box.type = single ? "radio" : "checkbox"; box.name = "f-" + f.column; box.checked = sel.indexOf(v) >= 0;
            box.addEventListener("change", function () {
              var cur = (S.f[f.column] || []).slice();
              if (single) cur = box.checked ? [v] : []; else if (box.checked) cur.push(v); else cur = cur.filter(function (x) { return x !== v; });
              S.f[f.column] = cur; refresh();
            });
            row.appendChild(box); row.appendChild(document.createTextNode(" " + v)); if (counts) row.appendChild(el("span", "ddn", counts[v].toLocaleString())); list.appendChild(row);
          });
        };
        dd.addEventListener("toggle", function () { if (dd.open) { draw(); find.focus(); } });
        find.addEventListener("input", draw);
        filterUi.push(function () { var sel = S.f[f.column] || []; sum.textContent = !sel.length ? "All" : sel.length === 1 ? sel[0] : sel.length + " selected"; if (dd.open) draw(); });
      }
      bar.appendChild(lab);
    });
    if (C.workbook_url) {  // the same rows in the workbook, with these filters applied there
      var wbl = el("a", "dbtn dwb", "Open in workbook ↗"); wbl.href = C.workbook_url;
      ["mouseenter", "focus", "mousedown", "click"].forEach(function (e) { wbl.addEventListener(e, function () { wbl.href = workbookHref(); }); });  // hover, middle-click and Copy link address get the filtered view too
      bar.appendChild(wbl);
    }
    if (C.editable) {
      var edit = el("button", "dbtn dedbtn", S.edit ? "Done editing" : "Edit"); edit.type = "button";
      edit.addEventListener("click", function () { setEditing(!S.edit); edit.textContent = S.edit ? "Done editing" : "Edit"; });
      bar.appendChild(edit);
    }
    if (C.ask) {  // a question in plain English -> a tile, written by api/dash_ask (Claude, with the host's key) and added in edit mode
      var askF = el("form", "dask"), askIn = el("input"), askGo = el("button", "dbtn", "Ask"), askSay = el("span", "dcount");
      askIn.type = "text"; askIn.placeholder = C.ask.placeholder || "Ask for a chart"; askIn.maxLength = C.ask.max_question_chars || 500;
      askIn.setAttribute("aria-label", "Ask for a tile"); askGo.type = "submit";
      askF.appendChild(askIn); askF.appendChild(askGo); askF.appendChild(askSay);
      askF.addEventListener("submit", function (ev) {
        ev.preventDefault();
        var q = askIn.value.trim(); if (!q || askGo.disabled) return;
        askGo.disabled = askIn.disabled = true; askSay.className = "dcount"; askSay.textContent = "Thinking…";
        fetch(C.ask.endpoint || "api/dash_ask", {method: "POST", headers: {"content-type": "application/json"}, body: JSON.stringify({question: q})})
          .then(function (r) { return r.json().catch(function () { return {error: "HTTP " + r.status}; }).then(function (j) { if (!r.ok || !j.tile) throw new Error(j.error || "HTTP " + r.status); return j.tile; }); })
          .then(function (t) {
            var tile = cleanTile(t); if (!tile) throw new Error("No tile came back");
            if (!S.edit) { setEditing(true); if (edit) edit.textContent = "Done editing"; }
            addTile(tile); askIn.value = ""; askSay.textContent = "Added “" + tile.title + "”: adjust it with ⋯, or Export YAML to keep it.";
          })
          .catch(function (e) { askSay.className = "dcount dbad"; askSay.textContent = "Couldn't make a tile: " + e.message; })
          .then(function () { askGo.disabled = askIn.disabled = false; askIn.focus(); });
      });
      bar.appendChild(askF);
    }
    var reset = el("button", "dbtn", "Reset"); reset.type = "button";
    reset.addEventListener("click", function () { S = {f: {}, q: {}, r: {}, from: C.default_range ? presetFrom(C.default_range) : "", to: "", tiles: {}, tab: S.tab, layout: S.layout, edit: S.edit}; tiles.forEach(function (t) { t.rebuild(); }); refresh(); });
    var count = el("span", "dcount"); bar.appendChild(reset); bar.appendChild(count);
    filterUi.push(function () {
      var n = rowsFor(null).length; count.textContent = n.toLocaleString() + " of " + N.toLocaleString() + " rows";
      if (C.live) {
        count.textContent += live.at ? " · live, " + new Date(live.at).toLocaleTimeString([], {hour: "2-digit", minute: "2-digit"}) : " · loading…";
        count.title = live.truncated ? "Only the newest " + N.toLocaleString() + " rows in this date range were loaded: narrow the range to see all of them." : "Queried from the database when the page loaded" + (C.live.refresh_seconds ? " and every " + C.live.refresh_seconds + "s" : "") + ".";
        count.classList.toggle("dtrunc", !!live.truncated);
      }
    });
  }
  function drawChips() {
    chipsRow.innerHTML = "";
    var barCols = (C.filters || []).map(function (f) { return f.column; });
    Object.keys(S.f).forEach(function (c) {
      if (!S.f[c].length || barCols.indexOf(c) >= 0) return;  // cross-filters on columns that aren't in the bar
      var chip = el("button", "dchip", c + ": " + S.f[c].join(", ") + "  ×"); chip.type = "button";
      chip.addEventListener("click", function () { delete S.f[c]; refresh(); });
      chipsRow.appendChild(chip);
    });
  }

  // ---- tiles
  var tiles = [];
  function toggleValue(c, v) {
    if (OTHERS[v]) return;
    if (C.drill && clickTile >= 0) return drillMenu(clickTile, [[c, v]], function () { applyToggle(c, v); });
    applyToggle(c, v);
  }
  function applyToggle(c, v) {
    if (C.cross_filter === false) return;
    var cur = (S.f[c] || []).slice(), at = cur.indexOf(v);
    if (at >= 0) cur.splice(at, 1); else cur.push(v);
    S.f[c] = cur; refresh();
  }
  function csvOf(head, rows) {
    var q = function (t) { t = t == null ? "" : String(t); return /[",\n]/.test(t) ? '"' + t.replace(/"/g, '""') + '"' : t; };
    return [head].concat(rows).map(function (r) { return r.map(q).join(","); }).join("\n") + "\n";
  }
  function download(name, href) { var a = document.createElement("a"); a.href = href; a.download = name; document.body.appendChild(a); a.click(); a.remove(); }
  // ---- drill (dashboard.drill): a click on a bar, slice, point or row opens a menu: filter by it, Show rows, or Drill by a column
  var lastXY = [0, 0], clickTile = -1, menu = null, modal = null;
  var DRILLABLE = {line: 1, bar: 1, area: 1, pie: 1, table: 1, rose: 1, polar: 1, funnel: 1, waffle: 1, waterfall: 1};
  document.addEventListener("pointerdown", function (e) {
    lastXY = [e.clientX, e.clientY];
    if (menu && !menu.contains(e.target)) closeMenu();
    var b = e.target.closest ? e.target.closest(".dtile") : null; clickTile = -1;
    tiles.forEach(function (t, n) { if (t.box === b) clickTile = n; });
  }, true);
  document.addEventListener("keydown", function (e) { if (e.key === "Escape") { if (menu) closeMenu(); else closeModal(); } });
  function closeMenu() { if (menu) { menu.remove(); menu = null; } }
  function closeModal() { if (modal) { modal.remove(); modal = null; } }
  function pairText(pairs) { return pairs.map(function (p) { return p[0] + ": " + p[1]; }).join(" · "); }
  function drillMenu(n, pairs, apply) {
    closeMenu();
    pairs = pairs.filter(function (p) { return p[0] && p[1] != null && !OTHERS[p[1]]; });
    if (!pairs.length) return;
    menu = el("div", "ddrill"); menu.setAttribute("role", "menu");
    menu.appendChild(el("div", "ddh", pairText(pairs)));
    var item = function (label, fn, cls) {
      var b = el("button", "ddi" + (cls ? " " + cls : ""), label); b.type = "button"; b.setAttribute("role", "menuitem");
      b.addEventListener("click", function () { closeMenu(); fn(); }); menu.appendChild(b); return b;
    };
    if (apply && C.cross_filter !== false) item("Filter the dashboard by this", apply);
    item("Show rows", function () { showRows(n, pairs); });
    var s = spec(n), used = pairs.map(function (p) { return p[0]; }).concat([s.x]);
    var by = DRILLABLE[s.kind] ? D.columns.filter(function (c) { return used.indexOf(c) < 0 && T[c] !== "number"; }) : [];
    if (by.length) { menu.appendChild(el("div", "ddh2", "Drill by")); by.slice(0, 12).forEach(function (c) { item(c + (T[c] === "time" ? " (time)" : ""), function () { drillBy(n, pairs, c); }, "ddsub"); }); }
    document.body.appendChild(menu);
    menu.style.left = Math.max(4, Math.min(lastXY[0], innerWidth - menu.offsetWidth - 8)) + "px";
    menu.style.top = Math.max(4, Math.min(lastXY[1], innerHeight - menu.offsetHeight - 8)) + "px";
    menu.querySelector("button").focus();
  }
  function drillBy(n, pairs, c) {
    var o = S.tiles[n] = S.tiles[n] || {}, st = drillSteps(o.drill);
    st.push({where: pairs, x: c}); o.drill = JSON.stringify(st);
    tiles[n].rebuild(); refresh();
  }
  function popDrill(n, depth) {
    var o = S.tiles[n] || {}, st = drillSteps(o.drill).slice(0, depth);
    if (st.length) o.drill = JSON.stringify(st); else delete o.drill;
    tiles[n].rebuild(); refresh();
  }
  // the rows behind a click: every filter (not just the ones the tile doesn't skip), the tile's where and drill steps, and the click
  function drillRows(n, pairs) {
    var w = {}, s = spec(n), k; for (k in s.where || {}) w[k] = s.where[k];
    pairs.forEach(function (p) { w[pairKey(p)] = p[1]; });
    return {idx: whereFilter(rowsFor(null), w), where: w};
  }
  function showRows(n, pairs) {
    closeModal();
    var r = drillRows(n, pairs), idx = r.idx, cols = D.columns, MAXR = 500, s = spec(n);
    modal = el("div", "dmodal"); modal.setAttribute("role", "dialog"); modal.setAttribute("aria-modal", "true");
    var card = el("div", "dmcard"), head = el("div", "dmhead"), h = el("h3", null, (s.title ? s.title + " · " : "") + pairText(pairs));
    head.appendChild(h); head.appendChild(el("span", "dcount", idx.length.toLocaleString() + " rows" + (idx.length > MAXR ? " (first " + MAXR + " shown)" : "")));
    var csv = el("button", "dbtn", "CSV"); csv.type = "button"; head.appendChild(csv);
    csv.addEventListener("click", function () { download(fileName({title: (s.title || "rows") + " rows"}, "csv"), URL.createObjectURL(new Blob([csvOf(cols, idx.map(function (n2) { return cols.map(function (c) { return cell(n2, c); }); }))], {type: "text/csv"}))); });
    if (C.workbook_url) {  // the same rows in the workbook: value filters, plus a time bucket as a date range
      var ranges = {}, all = drillSteps((S.tiles[n] || {}).drill).reduce(function (a, st) { return a.concat(st.where || []); }, []).concat(pairs);
      all.forEach(function (p) { if (p[2] && p[3] != null && !DERIVED[p[2]]) ranges[p[0]] = [new Date(p[3]).toISOString().slice(0, 10), new Date(nextT(p[3], p[2]) - 1).toISOString().slice(0, 10)]; });
      var wb = el("a", "dbtn", "Open in workbook ↗"); wb.href = workbookHref(r.where, ranges); wb.target = "_blank"; wb.rel = "noopener"; head.appendChild(wb);
    }
    var x = el("button", "dbtn", "Close"); x.type = "button"; x.addEventListener("click", closeModal); head.appendChild(x);
    var bodyEl = el("div", "dmbody");
    var fmt = function (v, c) { return v == null ? "" : typeof v === "number" ? v.toLocaleString(undefined, {maximumFractionDigits: 2}) : T[c] === "time" && typeof v === "string" ? v.replace("T", " ").replace(/(:\d\d)?(\.\d+)?Z$/, "") : String(v); };
    bodyEl.innerHTML = idx.length ? "<table><thead><tr>" + cols.map(function (c) { return "<th>" + esc(c) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      idx.slice(0, MAXR).map(function (n2) { return "<tr>" + cols.map(function (c) { return "<td>" + esc(fmt(cell(n2, c), c)) + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table>"
      : '<div class="dempty">No rows.</div>';
    card.appendChild(head); card.appendChild(bodyEl); modal.appendChild(card);
    modal.addEventListener("click", function (e) { if (e.target === modal) closeModal(); });
    document.body.appendChild(modal); x.focus();
  }
  function fileName(s, ext) { return ((s.title || "tile").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "") || "tile") + "." + ext; }

  // one tooltip look for every library: Chart.js, ECharts and Leaflet (the .leaflet-tooltip CSS matches it)
  var TIP = {bg: "rgba(17,24,39,.94)", fg: "#f9fafb", radius: 6, pad: 8, size: 12};
  function styleChartJs(Chart) {
    var t = Chart.defaults.plugins.tooltip;
    t.backgroundColor = TIP.bg; t.titleColor = TIP.fg; t.bodyColor = TIP.fg; t.footerColor = TIP.fg; t.cornerRadius = TIP.radius; t.padding = TIP.pad;
    t.titleFont = {size: TIP.size, weight: "600"}; t.bodyFont = {size: TIP.size}; t.borderWidth = 0; t.boxPadding = 4; t.caretSize = 5;
  }
  function styleEchartsTip(tip) {
    return Object.assign({backgroundColor: TIP.bg, borderWidth: 0, padding: [TIP.pad - 2, TIP.pad], textStyle: {color: TIP.fg, fontSize: TIP.size},
                          extraCssText: "border-radius:" + TIP.radius + "px;box-shadow:0 4px 14px rgba(0,0,0,.25);font-family:inherit;line-height:1.45"}, tip || {});
  }
  var KINDS = [["line", "line"], ["bar", "bar"], ["area", "area"], ["pie", "pie"], ["scatter", "scatter"], ["bubble", "bubble"],
               ["heatmap", "heatmap"], ["number", "big number"], ["table", "table"], ["pivot", "pivot table"], ["sankey", "sankey"],
               ["graph", "network graph"], ["chord", "chord"], ["tree", "tree"], ["treemap", "treemap"], ["sunburst", "sunburst"],
               ["rose", "nightingale rose"], ["polar", "polar bar"], ["radar", "radar"], ["gauge", "gauge"], ["bullet", "bullet"],
               ["spiral", "spiral"], ["windrose", "wind rose"], ["venn", "Venn"], ["gantt", "Gantt"], ["fan", "fan (percentile bands)"],
               ["histogram", "histogram"], ["density", "density"], ["box", "box plot"], ["violin", "violin"], ["candlestick", "candlestick"],
               ["stream", "stream graph"], ["waterfall", "waterfall"], ["funnel", "funnel"], ["waffle", "waffle (square area)"], ["marimekko", "marimekko"],
               ["parallel", "parallel coordinates"], ["arc", "arc diagram"], ["org", "org chart"]];
  var CHARTJS = {line: 1, bar: 1, area: 1, pie: 1, scatter: 1, bubble: 1, gantt: 1, fan: 1, histogram: 1, density: 1};
  var ECH = {heatmap: 1, sankey: 1, graph: 1, chord: 1, tree: 1, treemap: 1, sunburst: 1, rose: 1, polar: 1, radar: 1, gauge: 1, bullet: 1, spiral: 1, windrose: 1, box: 1, violin: 1, candlestick: 1, stream: 1, waterfall: 1, funnel: 1, marimekko: 1, parallel: 1, arc: 1, org: 1};
  function isText(k) { return k === "text" || k === "markdown"; }
  function family(kind) { return CHARTJS[kind] ? "chartjs" : ECH[kind] ? "ec" : kind === "map" ? "map" : "html"; }
  function pathOf(s) { var p = listOf(s.path); return p.length ? p : s.source && s.target ? [s.source, s.target] : []; }
  // a color between the surface and the accent, for heat shading (t in 0..1)
  function shade(t) { return "rgba(" + [1, 3, 5].map(function (at) { return parseInt(PALETTE[0].substr(at, 2), 16); }).join(",") + "," + (0.08 + 0.82 * Math.max(0, Math.min(1, t))).toFixed(3) + ")"; }

  function makeTile(i) {
    var box = el("section", "dtile w" + (C.tiles[i].width || 2) + " h-" + (C.tiles[i].height || (C.tiles[i].kind === "number" ? "s" : isText(C.tiles[i].kind) ? "auto" : "m")));
    var head = el("div", "dthead"), title = el("h3"), menuBtn = el("button", "dbtn dmenu", "⋯"), desc = el("p", "dtdesc");
    menuBtn.type = "button"; menuBtn.title = "Tile settings and downloads"; menuBtn.setAttribute("aria-label", "Tile settings");
    head.appendChild(title); head.appendChild(menuBtn);
    var edbar = null;
    if (C.editable) { edbar = el("div", "dedbar"); edbar.hidden = true; box.appendChild(edbar); }
    box.appendChild(head);
    if (C.tiles[i].description) { desc.textContent = C.tiles[i].description; box.appendChild(desc); }
    var crumb = el("div", "dcrumb"); crumb.hidden = true; box.appendChild(crumb);  // drill-by steps, each a link back
    var ctl = el("div", "dctl"); ctl.hidden = true; box.appendChild(ctl);
    var body = el("div", "dtbody"); box.appendChild(body); grid.appendChild(box);
    menuBtn.addEventListener("click", function () { ctl.hidden = !ctl.hidden; });
    var minis = [], chart = null, ec = null, ecEpoch = -1, map = null, layer = null, mapExtras = [], mode = null, last = null, drawId = 0;

    function teardown() {
      minis.forEach(function (m) { m.destroy(); }); minis = [];
      if (chart) { chart.destroy(); chart = null; }
      if (ec) { ec.dispose(); ec = null; }
      if (map) { map.remove(); map = null; layer = null; mapExtras = []; }
      body.innerHTML = "";
    }
    function empty(msg) { teardown(); mode = null; body.innerHTML = '<div class="dempty">' + esc(msg) + "</div>"; last = null; }
    function isDark() { var c = (getComputedStyle(box).backgroundColor.match(/\d+/g) || [255, 255, 255]).map(Number); return 0.299 * c[0] + 0.587 * c[1] + 0.114 * c[2] < 128; }

    // ---- settings menu
    function setOpts(o) { var t = S.tiles[i] = S.tiles[i] || {}; for (var k in o) t[k] = o[k]; rebuild(); refresh(); }
    function setOpt(k, v) { var o = {}; o[k] = v; setOpts(o); }
    function sel(label, k, opts, cur) {
      var l = el("label", null, label + " "), s = el("select");
      opts.forEach(function (o) { var op = el("option", null, o[1]); op.value = o[0]; if (String(cur == null ? "" : cur) === o[0]) op.selected = true; s.appendChild(op); });
      s.addEventListener("change", function () { setOpt(k, s.value); }); l.appendChild(s); ctl.appendChild(l); return l;
    }
    var dragging = null;  // {col, from}: a column chip being dragged between zones
    function zone(label, k, cur, others) {
      var z = el("div", "dzone"); z.appendChild(el("span", "dzl", label));
      cur.forEach(function (c) {
        var chip = el("span", "dzchip", c), x = el("button", "dzx", "×"); x.type = "button"; x.setAttribute("aria-label", "Remove " + c);
        chip.draggable = true;
        chip.addEventListener("dragstart", function (e) { dragging = {col: c, from: k}; e.dataTransfer.setData("text/plain", c); });
        x.addEventListener("click", function () { setOpt(k, cur.filter(function (v) { return v !== c; }).join(",")); });
        chip.appendChild(x); z.appendChild(chip);
      });
      var add = el("select"); add.setAttribute("aria-label", "Add a column to " + label);
      [["", "+ add"]].concat(D.columns.filter(function (c) { return cur.indexOf(c) < 0; }).map(function (c) { return [c, c]; })).forEach(function (o) { var op = el("option", null, o[1]); op.value = o[0]; add.appendChild(op); });
      add.addEventListener("change", function () { if (add.value) setOpt(k, cur.concat([add.value]).join(",")); });
      z.appendChild(add);
      z.addEventListener("dragover", function (e) { e.preventDefault(); z.classList.add("over"); });
      z.addEventListener("dragleave", function () { z.classList.remove("over"); });
      z.addEventListener("drop", function (e) {
        e.preventDefault(); z.classList.remove("over");
        var c = (dragging && dragging.col) || e.dataTransfer.getData("text/plain"); if (!c || col[c] === undefined) return;
        var o = {}; o[k] = cur.filter(function (v) { return v !== c; }).concat([c]).join(",");
        if (dragging && dragging.from && dragging.from !== k && others[dragging.from]) o[dragging.from] = others[dragging.from].filter(function (v) { return v !== c; }).join(",");
        dragging = null; setOpts(o);
      });
      ctl.appendChild(z);
    }
    function palette() {  // every column as a chip to drag into a zone
      var p = el("div", "dzone dzpal"); p.appendChild(el("span", "dzl", "Columns"));
      D.columns.forEach(function (c) {
        var chip = el("span", "dzchip", c); chip.draggable = true;
        chip.addEventListener("dragstart", function (e) { dragging = {col: c, from: null}; e.dataTransfer.setData("text/plain", c); });
        p.appendChild(chip);
      });
      ctl.appendChild(p);
    }
    function measure(s) {
      sel("Measure", "agg", [["count", "count of rows"], ["count_distinct", "distinct " + (s.value || s.x || "values")], ["sum", "sum"], ["avg", "average"], ["min", "min"], ["max", "max"],
        ["median", "median"], ["p5", "5th percentile"], ["p10", "10th percentile"], ["p25", "25th percentile"], ["p75", "75th percentile"], ["p90", "90th percentile"], ["p95", "95th percentile"], ["p99", "99th percentile"]], aggOf(s));
      var nums = D.columns.filter(function (c) { return T[c] === "number"; });
      if (aggOf(s) !== "count") sel("of", "value", [["", "(none)"]].concat(D.columns.filter(function (c) { return aggOf(s) === "count_distinct" || nums.indexOf(c) >= 0; }).map(function (c) { return [c, c]; })), s.value);
    }
    function colOpts(filter, none) { return (none ? [["", none]] : []).concat(D.columns.filter(filter || function () { return true; }).map(function (c) { return [c, c + (T[c] === "time" ? " (time)" : "")]; })); }
    var PERIODS = [["minute", "minute"], ["5min", "5 minutes"], ["15min", "15 minutes"], ["hour", "hour"], ["day", "day"], ["week", "week"], ["month", "month"]];
    var BUCKETS = PERIODS.concat([["weekday", "day of week"], ["hour_of_day", "hour of day"], ["month_of_year", "month of year"]]);
    function rebuild() {
      ctl.innerHTML = "";
      var s = spec(i), k = s.kind, isNum = function (c) { return T[c] === "number"; };
      if (!isText(k)) sel("Type", "kind", KINDS.concat(C.tiles[i].kind === "map" ? [["map", "map"]] : []), k);
      else if (C.editable) {  // edit a note's markdown in place
        var ta = el("textarea", "dtext"); ta.value = s.text || ""; ta.setAttribute("aria-label", "Note text (markdown)");
        ta.addEventListener("change", function () { setOpt("text", ta.value); }); ctl.appendChild(ta);
      }
      if (k === "line" || k === "bar" || k === "area" || k === "pie" || k === "table") {
        sel("X", "x", colOpts(null, "(none)"), s.x);
        if (s.x && T[s.x] === "time") sel("Per", "bucket", BUCKETS, s.bucket || "day");
        sel("Split by", "group", colOpts(function (c) { return T[c] !== "time" && c !== s.x; }, "nothing"), s.group);
        measure(s);
        topSel(s);
        if (k !== "pie" && k !== "table" && C.time_column && s.x === C.time_column) compareSel(s);
      } else if (k === "scatter" || k === "bubble") {
        sel("X", "x", colOpts(function (c) { return T[c] !== "text"; }, "(pick)"), s.x);
        sel("Y", "y", colOpts(isNum, "(pick)"), s.y);
        if (k === "bubble") sel("Size", "size", colOpts(isNum, "(pick)"), s.size);
        sel("Color by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
      } else if (k === "heatmap") {
        sel("X", "x", colOpts(null, "(pick)"), s.x);
        if (s.x && T[s.x] === "time") sel("Per", "bucket", BUCKETS, s.bucket || "day");
        sel("Y", "y", colOpts(null, "(pick)"), s.y);
        if (s.y && T[s.y] === "time") sel("Y per", "y_bucket", BUCKETS, s.y_bucket || "day");
        measure(s);
      } else if (k === "pivot") {
        var others = {rows: listOf(s.rows), cols: listOf(s.cols)};
        palette(); zone("Rows", "rows", others.rows, others); zone("Columns", "cols", others.cols, others);
        if (others.rows.concat(others.cols).some(function (c) { return T[c] === "time"; })) sel("Per", "bucket", BUCKETS, s.bucket || "day");
        measure(s);
      } else if (k === "sankey" || k === "tree" || k === "treemap" || k === "sunburst") {
        var p = pathOf(s); palette(); zone(k === "sankey" ? "Stages" : "Levels", "path", p, {path: p});
        measure(s);
      } else if (k === "graph" || k === "chord") {
        sel("Source", "source", colOpts(null, "(pick)"), s.source); sel("Target", "target", colOpts(null, "(pick)"), s.target);
        measure(s);
      } else if (k === "rose" || k === "polar" || k === "bullet") {
        sel("X", "x", colOpts(null, k === "bullet" ? "(one bar)" : "(pick)"), s.x);
        if (s.x && T[s.x] === "time") sel("Per", "bucket", BUCKETS, s.bucket || "day");
        measure(s);
        if (k !== "bullet") topSel(s);
      } else if (k === "radar") {
        sel("Spokes", "x", colOpts(null, "(columns)"), s.x);
        sel("Series", "group", colOpts(function (c) { return T[c] === "text"; }, "one"), s.group);
        measure(s);
      } else if (k === "spiral") {
        sel("Time", "x", colOpts(function (c) { return T[c] === "time"; }, "(dashboard time)"), s.x);
        sel("One turn per", "cycle", [["day", "day"], ["week", "week"], ["year", "year"]], s.cycle || "week");
        sel("Per", "bucket", PERIODS, s.bucket || (s.cycle === "day" ? "hour" : "day"));
        measure(s);
      } else if (k === "windrose") {
        sel("Direction", "x", colOpts(null, "(pick)"), s.x); sel("Stack by", "group", colOpts(null, "nothing"), s.group); measure(s);
      } else if (k === "venn") {
        var sv = listOf(s.sets); palette(); zone("Sets", "sets", sv, {sets: sv});
        if (!sv.length) { sel("Set", "x", colOpts(function (c) { return T[c] === "text"; }, "(pick)"), s.x); sel("Item", "item", colOpts(null, "(pick)"), s.item); }
      } else if (k === "gantt") {
        sel("Start", "x", colOpts(function (c) { return T[c] !== "text"; }, "(pick)"), s.x); sel("End", "end", colOpts(function (c) { return T[c] !== "text"; }, "(pick)"), s.end);
        sel("Row", "y", colOpts(null, "(pick)"), s.y); sel("Color by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
      } else if (k === "fan") {
        sel("Time", "x", colOpts(function (c) { return T[c] === "time"; }, "(pick)"), s.x); sel("Per", "bucket", PERIODS, s.bucket || "day");
        sel("Value", "value", colOpts(function (c) { return T[c] === "number"; }, "(pick)"), s.value);
      } else if (k === "histogram" || k === "density" || k === "box" || k === "violin") {
        sel("Value", "value", colOpts(function (c) { return T[c] === "number"; }, "(pick)"), s.value || (k === "histogram" || k === "density" ? s.x : null));
        if (k === "box" || k === "violin") sel("Compare by", "x", colOpts(function (c) { return T[c] !== "time"; }, "nothing"), s.x);
        else sel("Split by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
        if (k === "histogram") sel("Bins", "bins", [["", "auto"], ["10", "10"], ["20", "20"], ["40", "40"], ["80", "80"]], s.bins);
      } else if (k === "candlestick" || k === "stream") {
        sel("Time", "x", colOpts(function (c) { return T[c] === "time"; }, "(dashboard time)"), s.x); sel("Per", "bucket", PERIODS, s.bucket || "day");
        if (k === "stream") { sel("Split by", "group", colOpts(function (c) { return T[c] === "text"; }, "(pick)"), s.group); measure(s); }
        else sel("Value", "value", colOpts(function (c) { return T[c] === "number"; }, "(pick)"), s.value);
      } else if (k === "waterfall" || k === "funnel" || k === "waffle" || k === "marimekko") {
        sel(k === "funnel" ? "Stage" : "X", "x", colOpts(null, "(pick)"), s.x);
        if (s.x && T[s.x] === "time") sel("Per", "bucket", BUCKETS, s.bucket || "day");
        if (k === "marimekko") sel("Split by", "group", colOpts(function (c) { return T[c] !== "time" && c !== s.x; }, "(pick)"), s.group);
        measure(s);
        if (k === "funnel" || k === "waffle") topSel(s);
      } else if (k === "parallel") {
        var ax = listOf(s.columns); palette(); zone("Axes", "columns", ax, {columns: ax}); sel("Color by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
      } else if (k === "arc") {
        sel("Source", "source", colOpts(null, "(pick)"), s.source); sel("Target", "target", colOpts(null, "(pick)"), s.target); measure(s);
      } else if (k === "org") {
        sel("Item", "item", colOpts(null, "(pick)"), s.item); sel("Parent", "parent", colOpts(null, "(pick)"), s.parent); sel("Subtitle", "y", colOpts(null, "nothing"), s.y);
      } else if (k === "number" || k === "gauge") { measure(s); if (k === "number" && C.time_column) compareSel(s); if (k === "gauge") sel("One dial per", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group); }
      else if (k === "map") {
        sel("Style", "map_style", [["points", "points"], ["cluster", "clustered points"], ["heat", "heat"]].concat(s.region ? [["choropleth", "shaded regions"]] : []).concat(s.lat2 ? [["flows", "flows"]] : []), mapStyle(s));
        if (mapStyle(s) !== "choropleth") sel("Color by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
        if (mapStyle(s) === "choropleth" || mapStyle(s) === "heat") measure(s);
      }
      var csv = el("button", "dbtn", "CSV"), png = el("button", "dbtn", "PNG"), undo = el("button", "dbtn", "Reset tile");
      csv.type = png.type = undo.type = "button"; ctl.appendChild(csv); ctl.appendChild(png); ctl.appendChild(undo);
      if (C.workbook_url) {
        var wbt = el("a", "dbtn", "Rows in workbook ↗"); wbt.href = C.workbook_url; wbt.title = "Open the rows behind this tile in the workbook";
        ["mouseenter", "focus", "mousedown", "click"].forEach(function (e) { wbt.addEventListener(e, function () { wbt.href = workbookHref(spec(i).where); }); });
        ctl.appendChild(wbt);
      }
      csv.addEventListener("click", function () { if (last) download(fileName(spec(i), "csv"), URL.createObjectURL(new Blob([csvOf(last.head, last.rows)], {type: "text/csv"}))); });
      png.addEventListener("click", function () {
        var bg = getComputedStyle(box).backgroundColor || "#fff";
        if (ec) return download(fileName(spec(i), "png"), ec.getDataURL({type: "png", pixelRatio: 2, backgroundColor: bg}));
        var cv = body.querySelector("canvas"); if (!cv) return;
        var out = document.createElement("canvas"); out.width = cv.width; out.height = cv.height;
        var g = out.getContext("2d"); g.fillStyle = bg; g.fillRect(0, 0, out.width, out.height); g.drawImage(cv, 0, 0);
        download(fileName(spec(i), "png"), out.toDataURL("image/png"));
      });
      png.hidden = family(k) === "html" || k === "map"; csv.hidden = isText(k);
      undo.addEventListener("click", function () { delete S.tiles[i]; rebuild(); refresh(); });
    }
    function topSel(s) {  // top N + Other, for a category x
      if (!s.x || T[s.x] === "time") return;
      var o = [["", "all"], ["5", "top 5 + Other"], ["10", "top 10 + Other"], ["20", "top 20 + Other"]];
      if (s.top_n && !o.some(function (x) { return x[0] === String(s.top_n); })) o.push([String(s.top_n), "top " + s.top_n + " + Other"]);
      sel("Show", "top_n", o, s.top_n);
      sel("Order", "x_sort", [["", "default"], ["value", "biggest first"], ["label", "by label (A to Z)"], ["none", "as in the data"]], s.x_sort);
    }
    function compareSel(s) {
      var o = [["", "off"], ["previous_period", "previous period"], ["7d", "a week earlier"], ["1m", "a month earlier"], ["1y", "a year earlier"]];
      if (s.compare && !o.some(function (x) { return x[0] === s.compare; })) o.push([s.compare, s.compare + " earlier"]);
      sel("Compare to", "compare", o, s.compare);
    }
    function mapStyle(s) { return s.map_style || (s.region && !(s.lat && s.lon) ? "choropleth" : "points"); }

    // ---- render
    function skipCols(s) {  // the tile's own columns: filters on them highlight instead of hiding
      var k = s.kind;
      if (k === "number" || k === "gauge" || k === "spiral" || k === "windrose" || k === "venn" || k === "fan" || isText(k)) return [];
      if (k === "radar" || k === "gantt" || k === "stream" || k === "parallel") return [s.group];
      if (k === "histogram" || k === "density") return [];
      if (k === "arc") return [s.source, s.target];
      if (k === "org" || k === "candlestick") return [];
      if (k === "map") return mapStyle(s) === "choropleth" ? [s.region] : [];
      if (k === "scatter" || k === "bubble") return [s.group];
      if (k === "heatmap") return [s.x, s.y];
      if (k === "pivot") return listOf(s.rows).concat(listOf(s.cols));
      if (k === "graph" || k === "chord") return [s.source, s.target];
      if (k === "sankey" || k === "tree" || k === "treemap" || k === "sunburst") return pathOf(s);
      return [s.x];
    }
    function tileRows(s, win) {  // the rows a tile draws: the filters (win replaces the date range) and its own where
      return whereFilter(rowsFor(skipCols(s), win), s.where);
    }
    function drawCrumb() {
      var st = drillSteps((S.tiles[i] || {}).drill);
      crumb.hidden = !st.length; crumb.innerHTML = ""; if (!st.length) return;
      var back = function (label, depth) { var b = el("button", null, label); b.type = "button"; b.addEventListener("click", function () { popDrill(i, depth); }); crumb.appendChild(b); };
      back(C.tiles[i].x ? "by " + C.tiles[i].x : "All", 0);
      st.forEach(function (x, n) {
        crumb.appendChild(document.createTextNode(" › " + (x.where || []).map(function (p) { return p[1]; }).join(", ") + " › "));
        if (n < st.length - 1) back("by " + x.x, n + 1); else crumb.appendChild(el("b", null, "by " + x.x));
      });
    }
    function render() {
      var s = spec(i), idx = tileRows(s);
      title.textContent = s.title || ""; drawCrumb(); drawEdbar();
      var fam = family(s.kind);
      if (fam !== mode) { teardown(); mode = fam; }
      drawId++;
      var k = s.kind;
      if (isText(k)) { body.innerHTML = '<div class="dmd">' + mdHtml(s.text) + "</div>"; last = null; return; }
      if (k === "number") return number(s, idx);
      if (k === "table") return table(s, idx);
      if (k === "pivot") return pivot(s, idx);
      if (k === "map") return drawMap(s, idx);
      if (k === "scatter" || k === "bubble") return drawScatter(s, idx);
      if (k === "heatmap") return heatmap(s, idx);
      if (k === "sankey") return sankey(s, idx);
      if (k === "graph" || k === "chord") return network(s, idx);
      if (k === "tree" || k === "treemap" || k === "sunburst") return hierarchy(s, idx);
      if (k === "rose") return rose(s, idx);
      if (k === "polar") return polarBar(s, idx);
      if (k === "radar") return radar(s, idx);
      if (k === "gauge") return gauge(s, idx);
      if (k === "bullet") return bullet(s, idx);
      if (k === "spiral") return spiral(s, idx);
      if (k === "windrose") return windrose(s, idx);
      if (k === "venn") return venn(s, idx);
      if (k === "gantt") return gantt(s, idx);
      if (k === "fan") return fan(s, idx);
      if (k === "histogram") return histogram(s, idx);
      if (k === "density") return density(s, idx);
      if (k === "box" || k === "violin") return boxplot(s, idx);
      if (k === "candlestick") return candlestick(s, idx);
      if (k === "stream") return stream(s, idx);
      if (k === "waterfall") return waterfall(s, idx);
      if (k === "funnel") return funnel(s, idx);
      if (k === "waffle") return waffle(s, idx);
      if (k === "marimekko") return marimekko(s, idx);
      if (k === "parallel") return parallel(s, idx);
      if (k === "arc") return arc(s, idx);
      if (k === "org") return org(s, idx);
      return drawChart(s, idx);
    }
    function number(s, idx) {
      var agg = aggOf(s), a = acc();
      idx.forEach(function (r) { add(a, measureOf(s, r, s.x), agg); });
      var v = result(a, agg), cmp = compareOf(s, false), delta = "";
      if (chart) { chart.destroy(); chart = null; }
      last = {head: [s.title || "value"], rows: [[v]]};
      if (cmp) {  // the change against the earlier period
        var val = function (win) { var a2 = acc(); tileRows(s, win).forEach(function (r) { add(a2, measureOf(s, r, s.x), agg); }); return result(a2, agg); };
        var now = cmp.windowed ? val(cmp.cur) : v, pv = val(cmp.prev), ch = changeOf(now, pv, s);
        delta = '<div class="ddelta dd-' + ch.tone + '"><b>' + esc(ch.text) + "</b> " + esc((cmp.windowed ? cmp.label + " " + fmtNum(now, s.format) + " " : "") + "vs " + fmtNum(pv, s.format) + " " + cmp.what) + "</div>";
        last.head.push(cmp.what); last.rows[0].push(pv);
      }
      var rs = ruleFor(s, null, v);
      body.innerHTML = '<div class="dbig' + (rs ? " drule" : "") + '"' + (rs ? ' style="' + esc(rs) + '"' : "") + ">" + esc(fmtNum(v, s.format)) + "</div>" + delta + (s.subtitle ? '<div class="dsub">' + esc(s.subtitle) + "</div>" : "");
      if (s.trend && C.time_column) {
        var tr = series({x: C.time_column, bucket: s.bucket && !DERIVED[s.bucket] ? s.bucket : "day", value: s.value, agg: agg}, idx);
        var cv = el("canvas"); var w = el("div", "dspark"); w.appendChild(cv); body.appendChild(w);
        chartLib().then(function () {
          styleChartJs(window.Chart);
          if (chart) chart.destroy();
          chart = new window.Chart(cv, {type: "line", data: {labels: tr.labels, datasets: [{data: tr.series[0] ? tr.series[0].values : [], borderColor: PALETTE[0], backgroundColor: PALETTE[0] + "33", fill: true, pointRadius: 0, tension: 0.3}]},
            options: {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false}, plugins: {legend: {display: false}, tooltip: {enabled: true}}, scales: {x: {display: false}, y: {display: false, beginAtZero: true}}}});
        });
      }
    }
    function cellText(v, s, c) { return typeof v === "number" ? fmtNum(v, s.format) : v == null ? "" : T[c] === "time" && typeof v === "string" ? v.replace("T", " ").replace(/(:\d\d)?(\.\d+)?Z$/, "") : v; }
    function table(s, idx) {
      var head, rows, clickCol = null, rowIdx = null;
      // A column with a links template: {name} -> that row's value (raw rows: any column; grouped: the x column only).
      function linkFor(c, i, r) {
        var t = s.links && s.links[c]; if (!t) return null;
        var whole = /^\{([^{}]+)\}$/.exec(String(t));  // {url}: the column already holds the link
        if (whole) {
          var w = rowIdx ? cell(rowIdx[i], whole[1]) : (whole[1] === s.x ? r[0] : null);
          w = w == null ? "" : String(w); return /^https?:\/\//i.test(w) ? w : null;
        }
        var ok = true, u = String(t).replace(/\{([^{}]+)\}/g, function (_, k) {
          var v = rowIdx ? cell(rowIdx[i], k) : (k === s.x ? r[0] : null);
          if (v == null || v === "") { ok = false; return ""; }
          return encodeURIComponent(v);
        });
        return ok && /^https?:\/\//i.test(u) ? u : null;
      }
      if (s.x) {
        var r = series(s, idx); clickCol = T[s.x] === "time" ? null : s.x;
        head = [s.x].concat(r.series.map(function (x) { return x.name; }));
        rows = r.labels.map(function (l, n) { return [l].concat(r.series.map(function (x) { return x.values[n]; })); });
        var sc = s.sort_by ? head.indexOf(s.sort_by) : -1;  // sort_by: the x column or a measure column; sort asc|desc (desc)
        if (sc >= 0) {
          var dir = s.sort === "asc" ? 1 : -1;
          rows.sort(function (a, z) {
            if (sc === 0) return labelCmp(a[0], z[0]) * dir;
            var x = a[sc], y = z[sc]; if (x == null || y == null) return x == null ? (y == null ? 0 : 1) : -1;  // empty last
            return (x - y) * dir;
          });
        }
      } else {
        var cols = s.columns && s.columns.length ? listOf(s.columns) : D.columns, sortCol = s.sort_by, desc = s.sort !== "asc";
        var sorted = idx.slice();
        if (sortCol && col[sortCol] !== undefined) sorted.sort(function (a, b) {
          var x = T[sortCol] === "time" ? times[sortCol][a] : cell(a, sortCol), y = T[sortCol] === "time" ? times[sortCol][b] : cell(b, sortCol);
          return (x < y ? -1 : x > y ? 1 : 0) * (desc ? -1 : 1);
        });
        var shown = sorted.slice(0, Number(s.limit) || 100); rowIdx = shown;
        head = cols; rows = shown.map(function (n) { return cols.map(function (c) { return cell(n, c); }); });
      }
      last = {head: head, rows: rows};
      var sel = clickCol ? (S.f[clickCol] || []) : [];
      body.innerHTML = '<div class="dtable"><table><thead><tr>' + head.map(function (h) { return "<th>" + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" +
        rows.map(function (r, i) {
          return '<tr' + (clickCol ? ' class="click' + (sel.indexOf(String(r[0])) >= 0 ? " on" : "") + '" data-v="' + esc(r[0]) + '"' : "") + ">" +
            r.map(function (v, k) {
              var txt = esc(cellText(v, s, head[k])), href = linkFor(head[k], i, r), rs = ruleFor(s, head[k], v);
              return "<td" + (rs ? ' class="drule" style="' + esc(rs) + '"' : "") + ">" + (href ? '<a class="dlink" href="' + esc(href) + '" target="_blank" rel="noopener noreferrer">' + txt + "</a>" : txt) + "</td>";
            }).join("") + "</tr>";
        }).join("") + "</tbody></table></div>";
      if (clickCol && CLICK) body.querySelectorAll("tr.click").forEach(function (tr) { tr.addEventListener("click", function (e) { if (e.target.closest("a")) return; toggleValue(clickCol, tr.getAttribute("data-v")); }); });
    }
    // Set several column filters at once (a heatmap cell, a pivot cell, a treemap block); the same click again clears them.
    function pickAll(pairs) {
      pairs = pairs.filter(function (p) { return p[0] && T[p[0]] !== "time" && p[1] != null && !OTHERS[p[1]]; });
      if (!pairs.length || !CLICK) return;
      if (C.drill && clickTile >= 0) return drillMenu(clickTile, pairs, function () { applyPairs(pairs); });
      applyPairs(pairs);
    }
    function applyPairs(pairs) {
      if (C.cross_filter === false) return;
      var on = pairs.every(function (p) { var f = S.f[p[0]] || []; return f.length === 1 && f[0] === String(p[1]); });
      pairs.forEach(function (p) { if (on) delete S.f[p[0]]; else S.f[p[0]] = [String(p[1])]; });
      refresh();
    }
    function picked(c, v) { var f = S.f[c]; return !f || !f.length || f.indexOf(String(v)) >= 0; }

    // ---- pivot table: rows x columns, any number of levels each, totals, shaded cells
    function pivot(s, idx) {
      var R = listOf(s.rows), K = listOf(s.cols), agg = aggOf(s), b = s.bucket || "day";
      if (!R.length && !K.length) return empty("Drag columns onto Rows or Columns in this tile's settings (⋯).");
      var cells = {}, rowT = {}, colT = {}, grand = acc(), rpre = {}, cpre = {};
      var SEP = "\u0001";
      idx.forEach(function (n) {
        var rk = R.map(function (c) { return axisKey(n, c, b); }), ck = K.map(function (c) { return axisKey(n, c, b); });
        if (rk.indexOf(null) >= 0 || ck.indexOf(null) >= 0) return;
        var v = measureOf(s, n, R[0] || K[0]), rkey = rk.join(SEP), ckey = ck.join(SEP);
        add(cells[rkey + "\u0002" + ckey] = cells[rkey + "\u0002" + ckey] || acc(), v, agg);
        add(rowT[rkey] = rowT[rkey] || acc(), v, agg); add(colT[ckey] = colT[ckey] || acc(), v, agg); add(grand, v, agg);
        for (var l = 1; l <= rk.length; l++) { var p = rk.slice(0, l).join(SEP); add(rpre[p] = rpre[p] || acc(), v, agg); }
        for (var m = 1; m <= ck.length; m++) { var q = ck.slice(0, m).join(SEP); add(cpre[q] = cpre[q] || acc(), v, agg); }
      });
      // order level by level: each level by its own natural order (time, numbers) or by its subtotal, biggest first
      function order(keys, cols, pre) {
        return keys.sort(function (a, z) {
          var A = a.split(SEP), Z = z.split(SEP);
          for (var l = 0; l < cols.length; l++) {
            if (A[l] === Z[l]) continue;
            var c = cols[l];
            if (T[c] === "time" && DERIVED[b]) return DERIVED[b].indexOf(A[l]) - DERIVED[b].indexOf(Z[l]);
            if (T[c] === "time") return A[l] < Z[l] ? -1 : 1;
            if (T[c] === "number") return Number(A[l]) - Number(Z[l]);
            var pa = A.slice(0, l + 1).join(SEP), pz = Z.slice(0, l + 1).join(SEP);
            return (result(pre[pz], agg) || 0) - (result(pre[pa], agg) || 0) || (A[l] < Z[l] ? -1 : 1);
          }
          return 0;
        });
      }
      var rows = order(Object.keys(rowT), R, rpre).slice(0, Number(s.limit) || 200), cols = order(Object.keys(colT), K, cpre).slice(0, 60);
      if (!K.length) cols = [""];
      if (!R.length) rows = [""];
      var vals = [], lo = Infinity, hi = -Infinity;
      rows.forEach(function (r) { cols.forEach(function (c) { var v = result(cells[r + "\u0002" + c], agg); if (v != null && cells[r + "\u0002" + c]) { if (v < lo) lo = v; if (v > hi) hi = v; } }); });
      var totals = s.totals !== false && s.totals !== "false", h = [];
      // header: one row per column level, cells spanning equal prefixes
      var levels = Math.max(K.length, 1);
      for (var lv = 0; lv < levels; lv++) {
        h.push("<tr>");
        R.forEach(function (rc, n) { h.push(lv === levels - 1 ? '<th class="prh">' + esc(rc) + "</th>" : '<th class="prh"></th>'); });
        if (!R.length) h.push('<th class="prh"></th>');
        if (!K.length) h.push("<th>" + esc(s.value ? agg + " of " + s.value : agg) + "</th>");
        else for (var c = 0; c < cols.length;) {
          var parts = cols[c].split(SEP), pre = parts.slice(0, lv + 1).join(SEP), span = 1;
          while (c + span < cols.length && cols[c + span].split(SEP).slice(0, lv + 1).join(SEP) === pre) span++;
          h.push('<th colspan="' + span + '" class="pch">' + esc(lv === 0 ? K[0] + ": " : "") + esc(cellText(parts[lv], s, K[lv])) + "</th>");
          c += span;
        }
        if (totals && K.length) h.push(lv === 0 ? '<th rowspan="' + levels + '" class="ptot">Total</th>' : "");
        h.push("</tr>");
      }
      var bodyRows = rows.map(function (r, rn) {
        var parts = r === "" ? [] : r.split(SEP), out = ["<tr>"];
        parts.forEach(function (p, l) {
          var prev = rn ? rows[rn - 1].split(SEP) : null;
          var same = prev && prev.slice(0, l + 1).join(SEP) === parts.slice(0, l + 1).join(SEP);
          out.push('<th class="prh' + (same ? " rep" : "") + (picked(R[l], p) ? "" : " dim") + '" data-c="' + esc(R[l]) + '" data-v="' + esc(p) + '">' + (same ? "" : esc(cellText(p, s, R[l]))) + "</th>");
        });
        if (!R.length) out.push('<th class="prh">' + esc(s.value ? agg + " of " + s.value : agg) + "</th>");
        cols.forEach(function (c, cn) {
          var a = cells[r + "\u0002" + c], v = a ? result(a, agg) : null;
          var t = hi > lo ? (v - lo) / (hi - lo) : 1;
          var dim = !parts.every(function (p, l) { return picked(R[l], p); }) || !(c === "" ? [] : c.split(SEP)).every(function (p, l) { return picked(K[l], p); });
          out.push('<td class="pc' + (dim ? " dim" : "") + '" data-r="' + rn + '" data-k="' + cn + '"' + (v != null ? ' style="background:' + shade(t) + (t > 0.6 ? ";color:" + wordsOn(PALETTE[0]) : "") + '"' : "") + ">" + esc(v == null ? "" : fmtNum(v, s.format)) + "</td>");
        });
        if (totals && K.length) out.push('<td class="ptot">' + esc(fmtNum(result(rowT[r], agg), s.format)) + "</td>");
        return out.join("") + "</tr>";
      });
      if (totals && R.length) {
        var tr = ['<tr class="ptotr"><th class="prh" colspan="' + R.length + '">Total</th>'];
        cols.forEach(function (c) { tr.push('<td class="ptot">' + esc(K.length ? fmtNum(result(colT[c], agg), s.format) : fmtNum(result(grand, agg), s.format)) + "</td>"); });
        if (K.length) tr.push('<td class="ptot">' + esc(fmtNum(result(grand, agg), s.format)) + "</td>");
        bodyRows.push(tr.join("") + "</tr>");
      }
      body.innerHTML = '<div class="dtable dpivot"><table><thead>' + h.join("") + "</thead><tbody>" + bodyRows.join("") + "</tbody></table></div>";
      last = {head: R.concat(K.length ? cols.map(function (c) { return c.split(SEP).join(" / "); }) : [s.value ? agg + " of " + s.value : agg]).concat(totals && K.length ? ["Total"] : []),
              rows: rows.map(function (r) { return (r === "" ? [] : r.split(SEP)).concat(cols.map(function (c) { var a = cells[r + "\u0002" + c]; return a ? result(a, agg) : null; })).concat(totals && K.length ? [result(rowT[r], agg)] : []); })};
      body.querySelectorAll("td.pc").forEach(function (td) {
        td.addEventListener("click", function () {
          var r = rows[+td.getAttribute("data-r")], c = cols[+td.getAttribute("data-k")];
          var pairs = (r === "" ? [] : r.split(SEP)).map(function (v, l) { return [R[l], v]; }).concat((c === "" ? [] : c.split(SEP)).map(function (v, l) { return [K[l], v]; }));
          pickAll(pairs);
        });
      });
      body.querySelectorAll("th.prh[data-c]").forEach(function (th) { th.addEventListener("click", function () { if (T[th.getAttribute("data-c")] !== "time" && CLICK) toggleValue(th.getAttribute("data-c"), th.getAttribute("data-v")); }); });
    }

    // ---- Chart.js: line, bar, area, pie, scatter, bubble
    function useChart(type, data, options, keys) {
      if (!body.querySelector("canvas")) { body.innerHTML = ""; var wrap = el("div", "dcanvas"); wrap.appendChild(el("canvas")); body.appendChild(wrap); }
      var cv = body.querySelector("canvas"), my = drawId;
      return chartLib().then(function () {
        if (my !== drawId) return;
        var Chart = window.Chart;
        styleChartJs(Chart); Chart.defaults.color = getComputedStyle(document.body).color; Chart.defaults.borderColor = getComputedStyle(document.body).getPropertyValue("--border") || "#e2e8f0";
        var sig = JSON.stringify(spec(i));  // a changed tile setting redraws; a changed filter only swaps the data
        if (chart && chart.config.type === type && chart.__epoch === themeEpoch && chart.__sig === sig) { chart.data = data; chart.options.plugins.tooltip = options.plugins.tooltip || chart.options.plugins.tooltip;
          if (chart.tooltip) chart.tooltip.setActiveElements([], {x: 0, y: 0});  // a tooltip from before a filter click would show stale numbers
          chart.update("none"); }
        else { if (chart) chart.destroy(); chart = new Chart(cv, {type: type, data: data, options: options}); chart.__epoch = themeEpoch; chart.__sig = sig; }
        chart.__keys = keys;
      });
    }
    // The group value a dataset stands for (not the merged "other", empty values or the value2 line).
    function groupOf(ds) { return ds && !ds.yAxisID && !ds.__prev && ds.label !== "other" && ds.label !== "(empty)" ? String(ds.label) : null; }
    function drawChart(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      if (s.facet && s.kind !== "pie") return facets(s, idx);
      if (body.querySelector(".dfacets")) teardown();
      var r = series(s, idx), isTime = T[s.x] === "time" && !DERIVED[s.bucket || "day"], derived = T[s.x] === "time" && DERIVED[s.bucket || "day"], selected = T[s.x] === "time" ? [] : (S.f[s.x] || []);
      last = {head: [s.x].concat(r.series.map(function (x) { return x.name; })), rows: r.labels.map(function (l, n) { return [l].concat(r.series.map(function (x) { return x.values[n]; })); })};
      if (!r.labels.length) return empty("No rows match the filters.");
      var pie = s.kind === "pie";
      var dim = function (c, n) { return selected.length && selected.indexOf(String(r.keys[n])) < 0 ? c + "40" : c; };
      var data = {labels: r.labels, datasets: r.series.map(function (x, n) {
        var c = PALETTE[n % PALETTE.length];
        return {label: x.name, data: x.values, borderColor: pie ? "transparent" : c, tension: 0.25, pointRadius: r.labels.length > 60 ? 0 : 2,
                fill: s.kind === "area", spanGaps: true, stack: s.stacked ? "s" : undefined,
                backgroundColor: pie ? r.labels.map(function (_, k) { return dim(PALETTE[k % PALETTE.length], k); }) : (s.kind === "area" ? c + "55" : r.labels.map(function (_, k) { return dim(c, k); }))};
      })};
      if (s.value2 && !pie) {  // dual axis: a second measure, drawn as a line on a right-hand axis
        var s2 = {x: s.x, bucket: s.bucket, value: s.value2, agg: s.agg2 || "sum", limit: s.limit, sort: s.sort}, r2 = series(s2, idx), at = {};
        r2.keys.forEach(function (k, n) { at[k] = r2.series[0] ? r2.series[0].values[n] : null; });
        var c2 = PALETTE[(r.series.length) % PALETTE.length];
        data.datasets.push({label: (s.label2 || (s2.agg + " of " + s.value2)), data: r.keys.map(function (k) { return at[k] === undefined ? null : at[k]; }), type: "line", yAxisID: "y2",
                            borderColor: c2, backgroundColor: c2, pointRadius: r.labels.length > 60 ? 0 : 2, tension: 0.25, spanGaps: true, order: -1});
        last.head.push(s.label2 || s.value2); last.rows.forEach(function (row, n) { row.push(at[r.keys[n]]); });
      }
      var cmp = !pie && !s.horizontal && isTime && s.x === C.time_column && (!s.group || s.stacked) ? compareOf(s, true) : null;
      if (cmp) {  // the earlier period, moved forward onto this one's time axis, as a dashed line (the total when split)
        var rp = series(Object.assign({}, s, {group: null}), tileRows(s, cmp.prev), cmp.fwd), pat = {};
        rp.keys.forEach(function (k, n) { pat[k] = rp.series[0] ? rp.series[0].values[n] : null; });
        data.datasets.push({label: cmp.what, data: r.keys.map(function (k) { return pat[k] === undefined ? null : pat[k]; }), type: "line", stack: "__prev", __prev: true,
                            borderColor: "#9ca3af", backgroundColor: "#9ca3af", borderDash: [5, 4], borderWidth: 1.5, pointRadius: 0, tension: 0.25, spanGaps: true, fill: false, order: -2});
        last.head.push(cmp.what); last.rows.forEach(function (row, n) { row.push(pat[r.keys[n]]); });
      }
      var scales = pie ? {} : {x: {stacked: !!s.stacked, ticks: {maxRotation: isTime ? 0 : 45, autoSkip: isTime || r.labels.length > 30}}, y: {stacked: !!s.stacked, beginAtZero: true, ticks: {callback: function (v) { return fmtNum(v, s.format); }}}};
      if (s.value2 && !pie) scales.y2 = {position: "right", beginAtZero: true, grid: {drawOnChartArea: false}, ticks: {callback: function (v) { return fmtNum(v, s.format2); }}};
      if (s.horizontal && s.kind === "bar") { scales = {y: scales.x, x: scales.y}; scales.y.ticks = {autoSkip: r.labels.length > 40}; }
      useChart(pie ? (s.donut ? "doughnut" : "pie") : s.kind === "area" ? "line" : s.kind, data, {responsive: true, maintainAspectRatio: false, animation: false, indexAxis: s.horizontal && s.kind === "bar" ? "y" : "x",
        interaction: pie ? {mode: "nearest", intersect: true} : {mode: s.horizontal ? "nearest" : "index", intersect: false, axis: s.horizontal ? "y" : "x"},  // hover anywhere in a column
        plugins: {legend: {display: pie || data.datasets.length > 1, position: "bottom", labels: {boxWidth: 12},
          onClick: function (e, item, legend) {  // with a group, a legend entry filters to it (like clicking its bars); else show/hide
            var cur = spec(i), ds = legend.chart.data.datasets[item.datasetIndex], g = !pie && cur.group && ds && groupOf(ds);
            if (g && CLICK) toggleValue(cur.group, g);
            else window.Chart.defaults.plugins.legend.onClick.call(this, e, item, legend);
          }}, tooltip: {}},
        scales: scales,
        onClick: function (evt, els) {
          var cur = spec(i); if (!CLICK || !chart) return;
          if (cur.group && !pie) {  // a stacked / grouped bar segment (or a line's point) filters to its group, e.g. status FAILURE
            var hit = chart.getElementsAtEventForMode(evt, "nearest", {intersect: true}, false), g = hit.length && groupOf(chart.data.datasets[hit[0].datasetIndex]);
            if (g) return toggleValue(cur.group, g);
          }
          if (!els.length || !cur.x) return;
          var k = chart.__keys[els[0].index];
          if (T[cur.x] === "time") {  // a time bucket narrows the date range to it
            var b = cur.bucket || "day";
            var narrow = cur.x !== C.time_column || DERIVED[b] ? null : function () {
              S.from = new Date(k).toISOString().slice(0, 10); S.to = new Date(nextT(k, b) - 86400000).toISOString().slice(0, 10);
              if (b === "hour" || MINUTES[b]) S.to = S.from;
              refresh();
            };
            if (C.drill && clickTile >= 0) return drillMenu(clickTile, [[cur.x, chart.data.labels[els[0].index], b, DERIVED[b] ? null : k]], narrow);
            if (narrow && C.cross_filter !== false) narrow();
          } else toggleValue(cur.x, String(k));
        },
        onHover: function (evt, els) { evt.native.target.style.cursor = els.length && CLICK && !derived ? "pointer" : "default"; }}, r.keys);
    }
    // small multiples: one mini chart per value of facet (12 at most), sharing the x categories and the y scale
    function facets(s, idx) {
      teardown();
      var cnt = {}; idx.forEach(function (n) { var k = key(cell(n, s.facet)); cnt[k] = (cnt[k] || 0) + 1; });
      var vals = Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a]; }).slice(0, 12);
      if (!vals.length) return empty("No rows match the filters.");
      var all = series(s, idx), at = {}; all.keys.forEach(function (k, n) { at[k] = n; });
      var per = vals.map(function (v) { var r = series(s, idx.filter(function (n) { return key(cell(n, s.facet)) === v; })), out = r.series.map(function (x) { var a = all.keys.map(function () { return null; }); r.keys.forEach(function (k, n) { if (at[k] !== undefined) a[at[k]] = x.values[n]; }); return {name: x.name, values: a}; }); return out; });
      var ymax = 0; per.forEach(function (ss) { all.keys.forEach(function (_, j) { var t = 0; ss.forEach(function (x) { var v = x.values[j] || 0; if (s.stacked) t += v; else t = Math.max(t, v); }); ymax = Math.max(ymax, t); }); });
      var names = all.series.map(function (x) { return x.name; });
      last = {head: [s.facet, s.x].concat(names), rows: [].concat.apply([], vals.map(function (v, f) { return all.labels.map(function (l, j) { return [v, l].concat(names.map(function (nm) { var x = per[f].filter(function (y) { return y.name === nm; })[0]; return x ? x.values[j] : null; })); }); }))};
      var wrap = el("div", "dfacets"); body.appendChild(wrap);
      var sel = S.f[s.facet] || [];
      chartLib().then(function () {
        styleChartJs(window.Chart);
        vals.forEach(function (v, f) {
          var cellBox = el("div", "dfacet" + (sel.length && sel.indexOf(v) < 0 ? " dim" : "")), h = el("div", "dfh", v + " (" + cnt[v].toLocaleString() + ")"), cw = el("div", "dfc"), cv = el("canvas");
          cw.appendChild(cv); cellBox.appendChild(h); cellBox.appendChild(cw); wrap.appendChild(cellBox);
          h.addEventListener("click", function () { if (CLICK && T[s.facet] !== "time") toggleValue(s.facet, v); });
          minis.push(new window.Chart(cv, {type: s.kind === "area" ? "line" : s.kind, data: {labels: all.labels, datasets: names.map(function (nm, n) {
              var x = per[f].filter(function (y) { return y.name === nm; })[0], c = PALETTE[n % PALETTE.length];
              return {label: nm, data: x ? x.values : [], borderColor: c, backgroundColor: s.kind === "area" ? c + "55" : c, fill: s.kind === "area", pointRadius: 0, borderWidth: s.kind === "bar" ? 0 : 1.5, tension: 0.25, spanGaps: true, stack: s.stacked ? "s" : undefined};
            })},
            options: {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false}, plugins: {legend: {display: false}},
                      scales: {x: {stacked: !!s.stacked, ticks: {display: false}, grid: {display: false}}, y: {stacked: !!s.stacked, beginAtZero: true, max: ymax * 1.05 || undefined, ticks: {maxTicksLimit: 3, font: {size: 9}, callback: function (q) { return fmtNum(q, "compact"); }}}}}}));
        });
      });
    }
    function drawScatter(s, idx) {
      var bubble = s.kind === "bubble";
      if (!s.x || !s.y || (bubble && !s.size)) return empty("Pick X, Y" + (bubble ? " and Size" : "") + " in this tile's settings (⋯).");
      var xt = T[s.x] === "time", lim = Number(s.limit) || 5000, groups = {}, names = [], smax = 0, rows = [];
      for (var n = 0; n < idx.length && rows.length < lim; n++) {
        var r = idx[n], x = xt ? times[s.x][r] : Number(cell(r, s.x)), y = Number(cell(r, s.y)), z = bubble ? Number(cell(r, s.size)) : null;
        if (cell(r, s.x) == null || cell(r, s.y) == null || isNaN(x) || isNaN(y) || (bubble && (cell(r, s.size) == null || isNaN(z)))) continue;
        var g = s.group ? key(cell(r, s.group)) : s.y;
        if (!groups[g]) { groups[g] = []; names.push(g); }
        groups[g].push({x: x, y: y, z: z}); if (bubble && Math.abs(z) > smax) smax = Math.abs(z);
        rows.push([xt ? new Date(x).toISOString() : x, y].concat(bubble ? [z] : []).concat(s.group ? [g] : []));
      }
      last = {head: [s.x, s.y].concat(bubble ? [s.size] : []).concat(s.group ? [s.group] : []), rows: rows};
      if (!rows.length) return empty("No rows with numbers in " + s.x + " and " + s.y + ".");
      names.sort(function (a, b) { return groups[b].length - groups[a].length; });
      if (names.length > 12) { groups.other = []; names.slice(11).forEach(function (g) { groups.other = groups.other.concat(groups[g]); }); names = names.slice(0, 11).concat(["other"]); }
      var selected = s.group ? (S.f[s.group] || []) : [];
      var data = {datasets: names.map(function (g, n) {
        var c = PALETTE[n % PALETTE.length], off = selected.length && selected.indexOf(g) < 0;
        return {label: g, data: groups[g].map(function (p) { return bubble ? {x: p.x, y: p.y, r: 3 + 17 * Math.sqrt(Math.abs(p.z) / (smax || 1)), z: p.z} : {x: p.x, y: p.y}; }),
                backgroundColor: c + (off ? "1a" : bubble ? "88" : "bb"), borderColor: c + (off ? "33" : ""), pointRadius: bubble ? undefined : (rows.length > 2000 ? 2 : 3)};
      })};
      var fx = function (v) { return xt ? new Date(v).toISOString().slice(0, 10) : fmtNum(v); };
      useChart(bubble ? "bubble" : "scatter", data, {responsive: true, maintainAspectRatio: false, animation: false,
        interaction: {mode: "nearest", intersect: true},
        plugins: {legend: {display: names.length > 1, position: "bottom", labels: {boxWidth: 12}},
                  tooltip: {callbacks: {label: function (c) { var p = c.raw; return (names.length > 1 ? c.dataset.label + ": " : "") + s.x + " " + fx(p.x) + ", " + s.y + " " + fmtNum(p.y, s.format) + (bubble ? ", " + s.size + " " + fmtNum(p.z) : ""); }}}},
        scales: {x: {type: "linear", title: {display: true, text: s.x}, ticks: {callback: fx}}, y: {title: {display: true, text: s.y}, ticks: {callback: function (v) { return fmtNum(v, s.format); }}}},
        onClick: function (evt, els) { var cur = spec(i); if (els.length && cur.group && CLICK && chart) toggleValue(cur.group, chart.data.datasets[els[0].datasetIndex].label); },
        onHover: function (evt, els) { evt.native.target.style.cursor = els.length && s.group && CLICK ? "pointer" : "default"; }}, null);
    }

    // ---- ECharts: heatmap, sankey, network graph, chord, tree, treemap, sunburst
    function echart(option, onClick) {
      var my = drawId;
      ecLib().then(function () {
        if (my !== drawId) return;
        if (ec && ecEpoch !== themeEpoch) { ec.dispose(); ec = null; }
        if (!ec) {
          body.innerHTML = ""; var d = el("div", "dec"); body.appendChild(d);
          ec = window.echarts.init(d, isDark() ? "dark" : null); ecEpoch = themeEpoch;
          if (window.ResizeObserver) new ResizeObserver(function () { if (ec && d.clientWidth > 0 && d.clientHeight > 0) ec.resize(); }).observe(d);  // not while on a hidden tab
        }
        option.backgroundColor = "transparent"; option.color = PALETTE; option.animation = false;
        option.textStyle = {fontFamily: getComputedStyle(document.body).fontFamily};
        option.tooltip = styleEchartsTip(option.tooltip || {trigger: "item"});
        ec.setOption(option, true);
        ec.off("click"); if (onClick) ec.on("click", onClick);
      });
    }
    var tipFmt = function (s) { return function (v) { return fmtNum(v, s.format); }; };
    function heatmap(s, idx) {
      if (!s.x || !s.y) return empty("Pick X and Y in this tile's settings (⋯).");
      var agg = aggOf(s), cells = {}, xt = {}, yt = {}, xo = [];
      idx.forEach(function (n) {
        var xk = axisKey(n, s.x, s.bucket), yk = axisKey(n, s.y, s.y_bucket); if (xk == null || yk == null) return;
        if (!xt[xk]) xo.push(xk);
        var v = measureOf(s, n, s.x);
        add(cells[xk + "\u0001" + yk] = cells[xk + "\u0001" + yk] || acc(), v, agg);
        add(xt[xk] = xt[xk] || acc(), v, agg); add(yt[yk] = yt[yk] || acc(), v, agg);
      });
      var tot = function (m) { var o = {}; for (var k in m) o[k] = result(m[k], agg) || 0; return o; };
      var lim = Number(s.limit) || 40;
      var xs = axisOrder(s.x, s.bucket, xo, tot(xt), s).slice(0, lim), ys = axisOrder(s.y, s.y_bucket, Object.keys(yt), tot(yt)).slice(0, lim);
      if (!xs.length) return empty("No rows match the filters.");
      if (T[s.y] !== "time" && T[s.y] !== "number") ys.reverse();  // biggest at the top
      var data = [], lo = Infinity, hi = -Infinity;
      ys.forEach(function (y, yi) { xs.forEach(function (x, xi) { var a = cells[x + "\u0001" + y]; if (!a) return; var v = result(a, agg); if (v == null) return; data.push([xi, yi, v]); lo = Math.min(lo, v); hi = Math.max(hi, v); }); });
      last = {head: [s.y + " \\ " + s.x].concat(xs), rows: ys.slice().reverse().map(function (y) { return [y].concat(xs.map(function (x) { var a = cells[x + "\u0001" + y]; return a ? result(a, agg) : null; })); })};
      var fx = S.f[s.x] || [], fy = S.f[s.y] || [];
      echart({
        tooltip: {position: "top", formatter: function (p) { return esc(s.y) + ": " + esc(ys[p.value[1]]) + "<br>" + esc(s.x) + ": " + esc(xs[p.value[0]]) + "<br><b>" + esc(fmtNum(p.value[2], s.format)) + "</b>"; }},
        grid: {left: 8, right: 12, top: 8, bottom: 52, containLabel: true},
        xAxis: {type: "category", data: xs, splitArea: {show: true}, axisLabel: {hideOverlap: true}},
        yAxis: {type: "category", data: ys, splitArea: {show: true}},
        visualMap: {min: lo === Infinity ? 0 : lo, max: hi === -Infinity ? 1 : hi, calculable: true, orient: "horizontal", left: "center", bottom: 0, itemHeight: 120, itemWidth: 10,
                    inRange: {color: RAMP}, formatter: tipFmt(s), textStyle: {fontSize: 11}},
        series: [{type: "heatmap", data: data.map(function (d) {
          var off = (fx.length && fx.indexOf(xs[d[0]]) < 0) || (fy.length && fy.indexOf(ys[d[1]]) < 0);
          return off ? {value: d, itemStyle: {opacity: 0.25}} : d;
        }), label: {show: xs.length * ys.length <= 120, formatter: function (p) { return fmtNum(p.value[2], s.format === "percent" ? "percent" : "compact"); }, fontSize: 10},
          emphasis: {itemStyle: {borderColor: "#111", borderWidth: 1}}}]
      }, function (p) { if (p.value) pickAll([[s.x, xs[p.value[0]]], [s.y, ys[p.value[1]]]]); });
    }
    function sankey(s, idx) {
      var p = pathOf(s), agg = aggOf(s);
      if (p.length < 2) return empty("Add two or more columns under Stages in this tile's settings (⋯).");
      var links = {}, SEP = "\u0002";
      idx.forEach(function (n) {
        var vals = p.map(function (c) { return axisKey(n, c, s.bucket); }), v = measureOf(s, n, p[0]);
        for (var l = 0; l < p.length - 1; l++) {
          if (vals[l] == null || vals[l + 1] == null) continue;
          var k = l + SEP + vals[l] + "\u0001" + (l + 1) + SEP + vals[l + 1];
          add(links[k] = links[k] || acc(), v, agg);
        }
      });
      var list = Object.keys(links).map(function (k) { var ab = k.split("\u0001"); return {source: ab[0], target: ab[1], value: result(links[k], agg)}; })
        .filter(function (l) { return l.value > 0; }).sort(function (a, b) { return b.value - a.value; }).slice(0, Number(s.limit) || 300);
      if (!list.length) return empty("No flows match the filters.");
      var nodes = {}; list.forEach(function (l) { nodes[l.source] = 1; nodes[l.target] = 1; });
      var name = function (id) { return id.split(SEP)[1]; }, level = function (id) { return Number(id.split(SEP)[0]); };
      last = {head: ["from_column", "from", "to_column", "to", s.value ? agg + " of " + s.value : agg],
              rows: list.map(function (l) { return [p[level(l.source)], name(l.source), p[level(l.target)], name(l.target), l.value]; })};
      echart({
        tooltip: {trigger: "item", formatter: function (q) { return q.dataType === "edge" ? esc(name(q.data.source)) + " → " + esc(name(q.data.target)) + ": <b>" + esc(fmtNum(q.data.value, s.format)) + "</b>" : esc(p[level(q.name)]) + ": " + esc(name(q.name)) + " <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }},
        series: [{type: "sankey", left: 8, right: 90, top: 8, bottom: 8, nodeGap: 8, emphasis: {focus: "adjacency"}, draggable: true,
          data: Object.keys(nodes).map(function (id) { return {name: id, depth: level(id), itemStyle: picked(p[level(id)], name(id)) ? undefined : {opacity: 0.25}}; }),
          links: list, lineStyle: {color: "gradient", opacity: 0.35}, label: {formatter: function (q) { return name(q.name); }, fontSize: 11}}]
      }, function (q) {
        if (q.dataType === "edge") pickAll([[p[level(q.data.source)], name(q.data.source)], [p[level(q.data.target)], name(q.data.target)]]);
        else if (CLICK && T[p[level(q.name)]] !== "time") toggleValue(p[level(q.name)], name(q.name));
      });
    }
    function network(s, idx) {
      if (!s.source || !s.target) return empty("Pick Source and Target columns in this tile's settings (⋯).");
      var agg = aggOf(s), edges = {}, chord = s.kind === "chord";
      idx.forEach(function (n) {
        var a = key(cell(n, s.source)), b = key(cell(n, s.target)); if (a === b && chord) return;
        add(edges[a + "\u0001" + b] = edges[a + "\u0001" + b] || acc(), measureOf(s, n, s.source), agg);
      });
      var list = Object.keys(edges).map(function (k) { var ab = k.split("\u0001"); return {source: ab[0], target: ab[1], value: result(edges[k], agg)}; })
        .filter(function (e) { return e.value > 0; }).sort(function (a, b) { return b.value - a.value; }).slice(0, Number(s.limit) || (chord ? 150 : 400));
      if (!list.length) return empty("No connections match the filters.");
      var w = {}, asSrc = {}, wmax = 0, emax = list[0].value;
      list.forEach(function (e) { w[e.source] = (w[e.source] || 0) + e.value; w[e.target] = (w[e.target] || 0) + e.value; asSrc[e.source] = 1; });
      for (var k in w) wmax = Math.max(wmax, w[k]);
      var names = Object.keys(w).sort(function (a, b) { return w[b] - w[a]; });
      var cat = function (nm) { return s.source === s.target ? 0 : asSrc[nm] ? 0 : 1; };
      var colOf = function (nm) { return asSrc[nm] ? s.source : s.target; };
      last = {head: [s.source, s.target, s.value ? agg + " of " + s.value : agg], rows: list.map(function (e) { return [e.source, e.target, e.value]; })};
      var dimmed = function (nm) { return !(picked(s.source, nm) || picked(s.target, nm)) || (S.f[s.source] && S.f[s.source].length && S.f[s.target] && S.f[s.target].length && !(picked(s.source, nm) && picked(s.target, nm))); };
      var nodeData = names.map(function (nm) {
        return {name: nm, value: w[nm], category: cat(nm), symbolSize: chord ? undefined : 8 + 30 * Math.sqrt(w[nm] / (wmax || 1)), itemStyle: dimmed(nm) ? {opacity: 0.25} : undefined};
      });
      var tip = {trigger: "item", formatter: function (q) { return q.dataType === "edge" ? esc(q.data.source) + " → " + esc(q.data.target) + ": <b>" + esc(fmtNum(q.data.value, s.format)) + "</b>" : esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }};
      var opt = chord ? {tooltip: tip, legend: {show: false},
          series: [{type: "chord", center: ["50%", "50%"], radius: ["68%", "76%"], padAngle: 2, clockwise: false, label: {show: true, fontSize: 11}, lineStyle: {color: "source", opacity: 0.45},
                    emphasis: {focus: "adjacency"}, data: nodeData.map(function (d) { return {name: d.name, itemStyle: d.itemStyle}; }), links: list}]}
        : {tooltip: tip, legend: s.source !== s.target ? {data: [s.source, s.target], bottom: 0} : {show: false},
          series: [{type: "graph", layout: "force", roam: true, draggable: true, data: nodeData, links: list.map(function (e) { return {source: e.source, target: e.target, value: e.value, lineStyle: {width: 1 + 5 * e.value / emax}}; }),
                    categories: [{name: s.source}, {name: s.target}], edgeSymbol: ["none", "arrow"], edgeSymbolSize: 6,
                    force: {repulsion: 160, edgeLength: [40, 140], gravity: 0.08}, label: {show: names.length <= 40, position: "right", fontSize: 11},
                    lineStyle: {opacity: 0.5, curveness: 0.12, color: "source"}, emphasis: {focus: "adjacency"}}]};
      echart(opt, function (q) {
        if (!CLICK) return;
        if (q.dataType === "edge") pickAll([[s.source, q.data.source], [s.target, q.data.target]]);
        else if (q.dataType === "node" || q.name) toggleValue(colOf(q.name), q.name);
      });
    }
    function hierarchy(s, idx) {
      var p = pathOf(s), agg = aggOf(s), kind = s.kind;
      if (!p.length) return empty("Add columns under Levels in this tile's settings (⋯).");
      var root = {children: {}, a: acc()};
      idx.forEach(function (n) {
        var v = measureOf(s, n, p[p.length - 1]), node = root; add(root.a, v, agg);
        for (var l = 0; l < p.length; l++) {
          var k = axisKey(n, p[l], s.bucket); if (k == null) break;
          node = node.children[k] || (node.children[k] = {name: k, children: {}, a: acc()});
          add(node.a, v, agg);
        }
      });
      var lim = Number(s.limit) || 50, rows = [];
      function out(nd, depth, vals) {
        var kids = Object.keys(nd.children).map(function (k) { return nd.children[k]; })
          .map(function (c) { c.v = result(c.a, agg) || 0; return c; }).filter(function (c) { return kind === "tree" || c.v > 0; })
          .sort(function (a, b) { return b.v - a.v; }).slice(0, lim);
        return kids.map(function (c) {
          var pv = vals.concat([c.name]), ok = pv.every(function (v, l) { return picked(p[l], v); });
          if (depth === p.length - 1) rows.push(pv.concat([c.v]));
          var o = {name: c.name, value: c.v, path: pv, itemStyle: ok ? undefined : {opacity: 0.3}};
          var ch = depth < p.length - 1 ? out(c, depth + 1, pv) : [];
          if (ch.length) o.children = ch;
          return o;
        });
      }
      var data = out(root, 0, []);
      last = {head: p.concat([s.value ? agg + " of " + s.value : agg]), rows: rows};
      if (!data.length) return empty("No rows match the filters.");
      var tip = {formatter: function (q) { var d = q.data || {}; return esc((d.path || [q.name]).join(" › ")) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }};
      var click = function (q) { var d = q.data; if (d && d.path) pickAll(d.path.map(function (v, l) { return [p[l], v]; })); };
      if (kind === "tree") {
        var top = {name: s.title || "all", value: result(root.a, agg), children: data};
        echart({tooltip: tip, series: [{type: "tree", data: [top], left: 60, right: 140, top: 10, bottom: 10, orient: "LR", initialTreeDepth: 2, expandAndCollapse: true, roam: true,
          symbolSize: 8, label: {position: "left", verticalAlign: "middle", align: "right", fontSize: 11, formatter: function (q) { return q.name + "  " + fmtNum(q.value, s.format === "percent" ? "percent" : "compact"); }},
          leaves: {label: {position: "right", align: "left"}}, lineStyle: {width: 1.2}}]});
        return;
      }
      if (kind === "treemap") echart({tooltip: tip, series: [{type: "treemap", data: data, nodeClick: false, roam: false, breadcrumb: {show: false}, left: 0, right: 0, top: 0, bottom: 0,
        leafDepth: p.length, upperLabel: {show: p.length > 1, height: 18, fontSize: 11}, label: {fontSize: 11},
        levels: [{itemStyle: {borderWidth: 2, gapWidth: 2}}, {colorSaturation: [0.35, 0.6], itemStyle: {gapWidth: 1, borderColorSaturation: 0.6}}]}]}, click);
      else echart({tooltip: tip, series: [{type: "sunburst", data: data, nodeClick: false, radius: [0, "94%"], sort: null, itemStyle: {borderWidth: 1, borderColor: isDark() ? "#111827" : "#fff"},
        label: {rotate: "radial", fontSize: 10, minAngle: 8}, emphasis: {focus: "ancestor"}}]}, click);
    }

    // ---- one category axis aggregated: [{k, v}] biggest first (or natural order), for rose / polar / radar / bullet
    function cats(s, idx, valueCol, agg) {
      var m = {}, b = s.bucket || "day", order = [];
      idx.forEach(function (n) { var k = s.x ? axisKey(n, s.x, b) : "all"; if (k == null) return; if (!m[k]) order.push(k); add(m[k] = m[k] || acc(), valueCol ? cell(n, valueCol) : (agg === "count_distinct" ? cell(n, s.x) : 1), agg); });
      var tot = {}; for (var k in m) tot[k] = result(m[k], agg) || 0;
      var keys = s.x ? axisOrder(s.x, b, order, tot, s) : order, topN = Number(s.top_n) || 0;
      if (topN && s.x && keys.length > topN) { var rest = keys.slice(topN), o = acc(), ol = otherLabel(rest.length); rest.forEach(function (k) { merge(o, m[k]); }); m[ol] = o; keys = keys.slice(0, topN).concat([ol]); }
      else keys = keys.slice(0, Number(s.limit) || 25);
      return keys.map(function (k) { return {k: k, v: result(m[k], agg)}; });
    }
    function rose(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      var agg = aggOf(s), r = cats(s, idx, s.value, agg), sel = S.f[s.x] || [];
      last = {head: [s.x, s.value ? agg + " of " + s.value : agg], rows: r.map(function (d) { return [d.k, d.v]; })};
      if (!r.length) return empty("No rows match the filters.");
      echart({tooltip: {trigger: "item", formatter: function (q) { return esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b> (" + q.percent + "%)"; }},
        legend: {bottom: 0, type: "scroll"},
        series: [{type: "pie", roseType: "area", radius: ["12%", "78%"], center: ["50%", "46%"], itemStyle: {borderRadius: 4},
          label: {fontSize: 11}, data: r.map(function (d) { return {name: d.k, value: d.v, itemStyle: sel.length && sel.indexOf(d.k) < 0 ? {opacity: 0.3} : undefined}; })}]},
        function (q) { if (CLICK && T[s.x] !== "time") toggleValue(s.x, q.name); });
    }
    function polarBar(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      var agg = aggOf(s), r = cats(s, idx, s.value, agg), sel = S.f[s.x] || [];
      last = {head: [s.x, s.value ? agg + " of " + s.value : agg], rows: r.map(function (d) { return [d.k, d.v]; })};
      if (!r.length) return empty("No rows match the filters.");
      echart({tooltip: {formatter: function (q) { return esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }},
        polar: {radius: ["12%", "78%"]}, angleAxis: {type: "category", data: r.map(function (d) { return d.k; }), startAngle: 90, axisLabel: {fontSize: 10, interval: 0}},
        radiusAxis: {axisLabel: {formatter: tipFmt(s), fontSize: 9}, splitLine: {lineStyle: {opacity: 0.25}}},
        series: [{type: "bar", coordinateSystem: "polar", barWidth: "80%",
          data: r.map(function (d, n) { return {value: d.v, name: d.k, itemStyle: {color: PALETTE[n % PALETTE.length], opacity: sel.length && sel.indexOf(d.k) < 0 ? 0.3 : 1}}; })}]},
        function (q) { if (CLICK && T[s.x] !== "time") toggleValue(s.x, q.name); });
    }
    function radar(s, idx) {
      var agg = aggOf(s), axes = listOf(s.columns), byCol = axes.length > 0;
      if (!byCol && !s.x) return empty("Pick X (the spokes), or list numeric columns as the spokes, in this tile's settings (⋯).");
      var groups = {}, names = [];
      idx.forEach(function (n) {
        var g = s.group ? key(cell(n, s.group)) : (s.value || "all"); if (!groups[g]) { groups[g] = {}; names.push(g); }
        if (byCol) axes.forEach(function (c) { add(groups[g][c] = groups[g][c] || acc(), cell(n, c), agg === "count" ? "avg" : agg); });
        else { var k = axisKey(n, s.x, s.bucket); if (k != null) add(groups[g][k] = groups[g][k] || acc(), measureOf(s, n, s.x), agg); }
      });
      if (!byCol) { var tot = {}; names.forEach(function (g) { for (var k in groups[g]) tot[k] = (tot[k] || 0) + (result(groups[g][k], agg) || 0); }); axes = axisOrder(s.x, s.bucket, Object.keys(tot), tot).slice(0, Number(s.limit) || 12); }
      names.sort(function (a, b) { return Object.keys(groups[b]).length - Object.keys(groups[a]).length; }); names = names.slice(0, 8);
      var a2 = byCol && agg === "count" ? "avg" : agg;
      var vals = names.map(function (g) { return axes.map(function (c) { return result(groups[g][c], a2) || 0; }); });
      if (!axes.length || !names.length) return empty("No rows match the filters.");
      var mx = axes.map(function (_, j) { return Math.max.apply(null, vals.map(function (v) { return v[j]; })) * 1.1 || 1; });
      last = {head: [s.group || "series"].concat(axes), rows: names.map(function (g, n) { return [g].concat(vals[n]); })};
      echart({tooltip: {trigger: "item"}, legend: {bottom: 0, type: "scroll", show: names.length > 1},
        radar: {indicator: axes.map(function (c, j) { return {name: c, max: mx[j]}; }), radius: "64%", center: ["50%", "48%"], axisName: {fontSize: 11}},
        series: [{type: "radar", areaStyle: {opacity: 0.15}, symbolSize: 4,
          data: names.map(function (g, n) { return {name: g, value: vals[n], lineStyle: {opacity: s.group && (S.f[s.group] || []).length && S.f[s.group].indexOf(g) < 0 ? 0.25 : 1}}; })}]},
        function (q) { if (s.group && CLICK) toggleValue(s.group, q.name); });
    }
    function gauge(s, idx) {
      if (s.group) return multiGauge(s, idx);
      var agg = aggOf(s), a = acc(); idx.forEach(function (n) { add(a, measureOf(s, n, s.x), agg); });
      var v = result(a, agg), pct = s.format === "percent", lo = s.min != null ? Number(s.min) : 0;
      var bands = (s.bands || []).map(Number), hi = s.max != null ? Number(s.max) : pct ? 1 : Math.max(v || 0, bands[bands.length - 1] || 0) * 1.25 || 1;
      last = {head: [s.title || "value"], rows: [[v]]};
      var stops = bands.length ? bands.map(function (b, n) { return [(b - lo) / (hi - lo), ["#1f9d8b", "#d4a017", "#e2603f", "#c0392b"][n % 4]]; }).concat([[1, ["#1f9d8b", "#d4a017", "#e2603f", "#c0392b"][bands.length % 4]]]) : [[1, PALETTE[0]]];
      if (s.invert && bands.length) stops = stops.map(function (st, n) { return [st[0], stops[stops.length - 1 - n][1]]; });
      echart({series: [{type: "gauge", min: lo, max: hi, radius: "92%", center: ["50%", "60%"], startAngle: 200, endAngle: -20, progress: {show: !bands.length, width: 14},
        axisLine: {lineStyle: {width: 14, color: bands.length ? stops : [[1, "rgba(127,127,127,.18)"]]}}, pointer: {show: !!bands.length, width: 5},
        axisTick: {show: false}, splitLine: {length: 8, lineStyle: {width: 1}}, axisLabel: {distance: 18, fontSize: 10, formatter: tipFmt(s)},
        detail: {valueAnimation: false, offsetCenter: [0, "38%"], fontSize: 26, fontWeight: 800, formatter: tipFmt(s)}, data: [{value: v == null ? 0 : v}]}]});
    }
    // several values on one dial: concentric rings, one per group value
    function multiGauge(s, idx) {
      var r = cats({x: s.group, limit: s.limit || 5}, idx, s.value, aggOf(s)), pct = s.format === "percent";
      var hi = s.max != null ? Number(s.max) : pct ? 1 : Math.max.apply(null, r.map(function (d) { return d.v || 0; })) * 1.15 || 1, lo = s.min != null ? Number(s.min) : 0;
      last = {head: [s.group, s.title || "value"], rows: r.map(function (d) { return [d.k, d.v]; })};
      if (!r.length) return empty("No rows match the filters.");
      var step = 64 / Math.max(r.length, 1);
      echart({tooltip: {formatter: function (q) { return esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }}, legend: {bottom: 0, type: "scroll", data: r.map(function (d) { return d.k; })},
        series: r.map(function (d, n) { return {type: "gauge", name: d.k, min: lo, max: hi, startAngle: 90, endAngle: -270, center: ["50%", "46%"], radius: (88 - n * step) + "%",
          pointer: {show: false}, progress: {show: true, roundCap: true, width: Math.max(6, step * 0.9), itemStyle: {color: PALETTE[n % PALETTE.length]}},
          axisLine: {lineStyle: {width: Math.max(6, step * 0.9), color: [[1, "rgba(127,127,127,.14)"]]}}, splitLine: {show: false}, axisTick: {show: false}, axisLabel: {show: false},
          title: {show: false}, detail: {show: n === 0, offsetCenter: [0, 0], fontSize: 13, formatter: function () { return r.map(function (x) { return x.k + " " + fmtNum(x.v, s.format); }).slice(0, 3).join("\n"); }},
          data: [{name: d.k, value: d.v || 0}]}; })});
    }
    function bullet(s, idx) {
      var agg = aggOf(s), r = cats(s, idx, s.value, agg), goals = {}, bands = (s.bands || []).map(Number);
      var goalCol = s.goal_value != null && s.goal_value !== "" && col[s.goal_value] !== undefined ? s.goal_value : null;
      var goal = s.goal != null && s.goal !== "" ? Number(s.goal) : !goalCol && s.goal_value != null && s.goal_value !== "" && !isNaN(Number(s.goal_value)) ? Number(s.goal_value) : null;  // goal_value: 200 is a fixed goal
      if (goalCol) { var g = cats(s, idx, goalCol, s.agg2 || agg); g.forEach(function (d) { goals[d.k] = d.v; }); }
      r.forEach(function (d) { d.g = goalCol ? goals[d.k] : goal; });
      if (!r.length) return empty("No rows match the filters.");
      last = {head: [s.x || "", s.value ? agg + " of " + s.value : agg, "goal"], rows: r.map(function (d) { return [d.k, d.v, d.g]; })};
      var mx = Math.max.apply(null, r.map(function (d) { return Math.max(d.v || 0, d.g || 0); }).concat(bands)) * 1.08 || 1;
      var labels = r.map(function (d) { return d.k; }), edges = [0].concat(bands.filter(function (b) { return b < mx; })).concat([mx]);
      var grey = isDark() ? ["#374151", "#2b3442", "#202834", "#1a2029"] : ["#d6d9df", "#e3e6ea", "#eef0f3", "#f6f7f9"];
      var series = edges.slice(1).map(function (e, n) { return {type: "bar", stack: "bands", silent: true, barWidth: "70%", itemStyle: {color: grey[n % 4]}, data: labels.map(function () { return e - edges[n]; }), z: 1}; });
      series.push({type: "bar", barWidth: "28%", barGap: "-70%", z: 3, data: r.map(function (d) { var off = s.x && (S.f[s.x] || []).length && S.f[s.x].indexOf(d.k) < 0; return {value: d.v, itemStyle: {color: off ? PALETTE[0] + "55" : (d.g != null && d.v >= d.g) !== !!s.invert ? "#1f9d8b" : PALETTE[0]}}; }), name: "actual"});
      series.push({type: "scatter", z: 4, symbol: "rect", symbolSize: [3, 22], itemStyle: {color: isDark() ? "#f9fafb" : "#111827"}, data: r.map(function (d) { return d.g; }), name: "goal"});
      echart({grid: {left: 8, right: 24, top: 8, bottom: 8, containLabel: true}, tooltip: {trigger: "axis", axisPointer: {type: "shadow"},
          formatter: function (ps) { var d = r[ps[0].dataIndex]; return esc(d.k) + "<br>actual <b>" + esc(fmtNum(d.v, s.format)) + "</b>" + (d.g != null ? "<br>goal " + esc(fmtNum(d.g, s.format)) : ""); }},
        xAxis: {type: "value", max: mx, axisLabel: {formatter: tipFmt(s)}, splitLine: {show: false}}, yAxis: {type: "category", data: labels, inverse: true, axisTick: {show: false}},
        series: series}, function (q) { if (s.x && T[s.x] !== "time" && CLICK && q.seriesName === "actual") toggleValue(s.x, labels[q.dataIndex]); });
    }
    function spiral(s, idx) {
      var tc = s.x || C.time_column; if (!tc || T[tc] !== "time") return empty("A spiral needs a time column as X.");
      var cyc = s.cycle || "week", b = s.bucket && !DERIVED[s.bucket] ? s.bucket : cyc === "day" ? "hour" : "day";
      var r = series({x: tc, bucket: b, value: s.value, agg: s.agg}, idx); if (!r.keys.length) return empty("No rows match the filters.");
      var period = cyc === "day" ? 86400e3 : cyc === "year" ? 365.2425 * 86400e3 : 7 * 86400e3;
      var origin = cyc === "week" ? floorT(r.keys[0], "week") : cyc === "year" ? Date.UTC(new Date(r.keys[0]).getUTCFullYear(), 0, 1) : floorT(r.keys[0], "day");
      var vals = r.series[0] ? r.series[0].values : [], lo = Infinity, hi = -Infinity;
      var pts = r.keys.map(function (k, n) { var f = (k - origin) / period, v = vals[n] || 0; lo = Math.min(lo, v); hi = Math.max(hi, v); return [f + 1, (f % 1) * 360, v, r.labels[n]]; });  // polar points are [radius, angle]
      last = {head: [tc + " (" + b + ")", s.value ? aggOf(s) + " of " + s.value : aggOf(s)], rows: r.labels.map(function (l, n) { return [l, vals[n]]; })};
      var ticks = cyc === "day" ? HOURS.filter(function (_, h) { return h % 3 === 0; }) : cyc === "week" ? WD : MO;
      echart({tooltip: {formatter: function (q) { return esc(q.value[3]) + ": <b>" + esc(fmtNum(q.value[2], s.format)) + "</b>"; }},
        polar: {radius: ["6%", "80%"]}, angleAxis: {type: "value", min: 0, max: 360, interval: 360 / ticks.length, startAngle: 90, clockwise: true,
          axisLabel: {formatter: function (v) { return ticks[Math.round(v / (360 / ticks.length)) % ticks.length]; }, fontSize: 10}, splitLine: {show: true, lineStyle: {opacity: 0.3}}},
        radiusAxis: {type: "value", min: 0, axisLabel: {show: false}, splitLine: {lineStyle: {opacity: 0.2}}},
        visualMap: {show: true, dimension: 2, min: lo, max: hi, orient: "horizontal", left: "center", bottom: 0, itemHeight: 110, itemWidth: 10, calculable: true,
          inRange: {color: RAMP}, formatter: tipFmt(s), textStyle: {fontSize: 10}},
        series: [{type: "line", coordinateSystem: "polar", showSymbol: false, lineStyle: {width: 1, opacity: 0.35, color: "#888"}, data: pts, silent: true},
                 {type: "scatter", coordinateSystem: "polar", symbolSize: Math.max(3, Math.min(10, 1400 / pts.length)), data: pts}]});
    }
    var COMPASS = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE", "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"];
    function windrose(s, idx) {
      if (!s.x) return empty("Pick the direction column (degrees or N/NE/...) as X in this tile's settings (⋯).");
      var agg = aggOf(s), bands = (s.bands || []).map(Number).sort(function (a, b) { return a - b; }), cells = {}, groups = {};
      var band = function (v) { if (!bands.length) return "all"; var x = Number(v); if (v == null || isNaN(x)) return null; for (var n = 0; n < bands.length; n++) if (x < bands[n]) return (n ? bands[n - 1] : 0) + "–" + bands[n]; return bands[bands.length - 1] + "+"; };
      var labelsInOrder = bands.length ? bands.map(function (b, n) { return (n ? bands[n - 1] : 0) + "–" + b; }).concat([bands[bands.length - 1] + "+"]) : ["all"];
      idx.forEach(function (n) {
        var d = cell(n, s.x), sec;
        if (typeof d === "number") sec = COMPASS[Math.round((((d % 360) + 360) % 360) / 22.5) % 16];
        else { sec = String(d == null ? "" : d).trim().toUpperCase(); if (COMPASS.indexOf(sec) < 0) return; }
        var g = s.group ? (T[s.group] === "number" && bands.length ? band(cell(n, s.group)) : key(cell(n, s.group))) : "all"; if (g == null) return;
        groups[g] = 1; add(cells[sec + "\u0001" + g] = cells[sec + "\u0001" + g] || acc(), measureOf(s, n, s.x), agg);
      });
      var gnames = s.group && T[s.group] === "number" && bands.length ? labelsInOrder.filter(function (g) { return groups[g]; }) : Object.keys(groups).sort();
      if (!gnames.length) return empty("No directions match the filters.");
      var pct = agg === "count" && s.format !== "number", total = 0;
      gnames.forEach(function (g) { COMPASS.forEach(function (c) { total += result(cells[c + "\u0001" + g], agg) || 0; }); });
      var val = function (c, g) { var v = result(cells[c + "\u0001" + g], agg) || 0; return pct ? v / (total || 1) : v; };
      last = {head: ["direction"].concat(gnames), rows: COMPASS.map(function (c) { return [c].concat(gnames.map(function (g) { return val(c, g); })); })};
      var f = pct ? function (v) { return fmtNum(v, "percent"); } : tipFmt(s);
      echart({tooltip: {trigger: "item", formatter: function (q) { return esc(q.name) + " · " + esc(q.seriesName) + ": <b>" + esc(f(q.value)) + "</b>"; }},
        legend: {bottom: 0, show: gnames.length > 1, type: "scroll"}, polar: {radius: ["4%", "76%"], center: ["50%", "47%"]},
        angleAxis: {type: "category", data: COMPASS, startAngle: 90 + 360 / 32, clockwise: true, axisLabel: {fontSize: 10}},
        radiusAxis: {axisLabel: {formatter: f, fontSize: 9}, splitLine: {lineStyle: {opacity: 0.3}}},
        series: gnames.map(function (g, n) { return {type: "bar", name: g, coordinateSystem: "polar", stack: "w", data: COMPASS.map(function (c) { return val(c, g); }), itemStyle: {color: PALETTE[n % PALETTE.length]}}; })});
    }
    // Venn: 2-3 sets, from true/false columns (sets) or from a set-name column (x) and an item id column (item)
    function venn(s, idx) {
      var names = [], members = [];
      var truthy = function (v) { return v === true || v === 1 || /^(true|yes|y|1)$/i.test(String(v == null ? "" : v)); };
      if (listOf(s.sets).length) {
        names = listOf(s.sets).slice(0, 3);
        idx.forEach(function (n) { members.push(names.map(function (c) { return truthy(cell(n, c)); })); });
      } else if (s.x && s.item) {
        var by = {}, cnt = {};
        idx.forEach(function (n) { var it = key(cell(n, s.item)), st = key(cell(n, s.x)); (by[it] = by[it] || {})[st] = 1; cnt[st] = (cnt[st] || 0) + 1; });
        names = Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a]; }).slice(0, 3);
        Object.keys(by).forEach(function (it) { members.push(names.map(function (st) { return !!by[it][st]; })); });
      } else return empty("List 2-3 true/false columns as sets, or pick a set column (X) and an item column, in this tile's settings (⋯).");
      if (names.length < 2) return empty("A Venn diagram needs at least two sets.");
      var region = {}, sizes = names.map(function () { return 0; });
      members.forEach(function (m) { var k = m.map(function (b) { return b ? 1 : 0; }).join(""); if (k.indexOf("1") < 0) return; region[k] = (region[k] || 0) + 1; m.forEach(function (b, j) { if (b) sizes[j]++; }); });
      var three = names.length === 3, W = 360, H = 240, R = 78;
      var cx = three ? [140, 220, 180] : [145, 215], cy = three ? [100, 100, 165] : [120, 120];
      var col = function (j) { return PALETTE[j]; }, txt = getComputedStyle(document.body).color;
      var svg = ['<svg viewBox="0 0 ' + W + " " + H + '" class="dvenn" role="img" aria-label="Venn diagram of ' + esc(names.join(", ")) + '">'];
      names.forEach(function (nm, j) { svg.push('<circle cx="' + cx[j] + '" cy="' + cy[j] + '" r="' + R + '" fill="' + col(j) + '" fill-opacity=".22" stroke="' + col(j) + '" stroke-width="1.5"/>'); });
      var lab = three ? {"100": [105, 80], "010": [255, 80], "001": [180, 205], "110": [180, 72], "101": [140, 150], "011": [220, 150], "111": [180, 122]}
                      : {"10": [110, 124], "01": [250, 124], "11": [180, 124]};
      Object.keys(lab).forEach(function (k) { svg.push('<text x="' + lab[k][0] + '" y="' + lab[k][1] + '" text-anchor="middle" font-size="15" font-weight="700" fill="' + txt + '">' + esc(fmtNum(region[k] || 0)) + "</text>"); });
      var nl = three ? [[60, 22, "start"], [300, 22, "end"], [180, 238, "middle"]] : [[70, 30, "start"], [290, 30, "end"]];
      names.forEach(function (nm, j) { svg.push('<text x="' + nl[j][0] + '" y="' + nl[j][1] + '" text-anchor="' + nl[j][2] + '" font-size="12" font-weight="600" fill="' + col(j) + '">' + esc(nm) + " (" + esc(fmtNum(sizes[j])) + ")</text>"); });
      svg.push("</svg>");
      body.innerHTML = '<div class="dvennwrap">' + svg.join("") + "</div>";
      last = {head: names.concat(["count"]), rows: Object.keys(region).sort().reverse().map(function (k) { return k.split("").map(function (b) { return b === "1" ? "yes" : "no"; }).concat([region[k]]); })};
    }
    function gantt(s, idx) {
      if (!s.x || !s.end || !s.y) return empty("Pick Start (X), End and the row label (Y) in this tile's settings (⋯).");
      var lim = Number(s.limit) || 200, rows = [], groups = {}, names = [];
      var tv = function (n, c) { return T[c] === "time" ? times[c][n] : Number(cell(n, c)); };
      var sorted = idx.filter(function (n) { return !isNaN(tv(n, s.x)) && !isNaN(tv(n, s.end)) && cell(n, s.x) != null && cell(n, s.end) != null; })
        .sort(function (a, b) { return tv(a, s.x) - tv(b, s.x); }).slice(0, lim);
      if (!sorted.length) return empty("No rows with both a start and an end.");
      var ylabels = []; sorted.forEach(function (n) { var y = key(cell(n, s.y)); if (ylabels.indexOf(y) < 0) ylabels.push(y); });
      sorted.forEach(function (n) {
        var g = s.group ? key(cell(n, s.group)) : "task"; if (!groups[g]) { groups[g] = []; names.push(g); }
        groups[g].push({x: [tv(n, s.x), tv(n, s.end)], y: key(cell(n, s.y))});
        rows.push([key(cell(n, s.y)), cell(n, s.x), cell(n, s.end)].concat(s.group ? [g] : []));
      });
      last = {head: [s.y, s.x, s.end].concat(s.group ? [s.group] : []), rows: rows};
      var xt = T[s.x] === "time", fx = function (v) { if (!xt) return fmtNum(v); var d = new Date(v).toISOString(); return d.slice(0, 10) + (d.slice(11, 16) !== "00:00" ? " " + d.slice(11, 16) : ""); };
      var sel = s.group ? (S.f[s.group] || []) : [];
      useChart("bar", {labels: ylabels, datasets: names.map(function (g, n) { return {label: g, data: groups[g], backgroundColor: PALETTE[n % PALETTE.length] + (sel.length && sel.indexOf(g) < 0 ? "40" : ""), borderRadius: 3, borderSkipped: false, barPercentage: 0.8, categoryPercentage: 0.9, grouped: false}; })},
        {indexAxis: "y", responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "nearest", intersect: true},
         plugins: {legend: {display: names.length > 1, position: "bottom", labels: {boxWidth: 12}},
                   tooltip: {callbacks: {label: function (c) { var p = c.raw; return (names.length > 1 ? c.dataset.label + ": " : "") + fx(p.x[0]) + " → " + fx(p.x[1]) + (xt ? " (" + fmtNum((p.x[1] - p.x[0]) / 1000, "duration") + ")" : ""); }}}},
         scales: {x: {type: "linear", min: Math.min.apply(null, sorted.map(function (n) { return tv(n, s.x); })), ticks: {callback: fx, maxRotation: 0, autoSkip: true}},
                  y: {type: "category", ticks: {autoSkip: ylabels.length > 40}}},
         onClick: function (evt, els) { if (els.length && s.group && CLICK && chart) toggleValue(s.group, chart.data.datasets[els[0].datasetIndex].label); }}, null);
    }
    function quantile(sorted, q) { if (!sorted.length) return null; var p = (sorted.length - 1) * q, lo = Math.floor(p), hi = Math.ceil(p); return sorted[lo] + (sorted[hi] - sorted[lo]) * (p - lo); }
    // Fan: per time bucket, the median with 25-75% and 10-90% bands of value (or given lower/upper columns around value)
    function fan(s, idx) {
      if (!s.x || T[s.x] !== "time" || !s.value) return empty("A fan chart needs a time X and a numeric value.");
      var b = s.bucket && !DERIVED[s.bucket] ? s.bucket : "day", by = {}, lohi = s.lower && s.upper;
      idx.forEach(function (n) {
        var t = times[s.x][n], v = Number(cell(n, s.value)); if (isNaN(t) || cell(n, s.value) == null || isNaN(v)) return;
        var k = floorT(t, b), e = by[k] = by[k] || {v: [], lo: [], hi: []};
        e.v.push(v); if (lohi) { e.lo.push(Number(cell(n, s.lower))); e.hi.push(Number(cell(n, s.upper))); }
      });
      var keys = Object.keys(by).map(Number).sort(function (a, c) { return a - c; });
      if (!keys.length) return empty("No rows match the filters.");
      var labels = keys.map(function (k) { return fmtT(k, b); }), mean = function (a) { var t = 0, c = 0; a.forEach(function (x) { if (!isNaN(x)) { t += x; c++; } }); return c ? t / c : null; };
      var ds, head;
      if (lohi) {
        var mid = keys.map(function (k) { return mean(by[k].v); }), lo = keys.map(function (k) { return mean(by[k].lo); }), hi = keys.map(function (k) { return mean(by[k].hi); });
        ds = [{label: s.lower, data: lo, borderWidth: 0, pointRadius: 0, fill: false}, {label: s.lower + "–" + s.upper, data: hi, borderWidth: 0, pointRadius: 0, fill: "-1", backgroundColor: PALETTE[0] + "33"},
              {label: s.value, data: mid, borderColor: PALETTE[0], pointRadius: 0, borderWidth: 2, fill: false}];
        head = [s.x, s.lower, s.value, s.upper]; last = {head: head, rows: labels.map(function (l, n) { return [l, lo[n], mid[n], hi[n]]; })};
      } else {
        var q = keys.map(function (k) { var a = by[k].v.slice().sort(function (x, y) { return x - y; }); return [0.1, 0.25, 0.5, 0.75, 0.9].map(function (p) { return quantile(a, p); }); });
        var line = function (j) { return q.map(function (r) { return r[j]; }); };
        ds = [{label: "p10", data: line(0), borderWidth: 0, pointRadius: 0, fill: false}, {label: "p10–p90", data: line(4), borderWidth: 0, pointRadius: 0, fill: "-1", backgroundColor: PALETTE[0] + "22"},
              {label: "p25", data: line(1), borderWidth: 0, pointRadius: 0, fill: false}, {label: "p25–p75", data: line(3), borderWidth: 0, pointRadius: 0, fill: "-1", backgroundColor: PALETTE[0] + "44"},
              {label: "median", data: line(2), borderColor: PALETTE[0], borderWidth: 2, pointRadius: 0, fill: false}];
        last = {head: [s.x, "p10", "p25", "median", "p75", "p90"], rows: labels.map(function (l, n) { return [l].concat(q[n]); })};
      }
      ds.forEach(function (d) { d.tension = 0.3; d.spanGaps = true; if (!d.borderColor) d.borderColor = "transparent"; });
      useChart("line", {labels: labels, datasets: ds}, {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false},
        plugins: {legend: {display: true, position: "bottom", labels: {boxWidth: 12, filter: function (it) { return it.text.indexOf("–") >= 0 || it.text === "median" || it.text === s.value; }}},
                  tooltip: {callbacks: {label: function (c) { return c.dataset.label.replace(/–.*/, "") === c.dataset.label ? c.dataset.label + ": " + fmtNum(c.raw, s.format) : c.dataset.label.split("–")[1] + ": " + fmtNum(c.raw, s.format); }}}},
        scales: {x: {ticks: {maxRotation: 0, autoSkip: true}}, y: {ticks: {callback: function (v) { return fmtNum(v, s.format); }}}}}, null);
    }

    // ---- distributions: histogram, box plot, violin, density
    function numsBy(s, idx, c) {  // {group: [numbers]} for column c
      var out = {}, names = [];
      idx.forEach(function (n) { var v = Number(cell(n, c)); if (cell(n, c) == null || isNaN(v)) return; var g = s.group ? key(cell(n, s.group)) : (s.x && s.kind !== "histogram" && s.kind !== "density" ? key(cell(n, s.x)) : c); if (!out[g]) { out[g] = []; names.push(g); } out[g].push(v); });
      names.sort(function (a, b) { return out[b].length - out[a].length; });
      return {groups: out, names: names.slice(0, Number(s.limit) || 12)};
    }
    function niceStep(span, n) { var raw = span / n, p = Math.pow(10, Math.floor(Math.log10(raw))), m = raw / p; return (m < 1.5 ? 1 : m < 3 ? 2 : m < 7 ? 5 : 10) * p; }
    function histogram(s, idx) {
      var c = s.value || s.x; if (!c || T[c] !== "number") return empty("Pick a numeric Value in this tile's settings (⋯).");
      var g = numsBy(s, idx, c), all = []; g.names.forEach(function (k) { all = all.concat(g.groups[k]); });
      if (!all.length) return empty("No numbers match the filters.");
      all.sort(function (a, b) { return a - b; });
      var lo = s.min != null ? Number(s.min) : all[0], hi = s.max != null ? Number(s.max) : all[all.length - 1];
      var step = s.bin_width ? Number(s.bin_width) : niceStep((hi - lo) || 1, Number(s.bins) || Math.min(40, Math.max(8, Math.ceil(Math.log2(all.length) + 1) * 2)));
      var start = Math.floor(lo / step) * step, nb = Math.max(1, Math.ceil((hi - start) / step + 1e-9)); if (start + nb * step <= hi) nb++;
      nb = Math.min(nb, 200);
      var edges = []; for (var b = 0; b <= nb; b++) edges.push(+(start + b * step).toPrecision(12));
      var counts = g.names.map(function (k) { var a = edges.slice(1).map(function () { return 0; }); g.groups[k].forEach(function (v) { if (v < lo || v > hi) return; var j = Math.min(nb - 1, Math.floor((v - start) / step)); a[j]++; }); return a; });
      var labels = edges.slice(1).map(function (e, j) { return fmtNum(edges[j], s.format) + "–" + fmtNum(e, s.format); });
      last = {head: ["from", "to"].concat(g.names), rows: labels.map(function (_, j) { return [edges[j], edges[j + 1]].concat(counts.map(function (a) { return a[j]; })); })};
      var rng = S.r[c] || [null, null];
      useChart("bar", {labels: labels, datasets: g.names.map(function (k, n) { var col0 = PALETTE[n % PALETTE.length]; return {label: k, data: counts[n], backgroundColor: edges.slice(1).map(function (e, j) { return (rng[0] != null || rng[1] != null) && (edges[j] < (rng[0] == null ? -Infinity : rng[0]) || e > (rng[1] == null ? Infinity : rng[1]) + step / 2) ? col0 + "40" : col0 + (g.names.length > 1 ? "aa" : ""); }), barPercentage: 1, categoryPercentage: 1, borderWidth: 0, stack: "h"}; })},
        {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false},
         plugins: {legend: {display: g.names.length > 1, position: "bottom", labels: {boxWidth: 12}}, tooltip: {}},
         scales: {x: {stacked: true, ticks: {maxRotation: 0, autoSkip: true}}, y: {stacked: true, beginAtZero: true, title: {display: true, text: "rows"}}},
         onClick: function (evt, els) {  // a bin sets a range filter on the column
           if (!els.length || !CLICK) return; var j = els[0].index, cur = S.r[c];
           S.r[c] = cur && cur[0] === edges[j] && cur[1] === edges[j + 1] ? [null, null] : [edges[j], edges[j + 1]]; refresh();
         }}, null);
    }
    function kde(vals, grid) {
      var n = vals.length, mean = vals.reduce(function (a, b) { return a + b; }, 0) / n, sd = Math.sqrt(vals.reduce(function (a, b) { return a + (b - mean) * (b - mean); }, 0) / Math.max(1, n - 1)) || 1;
      var h = 1.06 * sd * Math.pow(n, -0.2), k = 1 / (n * h * Math.sqrt(2 * Math.PI));
      return grid.map(function (x) { var t = 0; for (var i = 0; i < n; i++) { var u = (x - vals[i]) / h; t += Math.exp(-0.5 * u * u); } return t * k; });
    }
    function sample(a, m) { if (a.length <= m) return a; var out = [], st = a.length / m; for (var i = 0; i < m; i++) out.push(a[Math.floor(i * st)]); return out; }
    function density(s, idx) {
      var c = s.value || s.x; if (!c || T[c] !== "number") return empty("Pick a numeric Value in this tile's settings (⋯).");
      var g = numsBy(s, idx, c), all = []; g.names.forEach(function (k) { all = all.concat(g.groups[k]); });
      if (all.length < 2) return empty("Not enough numbers for a density curve.");
      all.sort(function (a, b) { return a - b; });
      var lo = s.min != null ? Number(s.min) : quantile(all, 0.005), hi = s.max != null ? Number(s.max) : quantile(all, 0.995), grid = [];
      for (var j = 0; j <= 120; j++) grid.push(lo + (hi - lo) * j / 120);
      var curves = g.names.map(function (k) { return kde(sample(g.groups[k].slice().sort(function (a, b) { return a - b; }), 3000), grid); });
      last = {head: [c].concat(g.names), rows: grid.map(function (x, j) { return [x].concat(curves.map(function (cv) { return cv[j]; })); })};
      useChart("line", {labels: grid.map(function (x) { return fmtNum(x, s.format); }), datasets: g.names.map(function (k, n) { var col0 = PALETTE[n % PALETTE.length]; return {label: k, data: curves[n], borderColor: col0, backgroundColor: col0 + "30", fill: true, pointRadius: 0, tension: 0.3}; })},
        {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false},
         plugins: {legend: {display: g.names.length > 1, position: "bottom", labels: {boxWidth: 12}}, tooltip: {callbacks: {label: function (q) { return q.dataset.label + ": " + q.raw.toPrecision(3); }}}},
         scales: {x: {ticks: {maxRotation: 0, autoSkip: true, maxTicksLimit: 8}}, y: {beginAtZero: true, ticks: {display: false}, title: {display: true, text: "density"}}}}, null);
    }
    function boxStats(a) { a = a.slice().sort(function (x, y) { return x - y; }); var q1 = quantile(a, 0.25), q3 = quantile(a, 0.75), iqr = q3 - q1, lo = q1 - 1.5 * iqr, hi = q3 + 1.5 * iqr;
      var inside = a.filter(function (v) { return v >= lo && v <= hi; }); return {box: [inside[0], q1, quantile(a, 0.5), q3, inside[inside.length - 1]], out: a.filter(function (v) { return v < lo || v > hi; }), n: a.length}; }
    function boxplot(s, idx) {
      var c = s.value; if (!c || T[c] !== "number") return empty("Pick a numeric Value (and optionally X to compare groups) in this tile's settings (⋯).");
      var g = numsBy(s, idx, c); if (!g.names.length) return empty("No numbers match the filters.");
      if (s.x && T[s.x] === "number") g.names.sort(function (a, b) { return Number(a) - Number(b); });
      var st = g.names.map(function (k) { return boxStats(g.groups[k]); }), violin = s.kind === "violin";
      last = {head: [s.x || s.group || "", "n", "min (whisker)", "q1", "median", "q3", "max (whisker)", "outliers"], rows: g.names.map(function (k, n) { return [k, st[n].n].concat(st[n].box).concat([st[n].out.length]); })};
      var sel = s.x ? (S.f[s.x] || []) : [];
      var series = [];
      if (violin) {
        var all = []; g.names.forEach(function (k) { all = all.concat(g.groups[k]); }); all.sort(function (a, b) { return a - b; });
        var lo = quantile(all, 0.005), hi = quantile(all, 0.995), grid = []; for (var j = 0; j <= 60; j++) grid.push(lo + (hi - lo) * j / 60);
        var dens = g.names.map(function (k) { return kde(sample(g.groups[k].slice().sort(function (a, b) { return a - b; }), 2000), grid); }), dmax = Math.max.apply(null, dens.map(function (d) { return Math.max.apply(null, d); }));
        series.push({type: "custom", silent: true, data: g.names.map(function (_, n) { return n; }), renderItem: function (params, api) {
          var n = api.value(0), w = api.size([1, 0])[0] * 0.42, d = dens[n], pts = [], back = [];
          grid.forEach(function (y, j) { var p = api.coord([n, y]), dx = w * d[j] / (dmax || 1); pts.push([p[0] - dx, p[1]]); back.unshift([p[0] + dx, p[1]]); });
          return {type: "polygon", shape: {points: pts.concat(back)}, style: {fill: PALETTE[n % PALETTE.length] + (sel.length && sel.indexOf(g.names[n]) < 0 ? "22" : "66"), stroke: PALETTE[n % PALETTE.length]}};
        }});
      }
      series.push({type: "boxplot", name: c, boxWidth: violin ? [4, 10] : [8, 60], data: st.map(function (x, n) { return {value: x.box, itemStyle: {color: violin ? "#fff" : PALETTE[0] + "33", borderColor: violin ? "#333" : PALETTE[0], opacity: sel.length && sel.indexOf(g.names[n]) < 0 ? 0.3 : 1}}; }),
        tooltip: {formatter: function (q) { var b = q.data.value || q.data, k = g.names[q.dataIndex]; return esc(k) + " (" + st[q.dataIndex].n + " rows)<br>max " + esc(fmtNum(b[b.length - 1], s.format)) + "<br>q3 " + esc(fmtNum(b[b.length - 2], s.format)) + "<br><b>median " + esc(fmtNum(b[b.length - 3], s.format)) + "</b><br>q1 " + esc(fmtNum(b[b.length - 4], s.format)) + "<br>min " + esc(fmtNum(b[b.length - 5], s.format)); }}});
      if (!violin) series.push({type: "scatter", name: "outliers", symbolSize: 4, itemStyle: {color: PALETTE[1], opacity: 0.6}, data: [].concat.apply([], st.map(function (x, n) { return sample(x.out, 200).map(function (v) { return [n, v]; }); }))});
      echart({tooltip: {trigger: "item"}, grid: {left: 8, right: 12, top: 12, bottom: 8, containLabel: true},
        xAxis: {type: "category", data: g.names, axisLabel: {interval: 0, rotate: g.names.length > 6 ? 30 : 0}}, yAxis: {type: "value", scale: true, axisLabel: {formatter: tipFmt(s)}, splitLine: {lineStyle: {opacity: 0.3}}},
        series: series}, function (q) { var k = g.names[q.dataIndex]; if (s.x && T[s.x] !== "time" && CLICK && k != null && q.seriesType === "boxplot") toggleValue(s.x, k); });
    }
    // ---- time: candlestick, stream graph
    function candlestick(s, idx) {
      var tc = s.x || C.time_column; if (!tc || T[tc] !== "time") return empty("A candlestick needs a time X.");
      var ohlc = s.open && s.high && s.low && s.close;
      if (!ohlc && !s.value) return empty("Pick a Value (or open/high/low/close columns) in this tile's settings (⋯).");
      var b = s.bucket && !DERIVED[s.bucket] ? s.bucket : "day", by = {};
      idx.forEach(function (n) {
        var t = times[tc][n]; if (isNaN(t)) return; var k = floorT(t, b);
        var o = ohlc ? Number(cell(n, s.open)) : Number(cell(n, s.value)), c = ohlc ? Number(cell(n, s.close)) : o, h = ohlc ? Number(cell(n, s.high)) : o, l = ohlc ? Number(cell(n, s.low)) : o;
        if ([o, c, h, l].some(function (x) { return isNaN(x); })) return;
        var e = by[k]; if (!e) e = by[k] = {ot: t, o: o, ct: t, c: c, h: h, l: l};
        if (t < e.ot) { e.ot = t; e.o = o; } if (t >= e.ct) { e.ct = t; e.c = c; } e.h = Math.max(e.h, h); e.l = Math.min(e.l, l);
      });
      var keys = Object.keys(by).map(Number).sort(function (a, c) { return a - c; }); if (!keys.length) return empty("No rows match the filters.");
      var labels = keys.map(function (k) { return fmtT(k, b); });
      last = {head: [tc, "open", "high", "low", "close"], rows: keys.map(function (k, n) { var e = by[k]; return [labels[n], e.o, e.h, e.l, e.c]; })};
      echart({tooltip: {trigger: "axis", axisPointer: {type: "cross"}}, grid: {left: 8, right: 12, top: 12, bottom: 40, containLabel: true},
        xAxis: {type: "category", data: labels, boundaryGap: true}, yAxis: {scale: true, axisLabel: {formatter: tipFmt(s)}, splitLine: {lineStyle: {opacity: 0.3}}},
        dataZoom: [{type: "inside"}, {type: "slider", height: 16, bottom: 6}],
        series: [{type: "candlestick", name: s.value || s.close, data: keys.map(function (k) { var e = by[k]; return [e.o, e.c, e.l, e.h]; }),
          itemStyle: {color: "#1f9d8b", color0: "#e2603f", borderColor: "#1f9d8b", borderColor0: "#e2603f"}}]});
    }
    function stream(s, idx) {
      var tc = s.x || C.time_column; if (!tc || T[tc] !== "time" || !s.group) return empty("A stream graph needs a time X and a Split by column.");
      var r = series({x: tc, bucket: s.bucket && !DERIVED[s.bucket] ? s.bucket : "day", group: s.group, value: s.value, agg: s.agg}, idx);
      if (!r.labels.length) return empty("No rows match the filters.");
      last = {head: [tc].concat(r.series.map(function (x) { return x.name; })), rows: r.labels.map(function (l, n) { return [l].concat(r.series.map(function (x) { return x.values[n]; })); })};
      var data = []; r.series.forEach(function (x) { r.labels.forEach(function (l, n) { data.push([l, x.values[n] || 0, x.name]); }); });
      echart({tooltip: {trigger: "axis", axisPointer: {type: "line"}}, legend: {bottom: 0, type: "scroll", data: r.series.map(function (x) { return x.name; })},
        singleAxis: {type: "time", top: 10, bottom: 50, axisLabel: {hideOverlap: true}}, series: [{type: "themeRiver", data: data, label: {show: false}, emphasis: {focus: "self"}}]},
        function (q) { if (q.data && CLICK) toggleValue(s.group, q.data[2]); });
    }
    // ---- parts of a whole: waterfall, funnel, waffle, marimekko
    function waterfall(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      var agg = aggOf(s), keep = Object.assign({}, s); if (!s.sort && T[s.x] === "text") keep.sort = "desc";
      var r = cats(keep, idx, s.value, agg); if (!r.length) return empty("No rows match the filters.");
      var base = [], up = [], down = [], run = 0;
      r.forEach(function (d) { var v = d.v || 0; if (v >= 0) { base.push(run); up.push(v); down.push(null); } else { base.push(run + v); up.push(null); down.push(-v); } run += v; });
      var labels = r.map(function (d) { return d.k; }).concat(["Total"]); base.push(0); up.push(run >= 0 ? run : null); down.push(run < 0 ? -run : null);
      last = {head: [s.x, "change", "running total"], rows: r.map(function (d, n) { var t = 0; for (var j = 0; j <= n; j++) t += r[j].v || 0; return [d.k, d.v, t]; }).concat([["Total", run, run]])};
      var sel = S.f[s.x] || [], tot = labels.length - 1;
      echart({tooltip: {trigger: "axis", axisPointer: {type: "shadow"}, formatter: function (ps) { var n = ps[0].dataIndex; return esc(labels[n]) + ": <b>" + esc(fmtNum(n === tot ? run : r[n].v, s.format)) + "</b>" + (n < tot ? "<br>running total " + esc(fmtNum(last.rows[n][2], s.format)) : ""); }},
        grid: {left: 8, right: 12, top: 12, bottom: 8, containLabel: true}, xAxis: {type: "category", data: labels, axisLabel: {interval: 0, rotate: labels.length > 8 ? 30 : 0}},
        yAxis: {type: "value", axisLabel: {formatter: tipFmt(s)}, splitLine: {lineStyle: {opacity: 0.3}}},
        series: [{type: "bar", stack: "w", silent: true, itemStyle: {color: "transparent"}, data: base},
                 {type: "bar", stack: "w", name: "increase", data: up.map(function (v, n) { return {value: v, itemStyle: {color: n === tot ? PALETTE[0] : "#1f9d8b", opacity: sel.length && n < tot && sel.indexOf(labels[n]) < 0 ? 0.3 : 1}}; })},
                 {type: "bar", stack: "w", name: "decrease", data: down.map(function (v, n) { return {value: v, itemStyle: {color: n === tot ? PALETTE[0] : "#e2603f", opacity: sel.length && n < tot && sel.indexOf(labels[n]) < 0 ? 0.3 : 1}}; })}]},
        function (q) { if (q.dataIndex < tot && T[s.x] !== "time" && CLICK) toggleValue(s.x, labels[q.dataIndex]); });
    }
    function funnel(s, idx) {
      if (!s.x) return empty("Pick the stage column as X in this tile's settings (⋯).");
      var agg = aggOf(s), r = cats(s, idx, s.value, agg); if (!r.length) return empty("No rows match the filters.");
      var order = listOf(s.columns); if (order.length) r.sort(function (a, b) { var ia = order.indexOf(a.k), ib = order.indexOf(b.k); return (ia < 0 ? 999 : ia) - (ib < 0 ? 999 : ib); });
      var top = r[0].v || 1, sel = S.f[s.x] || [];
      last = {head: [s.x, s.value ? agg + " of " + s.value : agg, "of first stage"], rows: r.map(function (d) { return [d.k, d.v, (d.v || 0) / top]; })};
      echart({tooltip: {trigger: "item", formatter: function (q) { return esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b> (" + esc(fmtNum((q.value || 0) / top, "percent")) + " of " + esc(r[0].k) + ")"; }},
        series: [{type: "funnel", sort: order.length ? "none" : "descending", left: "8%", width: "84%", top: 8, bottom: 8, gap: 2, minSize: "8%",
          label: {position: "inside", formatter: function (q) { return q.name + "  " + fmtNum(q.value, s.format === "percent" ? "percent" : "compact"); }, fontSize: 11},
          data: r.map(function (d) { return {name: d.k, value: d.v, itemStyle: sel.length && sel.indexOf(d.k) < 0 ? {opacity: 0.3} : undefined}; })}]},
        function (q) { if (T[s.x] !== "time" && CLICK) toggleValue(s.x, q.name); });
    }
    function waffle(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      var agg = aggOf(s), r = cats(s, idx, s.value, agg).filter(function (d) { return (d.v || 0) > 0; }); if (!r.length) return empty("No rows match the filters.");
      if (r.length > 9) { var rest = r.slice(8).reduce(function (a, d) { return a + d.v; }, 0); r = r.slice(0, 8).concat([{k: "other", v: rest}]); }
      var tot = r.reduce(function (a, d) { return a + d.v; }, 0), cellsN = r.map(function (d) { return Math.floor(100 * d.v / tot); }), left = 100 - cellsN.reduce(function (a, b) { return a + b; }, 0);
      r.map(function (d, n) { return [n, 100 * d.v / tot - cellsN[n]]; }).sort(function (a, b) { return b[1] - a[1]; }).slice(0, left).forEach(function (p) { cellsN[p[0]]++; });  // largest remainders
      var sq = [], sel = S.f[s.x] || [];
      r.forEach(function (d, n) { for (var j = 0; j < cellsN[n]; j++) sq.push('<i title="' + esc(d.k) + ": " + esc(fmtNum(d.v, s.format)) + '" data-v="' + esc(d.k) + '" style="background:' + PALETTE[n % PALETTE.length] + (sel.length && sel.indexOf(d.k) < 0 ? "40" : "") + '"></i>'); });
      body.innerHTML = '<div class="dwaffle"><div class="dwgrid">' + sq.join("") + '</div><div class="dwleg">' + r.map(function (d, n) { return '<span data-v="' + esc(d.k) + '"><i style="background:' + PALETTE[n % PALETTE.length] + '"></i>' + esc(d.k) + " <b>" + cellsN[n] + "%</b></span>"; }).join("") + "</div></div>";
      last = {head: [s.x, s.value ? agg + " of " + s.value : agg, "squares (of 100)"], rows: r.map(function (d, n) { return [d.k, d.v, cellsN[n]]; })};
      if (T[s.x] !== "time" && CLICK) body.querySelectorAll("[data-v]").forEach(function (e) { e.addEventListener("click", function () { if (e.getAttribute("data-v") !== "other") toggleValue(s.x, e.getAttribute("data-v")); }); });
    }
    function marimekko(s, idx) {
      if (!s.x || !s.group) return empty("Pick X (column widths) and Split by (segments) in this tile's settings (⋯).");
      var r = series(Object.assign({}, s, {kind: "bar"}), idx); if (!r.labels.length) return empty("No rows match the filters.");
      var colTot = r.labels.map(function (_, j) { return r.series.reduce(function (a, x) { return a + Math.max(0, x.values[j] || 0); }, 0); }), grand = colTot.reduce(function (a, b) { return a + b; }, 0) || 1;
      var rects = [], x0 = 0;
      r.labels.forEach(function (l, j) {
        var w = colTot[j] / grand, y0 = 0;
        r.series.forEach(function (x, n) { var v = Math.max(0, x.values[j] || 0), h = colTot[j] ? v / colTot[j] : 0; if (h > 0) rects.push([x0, x0 + w, y0, y0 + h, n, j, v]); y0 += h; });
        x0 += w;
      });
      last = {head: [s.x].concat(r.series.map(function (x) { return x.name; })).concat(["total"]), rows: r.labels.map(function (l, j) { return [l].concat(r.series.map(function (x) { return x.values[j]; })).concat([colTot[j]]); })};
      var sel = S.f[s.x] || [];
      echart({tooltip: {formatter: function (q) { var d = q.value; return esc(r.labels[d[5]]) + " · " + esc(r.series[d[4]].name) + ": <b>" + esc(fmtNum(d[6], s.format)) + "</b> (" + esc(fmtNum(d[3] - d[2], "percent")) + " of " + esc(r.labels[d[5]]) + ", which is " + esc(fmtNum(colTot[d[5]] / grand, "percent")) + " of all)"; }},
        legend: {bottom: 0, type: "scroll", data: r.series.map(function (x) { return x.name; })}, grid: {left: 8, right: 12, top: 8, bottom: 34, containLabel: true},
        xAxis: {type: "value", min: 0, max: 1, axisLabel: {formatter: function (v) { return Math.round(v * 100) + "%"; }}}, yAxis: {type: "value", min: 0, max: 1, axisLabel: {formatter: function (v) { return Math.round(v * 100) + "%"; }}},
        series: r.series.map(function (x, n) { return {type: "custom", name: x.name, itemStyle: {color: PALETTE[n % PALETTE.length]}, encode: {x: [0, 1], y: [2, 3], tooltip: 6},
          data: rects.filter(function (q) { return q[4] === n; }),
          renderItem: function (params, api) {
            var a = api.coord([api.value(0), api.value(3)]), b = api.coord([api.value(1), api.value(2)]), j = api.value(5), w = b[0] - a[0], h = b[1] - a[1];
            var lab = w > 40 && h > 14 ? (api.value(2) === 0 || h > 26 ? r.labels[j] + "" : "") : "";
            return {type: "rect", shape: {x: a[0] + 1, y: a[1] + 1, width: Math.max(0, w - 2), height: Math.max(0, h - 2)},
                    style: {fill: PALETTE[n % PALETTE.length], opacity: sel.length && sel.indexOf(String(r.keys[j])) < 0 ? 0.3 : 0.9, text: n === 0 ? lab : "", textFill: wordsOn(PALETTE[n % PALETTE.length]), fontSize: 10}};
          }}; })},
        function (q) { var j = q.value && q.value[5]; if (j != null && T[s.x] !== "time" && CLICK) toggleValue(s.x, String(r.keys[j])); });
    }
    // ---- relations: parallel coordinates, arc diagram, org chart
    function parallel(s, idx) {
      var cols = listOf(s.columns); if (cols.length < 2) return empty("Add two or more columns under Axes in this tile's settings (⋯).");
      var rows = sample(idx, Number(s.limit) || 1500), cats0 = {};
      cols.forEach(function (c) { if (T[c] !== "number") { var seen = {}; rows.forEach(function (n) { seen[key(cell(n, c))] = 1; }); cats0[c] = Object.keys(seen).sort(); } });
      var names = [], groups = {};
      rows.forEach(function (n) { var g = s.group ? key(cell(n, s.group)) : "rows"; if (!groups[g]) { groups[g] = []; names.push(g); } groups[g].push(cols.map(function (c) { return T[c] === "number" ? cell(n, c) : key(cell(n, c)); })); });
      last = {head: cols.concat(s.group ? [s.group] : []), rows: [].concat.apply([], names.map(function (g) { return groups[g].map(function (r) { return r.concat(s.group ? [g] : []); }); }))};
      echart({tooltip: {}, legend: {bottom: 0, type: "scroll", show: names.length > 1}, parallel: {left: 40, right: 60, top: 26, bottom: names.length > 1 ? 40 : 16},
        parallelAxis: cols.map(function (c, d) { return cats0[c] ? {dim: d, name: c, type: "category", data: cats0[c]} : {dim: d, name: c, scale: true, axisLabel: {formatter: function (v) { return fmtNum(v, "compact"); }}}; }),
        series: names.slice(0, 12).map(function (g, n) { return {type: "parallel", name: g, data: groups[g], lineStyle: {width: 1, opacity: rows.length > 500 ? 0.15 : 0.4, color: PALETTE[n % PALETTE.length]}, smooth: true}; })});
    }
    function arc(s, idx) {
      if (!s.source || !s.target) return empty("Pick Source and Target columns in this tile's settings (⋯).");
      var agg = aggOf(s), edges = {};
      idx.forEach(function (n) { var a = key(cell(n, s.source)), b = key(cell(n, s.target)); if (a === b) return; add(edges[a + "\u0001" + b] = edges[a + "\u0001" + b] || acc(), measureOf(s, n, s.source), agg); });
      var list = Object.keys(edges).map(function (k) { var ab = k.split("\u0001"); return {source: ab[0], target: ab[1], value: result(edges[k], agg)}; }).filter(function (e) { return e.value > 0; })
        .sort(function (a, b) { return b.value - a.value; }).slice(0, Number(s.limit) || 300);
      if (!list.length) return empty("No connections match the filters.");
      var w = {}; list.forEach(function (e) { w[e.source] = (w[e.source] || 0) + e.value; w[e.target] = (w[e.target] || 0) + e.value; });
      var names = Object.keys(w).sort(), wmax = Math.max.apply(null, names.map(function (k) { return w[k]; })), emax = list[0].value;
      last = {head: [s.source, s.target, s.value ? agg + " of " + s.value : agg], rows: list.map(function (e) { return [e.source, e.target, e.value]; })};
      echart({tooltip: {formatter: function (q) { return q.dataType === "edge" ? esc(q.data.source) + " → " + esc(q.data.target) + ": <b>" + esc(fmtNum(q.data.value, s.format)) + "</b>" : esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }},
        series: [{type: "graph", layout: "none", top: 20, bottom: 70, left: 30, right: 30, data: names.map(function (k, n) { return {name: k, value: w[k], x: n * 100, y: 0, symbolSize: 6 + 16 * Math.sqrt(w[k] / wmax), itemStyle: {color: PALETTE[n % PALETTE.length]},
            label: {show: true, position: "bottom", rotate: names.length > 8 ? 45 : 0, fontSize: 10, align: names.length > 8 ? "right" : "center"}}; }),
          links: list.map(function (e) { var i = names.indexOf(e.source), j = names.indexOf(e.target); return {source: e.source, target: e.target, value: e.value, lineStyle: {width: 1 + 6 * e.value / emax, curveness: i < j ? 0.6 : -0.6}}; }),
          lineStyle: {color: "source", opacity: 0.45}, emphasis: {focus: "adjacency"}, edgeSymbol: ["none", "arrow"], edgeSymbolSize: 5}]},
        function (q) { if (!CLICK) return; if (q.dataType === "edge") pickAll([[s.source, q.data.source], [s.target, q.data.target]]); else toggleValue(s.source, q.name); });
    }
    function org(s, idx) {
      if (!s.item || !s.parent) return empty("Pick the Item (each box) and its Parent column in this tile's settings (⋯).");
      var nodes = {}, kids = {}, agg = aggOf(s);
      idx.forEach(function (n) { var it = key(cell(n, s.item)), p = cell(n, s.parent); var nd = nodes[it] = nodes[it] || {name: it, a: acc(), parent: null, sub: s.y ? cell(n, s.y) : null}; add(nd.a, measureOf(s, n, s.item), agg); if (p != null && p !== "") nd.parent = String(p); });
      Object.keys(nodes).forEach(function (k) { var p = nodes[k].parent; if (p && nodes[p] && p !== k) (kids[p] = kids[p] || []).push(k); else nodes[k].parent = null; });
      var roots = Object.keys(nodes).filter(function (k) { return !nodes[k].parent; });
      if (!roots.length) return empty("No top of the tree: every row has a parent (a loop?).");
      var seen = {};
      function build(k) { if (seen[k]) return null; seen[k] = 1; var nd = nodes[k]; return {name: k, value: result(nd.a, agg), sub: nd.sub, children: (kids[k] || []).map(build).filter(Boolean)}; }
      var tree = roots.length === 1 ? build(roots[0]) : {name: s.title || "all", children: roots.map(build)};
      last = {head: [s.item, s.parent].concat(s.y ? [s.y] : []), rows: Object.keys(nodes).map(function (k) { return [k, nodes[k].parent].concat(s.y ? [nodes[k].sub] : []); })};
      var dark = isDark();
      echart({tooltip: {formatter: function (q) { return esc(q.name) + (q.data.sub ? "<br>" + esc(q.data.sub) : "") + (s.value ? "<br>" + esc(fmtNum(q.value, s.format)) : ""); }},
        series: [{type: "tree", data: [tree], orient: "TB", top: 30, bottom: 50, left: 20, right: 20, roam: true, initialTreeDepth: 3, expandAndCollapse: true, edgeShape: "polyline",
          symbol: "rect", symbolSize: [96, 32], itemStyle: {color: dark ? "#1f2937" : "#fff", borderColor: PALETTE[0], borderWidth: 1.5},
          label: {position: "inside", fontSize: 10, color: dark ? "#f3f4f6" : "#111827", formatter: function (q) { return q.name + (q.data.sub ? "\n" + q.data.sub : ""); }, overflow: "truncate", width: 90},
          leaves: {label: {position: "inside"}}, lineStyle: {color: "#9ca3af", width: 1}}]});
    }

    // ---- maps: points, clustered points, heat, shaded regions (choropleth)
    function drawMap(s, idx) {
      var style = mapStyle(s), my = drawId;
      if (style !== "choropleth" && style !== "flows" && (!s.lat || !s.lon)) return empty("Map tiles need lat and lon columns (or region for shaded regions).");
      var ready = style === "heat" ? heatLib() : style === "cluster" ? clusterLib() : mapLib();
      ready.then(function () {
        if (my !== drawId) return;
        var L = window.L;
        if (!map) { body.innerHTML = ""; var d = el("div", "dmap"); body.appendChild(d); map = L.map(d, {scrollWheelZoom: false}); L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {maxZoom: 18, attribution: "&copy; OpenStreetMap"}).addTo(map); }
        map.invalidateSize();  // the tile may have been on a hidden tab
        if (layer) { layer.remove(); layer = null; }
        mapExtras.forEach(function (x) { x.remove(); }); mapExtras = [];
        if (style === "choropleth") return choropleth(s, idx, L, my);
        var colors = {}, nc = 0, rows = [], pts = [], wmax = 0;
        var popupCols = listOf(s.columns), agg = aggOf(s);
        var group = style === "cluster" ? L.markerClusterGroup({showCoverageOnHover: false}) : L.featureGroup();
        var sizeMax = 0; if (s.size) idx.forEach(function (n) { var z = Math.abs(Number(cell(n, s.size))); if (!isNaN(z) && z > sizeMax) sizeMax = z; });
        if (style === "flows") return flows(s, idx, L);
        idx.slice(0, Number(s.limit) || (style === "points" ? 5000 : 50000)).forEach(function (n) {
          var la = Number(cell(n, s.lat)), lo = Number(cell(n, s.lon)); if (cell(n, s.lat) == null || isNaN(la) || isNaN(lo)) return;
          var g = s.group ? key(cell(n, s.group)) : "";
          rows.push([la, lo].concat(s.group ? [g] : []));
          if (style === "heat") { var wv = s.value ? Number(cell(n, s.value)) : 1; if (!isNaN(wv)) { pts.push([la, lo, wv]); wmax = Math.max(wmax, wv); } return; }
          var c = s.group ? (colors[g] = colors[g] || PALETTE[nc++ % PALETTE.length]) : PALETTE[0];
          var rad = 5;
          if (s.size) { var z = Number(cell(n, s.size)); rad = isNaN(z) ? 2 : 3 + 22 * Math.sqrt(Math.abs(z) / (sizeMax || 1)); }
          var m = L.circleMarker([la, lo], {radius: rad, color: c, fillColor: c, fillOpacity: s.size ? 0.45 : 0.7, weight: 1});
          if (popupCols.length) m.bindPopup(popupCols.map(function (pc) { return "<b>" + esc(pc) + "</b>: " + esc(cell(n, pc) == null ? "" : cell(n, pc)); }).join("<br>"));
          m.addTo(group);
        });
        last = {head: [s.lat, s.lon].concat(s.group ? [s.group] : []), rows: rows};
        if (style === "heat") {
          layer = L.heatLayer(pts, {radius: 22, blur: 18, maxZoom: 10, max: wmax || 1}).addTo(map);
          if (rows.length) map.fitBounds(L.latLngBounds(rows.map(function (r) { return [r[0], r[1]]; })).pad(0.1), {maxZoom: 10}); else map.setView([20, 0], 2);
          return;
        }
        layer = group.addTo(map);
        if (rows.length) map.fitBounds(L.latLngBounds(rows.map(function (r) { return [r[0], r[1]]; })).pad(0.1), {maxZoom: 10}); else map.setView([20, 0], 2);
        if (s.group && nc > 1) {
          var legend = L.control({position: "bottomleft"});
          legend.onAdd = function () { var dv = el("div", "dlegend"); dv.innerHTML = Object.keys(colors).map(function (g) { return '<span><i style="background:' + colors[g] + '"></i>' + esc(g) + "</span>"; }).join(""); return dv; };
          legend.addTo(map); mapExtras.push(legend);
        }
      });
    }
    // connection / flow map: a line from (lat, lon) to (lat2, lon2) per pair, thicker for bigger values
    function flows(s, idx, L) {
      if (!s.lat2 || !s.lon2) return empty("A flow map needs lat2 and lon2 (where each row goes).");
      var agg = aggOf(s), pairs = {};
      idx.forEach(function (n) {
        var p = [s.lat, s.lon, s.lat2, s.lon2].map(function (c) { return Number(cell(n, c)); }); if (p.some(isNaN)) return;
        var k = p.map(function (v) { return v.toFixed(3); }).join(","), e = pairs[k] = pairs[k] || {p: p, a: acc(), label: s.group ? key(cell(n, s.group)) : ""};
        add(e.a, measureOf(s, n, s.lat), agg);
      });
      var list = Object.keys(pairs).map(function (k) { var e = pairs[k]; e.v = result(e.a, agg) || 0; return e; }).sort(function (a, b) { return b.v - a.v; }).slice(0, Number(s.limit) || 500);
      var vmax = list.length ? list[0].v : 1, g = L.featureGroup(), pts = [];
      list.forEach(function (e) {
        var a = [e.p[0], e.p[1]], b = [e.p[2], e.p[3]], mid = [(a[0] + b[0]) / 2 + (b[1] - a[1]) * 0.15, (a[1] + b[1]) / 2 - (b[0] - a[0]) * 0.15], line = [];
        for (var t = 0; t <= 1.0001; t += 0.1) line.push([(1 - t) * (1 - t) * a[0] + 2 * (1 - t) * t * mid[0] + t * t * b[0], (1 - t) * (1 - t) * a[1] + 2 * (1 - t) * t * mid[1] + t * t * b[1]]);
        L.polyline(line, {color: PALETTE[0], weight: 1 + 7 * e.v / (vmax || 1), opacity: 0.55}).bindTooltip((e.label ? esc(e.label) + ": " : "") + "<b>" + esc(fmtNum(e.v, s.format)) + "</b>", {sticky: true}).addTo(g);
        L.circleMarker(b, {radius: 3, color: PALETTE[1], fillOpacity: 1, weight: 1}).addTo(g); pts.push(a, b);
      });
      layer = g.addTo(map);
      if (pts.length) map.fitBounds(L.latLngBounds(pts).pad(0.1), {maxZoom: 8}); else map.setView([20, 0], 2);
      last = {head: [s.lat, s.lon, s.lat2, s.lon2, s.value ? agg + " of " + s.value : agg], rows: list.map(function (e) { return e.p.concat([e.v]); })};
    }
    function choropleth(s, idx, L, my) {
      var agg = aggOf(s), byRegion = {}, raw = {};
      idx.forEach(function (n) { var r = cell(n, s.region); if (r == null || r === "") return; var k = String(r).trim().toLowerCase(); raw[k] = String(r); add(byRegion[k] = byRegion[k] || acc(), measureOf(s, n, s.region), agg); });
      geojson(s.geojson || "world").then(function (gj) {
        if (my !== drawId || !map) return;
        var vals = {}, lo = Infinity, hi = -Infinity;
        Object.keys(byRegion).forEach(function (k) { var v = result(byRegion[k], agg); vals[k] = v; if (v != null) { lo = Math.min(lo, v); hi = Math.max(hi, v); } });
        // a feature matches a region by geo_key, or by any of its short text properties (name, ISO codes...)
        var matched = {};
        var regionOf = function (f) {
          var pr = f.properties || {}, cands = s.geo_key ? [pr[s.geo_key]] : Object.keys(pr).map(function (k) { return pr[k]; }).concat([f.id]);
          for (var n = 0; n < cands.length; n++) { var c = cands[n]; if (c == null || typeof c === "object") continue; var k = String(c).trim().toLowerCase(); if (vals[k] !== undefined) { matched[k] = 1; return k; } }
          return null;
        };
        var sel = S.f[s.region] || [], lower = sel.map(function (v) { return v.toLowerCase(); });
        var nameOf = function (f) { var pr = f.properties || {}; return pr.name || pr.NAME || pr.ADMIN || pr.NAME_LONG || f.id || ""; };
        layer = L.geoJSON(gj, {
          style: function (f) {
            var k = regionOf(f), v = k ? vals[k] : null, t = hi > lo ? (v - lo) / (hi - lo) : 1, on = !lower.length || (k && lower.indexOf(k) >= 0);
            return {weight: k && lower.indexOf(k) >= 0 ? 2.5 : 0.6, color: k && lower.indexOf(k) >= 0 ? "#111" : "#888", fillOpacity: v == null ? 0.05 : on ? 0.8 : 0.25, fillColor: v == null ? "#999" : shade(t)};
          },
          onEachFeature: function (f, lyr) {
            var k = regionOf(f);
            lyr.bindTooltip(esc(nameOf(f)) + (k ? ": <b>" + esc(fmtNum(vals[k], s.format)) + "</b>" : ": no data"), {sticky: true});
            if (k) lyr.on("click", function () { if (CLICK) toggleValue(s.region, raw[k]); });
          }
        }).addTo(map);
        var hit = L.featureGroup(); layer.eachLayer(function (l) { if (regionOf(l.feature)) hit.addLayer(L.geoJSON(l.feature)); });
        if (hit.getLayers().length) map.fitBounds(hit.getBounds().pad(0.05), {maxZoom: 6}); else map.fitBounds(layer.getBounds());
        var missing = Object.keys(vals).filter(function (k) { return !matched[k]; });
        last = {head: [s.region, s.value ? agg + " of " + s.value : agg, "on_map"], rows: Object.keys(vals).map(function (k) { return [raw[k], vals[k], matched[k] ? "yes" : "no"]; })};
        var legend = L.control({position: "bottomleft"});
        legend.onAdd = function () {
          var dv = el("div", "dlegend");
          dv.innerHTML = (lo !== Infinity ? '<span>' + esc(fmtNum(lo, s.format)) + '</span><b class="dgrad"></b><span>' + esc(fmtNum(hi, s.format)) + "</span>" : "") +
            (missing.length ? '<div class="dmiss">Not on the map: ' + esc(missing.slice(0, 6).map(function (k) { return raw[k]; }).join(", ") + (missing.length > 6 ? " +" + (missing.length - 6) : "")) + "</div>" : "");
          return dv;
        };
        legend.addTo(map); mapExtras.push(legend);
      }).catch(function (e) { if (my === drawId) empty("Couldn't load the region shapes (" + e.message + ")."); });
    }
    // the edit bar: drag handle, title, width, height, tab, move, remove (edit mode only)
    function drawEdbar() {
      if (!edbar) return;
      edbar.hidden = !S.edit; if (!S.edit) { edbar.innerHTML = ""; return; }
      if (edbar.childNodes.length) return;
      var t = bake(i), mk = function (tag, cls, text) { var e = el(tag, cls, text); edbar.appendChild(e); return e; };
      var h = mk("span", "dhandle", "⠿"); h.title = "Drag to reorder";
      h.addEventListener("pointerdown", function (e) {  // pointer events, so it works with a mouse, a pen or a finger
        e.preventDefault(); box.classList.add("ddragging");
        var over = null;
        var move = function (ev) {
          var t = document.elementFromPoint(ev.clientX, ev.clientY), b = t && t.closest ? t.closest(".dtile") : null;
          if (over && over !== b) over.classList.remove("ddropto");
          over = b && b !== box ? b : null; if (over) over.classList.add("ddropto");
        };
        var up = function () {
          document.removeEventListener("pointermove", move); document.removeEventListener("pointerup", up); box.classList.remove("ddragging");
          if (!over) return; over.classList.remove("ddropto");
          var to = -1; tiles.forEach(function (t, n) { if (t.box === over) to = n; }); if (to >= 0) moveTile(i, to);
        };
        document.addEventListener("pointermove", move); document.addEventListener("pointerup", up);
      });
      var ti = mk("input"); ti.value = t.title || ""; ti.setAttribute("aria-label", "Tile title");
      ti.addEventListener("change", function () { editTile(i, {title: ti.value}); });
      var pick = function (label, k, opts, cur) {
        var s = el("select"); s.setAttribute("aria-label", label); s.title = label;
        opts.forEach(function (o) { var op = el("option", null, o[1]); op.value = o[0]; if (String(cur) === o[0]) op.selected = true; s.appendChild(op); });
        s.addEventListener("change", function () { var o = {}; o[k] = k === "width" ? Number(s.value) : s.value || null; editTile(i, o); });
        edbar.appendChild(s);
      };
      pick("Width", "width", [["1", "¼ width"], ["2", "½ width"], ["3", "¾ width"], ["4", "full width"]], t.width || 2);
      pick("Height", "height", [["", "default height"], ["s", "small"], ["m", "medium"], ["l", "large"]], t.height || "");
      if (TABS.length) pick("Tab", "tab", [["", "every tab"]].concat(TABS.map(function (x) { return [x, x]; })), t.tab || "");
      var mv = function (label, aria, fn) { var b = mk("button", "dbtn", label); b.type = "button"; b.setAttribute("aria-label", aria); b.addEventListener("click", fn); };
      mv("◀", "Move earlier", function () { moveTile(i, i - 1); }); mv("▶", "Move later", function () { moveTile(i, i + 1); });
      mv("✕", "Remove tile", function () { removeTile(i); });
    }
    function destroy() { teardown(); box.remove(); }
    rebuild();
    return {render: render, rebuild: rebuild, box: box, destroy: destroy, drawEdbar: drawEdbar, openMenu: function () { ctl.hidden = false; }};
  }

  // charts take their text and grid colors from the theme: redraw them when it changes
  var themeEpoch = 0;
  new MutationObserver(function () { themeEpoch++; refresh(); }).observe(document.documentElement, {attributes: true, attributeFilter: ["data-theme"]});
  if (window.matchMedia) window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", function () { themeEpoch++; refresh(); });
  // ---- live mode: rows come from api/dash (a serverless function next to the page that queries the database), refetched when
  // the date range changes and every refresh_seconds. The date range is applied in SQL; every other filter stays in the page.
  var live = {range: null, at: 0, truncated: false, busy: false, started: false};
  function liveFetch(force) {
    var range = (S.from || "") + "~" + (S.to || "");
    if (live.busy || (!force && range === live.range)) return;
    live.busy = true;
    var u = (C.live.endpoint || "api/dash") + "?from=" + encodeURIComponent(S.from || "") + "&to=" + encodeURIComponent(S.to || "");
    fetch(u, {headers: {accept: "application/json"}}).then(function (r) {
      return r.json().catch(function () { return {error: "api/dash returned " + r.status + " (it runs on Vercel or Netlify, not on a plain file host)"}; });
    }).then(function (d) {
      live.busy = false;
      if (d.error) throw new Error(d.error);
      live.range = range; live.at = Date.now(); live.truncated = !!d.truncated;
      setData(d);
      if (!live.started) { live.started = true; start(); } else refresh();
    }).catch(function (e) {
      live.busy = false;
      if (!live.started) { root.insertBefore(el("p", "dempty dliveerr", "Couldn't load live data: " + e.message), root.firstChild); }
      else console.warn("live refresh failed:", e.message);
    });
  }
  // ---- edit mode (dashboard.editable): add, remove, resize, reorder and re-configure tiles. Each change "bakes" the tile menu
  // settings into the tiles list, which goes into the URL (L=); Export YAML writes that list as the dashboard's tiles block.
  function bake(n) {  // tile n as YAML would say it: its settings plus the menu's, without drill steps or empty values
    var t = C.tiles[n], o = S.tiles[n] || {}, s = {title: t.title, kind: t.kind}, k;
    for (k in t) s[k] = t[k];
    for (k in o) if (k !== "drill") s[k] = o[k] === "" ? null : (LISTS[k] ? listOf(o[k]) : o[k]);
    ["width", "top_n", "bins", "limit"].forEach(function (f) { if (s[f] != null && !isNaN(Number(s[f]))) s[f] = Number(s[f]); });
    for (k in s) if (s[k] == null || (Array.isArray(s[k]) && !s[k].length)) delete s[k];
    return s;
  }
  function bakeAll() { return C.tiles.map(function (_, n) { return bake(n); }); }
  function b64(o) { return btoa(unescape(encodeURIComponent(JSON.stringify(o)))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, ""); }
  function commitLayout(list) {
    C.tiles = list.map(cleanTile).filter(Boolean); S.tiles = {}; S.layout = b64(C.tiles);
    rebuildGrid(); refresh();
  }
  function rebuildGrid() {
    closeMenu(); tiles.forEach(function (t) { t.destroy(); }); tiles = [];
    TABS.length = 0; C.tiles.forEach(function (t) { if (t.tab && TABS.indexOf(t.tab) < 0) TABS.push(t.tab); });
    if (TABS.length && !tabBar.parentNode) root.insertBefore(tabBar, C.editable ? editBar : grid);
    if (!TABS.length && tabBar.parentNode) tabBar.remove();
    C.tiles.forEach(function (_, n) { tiles.push(makeTile(n)); });
  }
  function editTile(n, o) { var list = bakeAll(); for (var k in o) { if (o[k] == null) delete list[n][k]; else list[n][k] = o[k]; } commitLayout(list); }
  function moveTile(from, to) { if (to < 0 || to >= C.tiles.length || from === to) return; var list = bakeAll(), t = list.splice(from, 1)[0]; list.splice(to, 0, t); commitLayout(list); }
  function removeTile(n) { var list = bakeAll(); list.splice(n, 1); commitLayout(list); }
  function addTile(t) {
    if (TABS.length && !t.tab) t.tab = activeTab();
    var list = bakeAll(); list.push(t); commitLayout(list);
    var last = tiles[tiles.length - 1]; if (last) { last.openMenu(); last.box.scrollIntoView({behavior: "smooth", block: "center"}); }
  }
  function firstCol(test) { return D.columns.filter(test)[0] || null; }
  function setEditing(on) {
    S.edit = !!on; root.classList.toggle("dedit", S.edit); editBar.hidden = !S.edit;
    if (S.edit && !editBar.childNodes.length) {
      editBar.appendChild(el("span", null, "Editing: drag ⠿ to reorder, size and remove from each tile's bar, configure with ⋯."));
      var btn = function (label, fn, cls) { var b = el("button", "dbtn" + (cls ? " " + cls : ""), label); b.type = "button"; b.addEventListener("click", fn); editBar.appendChild(b); return b; };
      btn("+ Chart", function () { var x = firstCol(function (c) { return T[c] === "text"; }) || D.columns[0]; addTile({title: "New chart", kind: "bar", x: x, width: 2}); });
      btn("+ Number", function () { addTile({title: "New number", kind: "number", width: 1}); });
      btn("+ Text", function () { addTile({title: "Notes", kind: "text", text: "Write **markdown** here.", width: 2}); });
      btn("Export YAML", exportYaml);
      if (S.layout) btn("Discard edits", function () { S.layout = ""; S.tiles = {}; save(); location.reload(); });
    }
    if (!S.edit) editBar.innerHTML = "";
    save(); tiles.forEach(function (t) { t.drawEdbar(); });
  }
  // ---- Export YAML: the tiles block, ready to paste under dashboard: in the component's YAML
  function yScalar(v) {
    if (v === null || v === undefined) return "null";
    if (typeof v === "number" || typeof v === "boolean") return String(v);
    var s = String(v);
    return /^[A-Za-z_][\w .\/()-]*$/.test(s) && !/^(true|false|yes|no|on|off|null|y|n)$/i.test(s) && !/\s$/.test(s) ? s : JSON.stringify(s);
  }
  function yFlow(v) {
    if (Array.isArray(v)) return "[" + v.map(yFlow).join(", ") + "]";
    if (v && typeof v === "object") return "{" + Object.keys(v).map(function (k) { return yScalar(k) + ": " + yFlow(v[k]); }).join(", ") + "}";
    return yScalar(v);
  }
  function tilesYaml(list) {
    var out = ["tiles:"], dflt = C.tile_defaults || {};
    list.forEach(function (t) {
      var first = true;
      Object.keys(t).forEach(function (k) {
        var v = t[k]; if (v == null || v === "" || (k !== "kind" && dflt[k] === v)) return;
        var pre = first ? "  - " : "    "; first = false;
        if (typeof v === "string" && v.indexOf("\n") >= 0) out.push(pre + k + ": |-\n" + v.replace(/\s+$/, "").split("\n").map(function (l) { return "      " + l; }).join("\n"));
        else if (Array.isArray(v) && v.some(function (x) { return x && typeof x === "object"; })) { out.push(pre + k + ":"); v.forEach(function (x) { out.push("      - " + yFlow(x)); }); }
        else out.push(pre + k + ": " + yFlow(v));
      });
      if (first) out.push("  - {}");
    });
    return out.join("\n") + "\n";
  }
  function exportYaml() {
    closeModal();
    var yaml = tilesYaml(bakeAll());
    modal = el("div", "dmodal"); modal.setAttribute("role", "dialog"); modal.setAttribute("aria-modal", "true");
    var card = el("div", "dmcard"), head = el("div", "dmhead"), ta = el("textarea", "dyaml"), note = el("span", "dcount", "");
    head.appendChild(el("h3", null, "Export YAML: paste under dashboard: in the component's YAML"));
    var copy = el("button", "dbtn", "Copy"), x = el("button", "dbtn", "Close"); copy.type = x.type = "button";
    head.appendChild(note); head.appendChild(copy); head.appendChild(x);
    ta.value = yaml; ta.readOnly = true; ta.setAttribute("aria-label", "Tiles YAML");
    var doCopy = function () {
      var done = function () { note.textContent = "Copied"; }, fallback = function () { ta.select(); try { document.execCommand("copy"); done(); } catch (e) { note.textContent = "Select and copy"; } };
      if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(yaml).then(done, fallback); else fallback();
    };
    copy.addEventListener("click", doCopy); x.addEventListener("click", closeModal);
    var bodyEl = el("div", "dmbody"); bodyEl.appendChild(ta);
    card.appendChild(head); card.appendChild(bodyEl); modal.appendChild(card);
    modal.addEventListener("click", function (e) { if (e.target === modal) closeModal(); });
    document.body.appendChild(modal); doCopy();
  }
  function refresh() {
    if (C.live && live.started) liveFetch(false);
    save();
    filterUi.forEach(function (f) { f(); });
    drawChips();
    if (TABS.length) drawTabs();
    var tab = activeTab();
    tiles.forEach(function (t, n) { var show = !C.tiles[n].tab || C.tiles[n].tab === tab; t.box.hidden = !show; if (show) t.render(); });
  }
  function start() {
    buildFilters();
    C.tiles.forEach(function (_, i) { tiles.push(makeTile(i)); });
    if (S.edit) setEditing(true);
    refresh();
  }
  if (!C.live) start();
  else {
    liveFetch(true);
    if (C.live.refresh_seconds) setInterval(function () { if (!document.hidden && live.started) liveFetch(true); }, C.live.refresh_seconds * 1000);
  }
  window.addEventListener("popstate", function () { location.reload(); });
})();
"""


CHART_HELPERS_JS = r"""// field paths: "created_at", "user.login", "labels.name" (an array of objects gives each value)
function fieldValues(r, path) {
  if (r && typeof r === "object" && !Array.isArray(r) && Object.prototype.hasOwnProperty.call(r, path)) {
    const v = r[path];  // a flat "job.name" key, as in the trimmed records the page gets
    return (Array.isArray(v) ? v : [v]).filter((x) => x !== undefined && x !== null && x !== "");
  }
  let vals = [r];
  for (const k of String(path).split(".")) {
    vals = vals.flatMap((v) => (v == null ? [] : Array.isArray(v) ? v.map((x) => x && x[k]) : [v[k]]));
  }
  return vals.flatMap((v) => (Array.isArray(v) ? v : [v])).filter((v) => v !== undefined && v !== null && v !== "");
}
function fieldValue(r, path) { const v = fieldValues(r, path); return v.length ? v[0] : undefined; }
function floorBucket(d, bucket) {
  const t = new Date(typeof d === "number" && d < 1e12 ? d * 1000 : d);
  if (isNaN(t)) return null;
  t.setUTCMinutes(0, 0, 0);
  if (bucket !== "hour") t.setUTCHours(0);
  if (bucket === "week") t.setUTCDate(t.getUTCDate() - ((t.getUTCDay() + 6) % 7));
  if (bucket === "month") t.setUTCDate(1);
  return t;
}
function nextBucket(k, bucket) {
  const t = new Date(k);
  if (bucket === "month") { t.setUTCMonth(t.getUTCMonth() + 1); return t.getTime(); }
  return k + (bucket === "hour" ? 3600e3 : bucket === "week" ? 7 * 86400e3 : 86400e3);
}
function matches(r, where) {
  return Object.entries(where || {}).every(([f, want]) => {
    const got = fieldValues(r, f).map(String);
    return Array.isArray(want) ? want.map(String).some((w) => got.includes(w)) : got.includes(String(want));
  });
}
const amount = (r, valueField) => (valueField ? Number(fieldValue(r, valueField)) || 0 : 1);
function bucketRecords(records, timeField, groupField, bucket, valueField, where, from, to) {
  bucket = bucket || "day";
  const counts = new Map(); let lo = null, hi = null;
  const fromT = from ? new Date(from).getTime() : null, toT = to ? new Date(to).getTime() : null;
  for (const r of records || []) {
    if (!r || !matches(r, where)) continue;
    const raw = fieldValue(r, timeField);
    const at = new Date(typeof raw === "number" && raw < 1e12 ? raw * 1000 : raw).getTime();
    if (isNaN(at) || (fromT !== null && at < fromT) || (toT !== null && at > toT)) continue;
    const t = floorBucket(raw, bucket);
    if (!t) continue;
    const key = t.getTime();
    for (const g of groupField ? (fieldValues(r, groupField).length ? fieldValues(r, groupField) : ["unknown"]) : [valueField || "count"]) {
      if (!counts.has(String(g))) counts.set(String(g), new Map());
      const m = counts.get(String(g));
      m.set(key, (m.get(key) || 0) + amount(r, valueField));
    }
    lo = lo === null ? key : Math.min(lo, key); hi = hi === null ? key : Math.max(hi, key);
  }
  if (lo === null) return { labels: [], series: [] };
  if (fromT !== null) lo = Math.min(lo, floorBucket(fromT, bucket).getTime());  // show the whole asked-for range,
  if (toT !== null && toT <= Date.now()) hi = Math.max(hi, floorBucket(toT, bucket).getTime());  // empty periods as 0
  const keys = []; for (let k = lo; k <= hi && keys.length < 500; k = nextBucket(k, bucket)) keys.push(k);
  const fmt = (k) => new Date(k).toISOString().slice(0, bucket === "hour" ? 13 : bucket === "month" ? 7 : 10).replace("T", " ") + (bucket === "hour" ? ":00" : "");
  let series = [...counts.entries()].map(([name, m]) => ({ name, values: keys.map((k) => m.get(k) || 0) }));
  series.sort((a, b) => b.values.reduce((x, y) => x + y, 0) - a.values.reduce((x, y) => x + y, 0));
  if (series.length > 12) {  // keep the 11 biggest groups, fold the rest into "other"
    const other = { name: "other", values: keys.map((_, i) => series.slice(11).reduce((x, s) => x + s.values[i], 0)) };
    series = series.slice(0, 11).concat([other]);
  }
  return { labels: keys.map(fmt), series };
}
function categoryCounts(records, categoryField, groupField, valueField, where, limit) {
  const cats = new Map(), groups = new Set();
  for (const r of records || []) {
    if (!r || !matches(r, where)) continue;
    const cs = fieldValues(r, categoryField); if (!cs.length) cs.push("unknown");
    const gs = groupField ? (fieldValues(r, groupField).length ? fieldValues(r, groupField) : ["unknown"]) : [valueField || "count"];
    for (const c of cs) for (const g of gs) {
      if (!cats.has(String(c))) cats.set(String(c), new Map());
      cats.get(String(c)).set(String(g), (cats.get(String(c)).get(String(g)) || 0) + amount(r, valueField));
      groups.add(String(g));
    }
  }
  const total = (m) => [...m.values()].reduce((x, y) => x + y, 0);
  const labels = [...cats.keys()].sort((a, b) => total(cats.get(b)) - total(cats.get(a))).slice(0, limit || 25);
  return { labels, series: [...groups].map((g) => ({ name: g, values: labels.map((c) => cats.get(c).get(g) || 0) })) };
}

// ---- what the page gets with a chart: the charted records, trimmed to the fields worth regrouping by
const MAX_CHART_DATA_BYTES = 150000;
function fieldStats(records) {
  const stats = new Map();
  const note = (p, v) => {
    if (v === null || v === undefined || v === "" || typeof v === "object") return;
    let s = stats.get(p); if (!s) stats.set(p, (s = { values: new Set(), n: 0, time: 0, num: 0, long: 0 }));
    s.n++; if (s.values.size <= 200) s.values.add(String(v));
    if (typeof v === "number") s.num++;
    if (typeof v === "string" && v.length > 80) s.long++;
    if ((typeof v === "string" && /^\d{4}-\d\d-\d\d/.test(v)) || (typeof v === "number" && v > 1e8 && /time|date|_at$|At$/.test(p))) s.time++;
  };
  for (const r of records.slice(0, 300)) for (const [k, v] of Object.entries(r)) {
    if (Array.isArray(v)) v.slice(0, 20).forEach((x) => (x && typeof x === "object" ? Object.entries(x).forEach(([k2, v2]) => note(`${k}.${k2}`, v2)) : note(k, x)));
    else if (v && typeof v === "object") Object.entries(v).forEach(([k2, v2]) => note(`${k}.${k2}`, v2));
    else note(k, v);
  }
  return stats;
}
function chartData(records, view) {
  if (!records.length || records.length > 20000) return null;
  const stats = fieldStats(records), seen = Math.min(records.length, 300);
  const time = [], category = [], number = [];
  for (const [p, s] of stats) {
    if (s.time >= s.n * 0.8) time.push(p);
    else if (s.num >= s.n * 0.8) { if (!/(^|[._])(id|number|[a-z]*_id|[a-z]*Id)$/.test(p) && s.values.size > 1) number.push(p); }
    else if (!s.long && s.values.size >= 2 && s.values.size <= 200 && s.n >= seen * 0.1) category.push(p);  // many values fold into "other"
  }
  const used = [view.x, view.group, view.value].filter(Boolean);
  const pick = (list, n) => used.filter((f) => list.includes(f)).concat(list.filter((f) => !used.includes(f))).slice(0, n);
  let fields = { time: pick(time, 4), category: pick(category, 10), number: pick(number, 4) };
  for (const f of used) if (![...fields.time, ...fields.category, ...fields.number].includes(f)) (view.x_time && f === view.x ? fields.time : fields.category).push(f);
  for (let attempt = 0; attempt < 4; attempt++) {
    const keys = [...fields.time, ...fields.category, ...fields.number];
    const slim = records.map((r) => { const o = {}; for (const k of keys) { const v = fieldValues(r, k); if (v.length) o[k] = v.length > 1 ? v : v[0]; } return o; });
    const data = { records: slim, fields, view };
    if (JSON.stringify(data).length <= MAX_CHART_DATA_BYTES) return data;
    const keep = (list, n) => list.filter((f) => used.includes(f)).concat(list.filter((f) => !used.includes(f)).slice(0, n));
    fields = { time: keep(fields.time, 1 - Math.min(attempt, 1)), category: keep(fields.category, [5, 2, 0, 0][attempt]), number: keep(fields.number, [2, 0, 0, 0][attempt]) };
  }
  return null;
}
"""


DIRECT_AGENT_JS = r"""// api/_agent.js -- written by the static_site component (chat backend direct, with agent tools). Claude's tool loop:
// more pgvector knowledge bases, the bundled skill's reference files, read-only Dagster+ MCP tools, and charts the page draws.
const { CFG, tableName, db, newReceiptId } = require("./_kb.js");

// ---- personal notes (CFG.remember_table): only for a signed-in person, saved under their verified email
const REMEMBER_MAX_CHARS = 2000;
let notesReady = null;
function notesTable() { return tableName(CFG.remember_table); }
function ensureNotes() {
  if (!notesReady) notesReady = db().query(`CREATE TABLE IF NOT EXISTS ${notesTable()} (id VARCHAR(64) PRIMARY KEY, ` +
    "owner VARCHAR(320) NOT NULL, note TEXT NOT NULL, created_at VARCHAR(40) NOT NULL, run_id VARCHAR(64))").catch((e) => { notesReady = null; throw e; });
  return notesReady;
}
async function remember(user, note) {
  const text = String(note || "").trim();
  if (!text) return { error: true, text: "Nothing to remember: the note is empty." };
  if (text.length > REMEMBER_MAX_CHARS) return { error: true, text: `Keep a note under ${REMEMBER_MAX_CHARS} characters.` };
  await ensureNotes();
  const id = newReceiptId().toLowerCase();
  await db().query(`INSERT INTO ${notesTable()} (id, owner, note, created_at, run_id) VALUES ($1, $2, $3, $4, NULL)`,
    [id, user, text, new Date().toISOString().slice(0, 19) + "+00:00"]);
  return { text: JSON.stringify({ saved: true, note_id: id, owner: user, visible: "only to them, in search after the next ingestion run" }) };
}
async function forget(user, noteId) {
  await ensureNotes();
  const r = await db().query(`DELETE FROM ${notesTable()} WHERE id = $1 AND owner = $2`, [String(noteId || ""), user]);
  return { text: JSON.stringify({ deleted: r.rowCount > 0, note_id: noteId }) };
}

const MAX_RESULT_CHARS = 20000;
const clip = (t) => (t.length > MAX_RESULT_CHARS ? t.slice(0, MAX_RESULT_CHARS) + "\n…(truncated)" : t);

let SKILL = null;
function skill() {
  if (!SKILL && CFG.skill) SKILL = require("./_skill.json");
  return SKILL;
}

// ---- Dagster+ MCP (read-only), connected once per warm function instance
const READ_PREFIX = /^(list|get|search|describe|find|query|count|fetch|show|read)[_-]/i;
const WRITE_WORDS = /(launch|cancel|terminate|delete|wipe|remove|update|create|set|start|stop|trigger|materiali[sz]e|reexecute|re_execute|backfill|edit|write|pause|resume|enable|disable|add|report)/i;
function globMatch(name, pat) {
  const re = new RegExp("^" + pat.replace(/[.+^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*").replace(/\?/g, ".") + "$");
  return re.test(name);
}
function readOnly(tool, srv) {
  if (!srv.read_only) return true;
  if (WRITE_WORDS.test(tool.name) && !READ_PREFIX.test(tool.name)) return false;
  if (tool.annotations && tool.annotations.readOnlyHint === true) return true;
  return READ_PREFIX.test(tool.name) || (srv.allow || []).some((p) => globMatch(tool.name, p));
}
function expandHeaders(headers) {  // "${ENV_VAR}" -> its value on the host, at request time
  const out = {};
  for (const [k, v] of Object.entries(headers || {})) {
    out[k] = String(v).replace(/\$\{([A-Za-z_][A-Za-z0-9_]*)\}/g, (_, name) => {
      if (!process.env[name]) throw new Error(`${name} is not set on the host`);
      return process.env[name];
    });
  }
  return out;
}
const mcpConns = new Map();  // server name -> {client, byName}, connected once per warm function instance
async function connectMcp(srv) {
  if (mcpConns.has(srv.name)) return mcpConns.get(srv.name);
  const { Client } = await import("@modelcontextprotocol/sdk/client/index.js");
  const { StreamableHTTPClientTransport } = await import("@modelcontextprotocol/sdk/client/streamableHttp.js");
  const transport = new StreamableHTTPClientTransport(new URL(srv.url), { requestInit: { headers: expandHeaders(srv.headers) } });
  const client = new Client({ name: "static-site-chat", version: "1.0.0" });
  await client.connect(transport);
  const { tools } = await client.listTools();
  const exposed = tools.filter((t) => readOnly(t, srv));
  const conn = { client, byName: new Map(exposed.map((t) => [(srv.name + "__" + t.name.replace(/[^A-Za-z0-9_-]/g, "_")).slice(0, 64), t])) };
  mcpConns.set(srv.name, conn);
  return conn;
}

// ---- charts: records -> zero-filled buckets, the same idea as report_tools_server's make_chart
/*CHART_HELPERS*/
// ---- tool results kept in this request (r1, r2 ...), so charts read data without it passing through the model
function parseRecords(text) {
  const docs = [];
  try { docs.push(JSON.parse(text)); } catch (e) {
    for (const part of String(text).split(/\n(?=[\[{])/)) { try { docs.push(JSON.parse(part)); } catch (e2) { /* not JSON */ } }
  }
  let best = null;
  const visit = (v, depth) => {
    if (Array.isArray(v)) {
      if (v.length && v.every((x) => x && typeof x === "object" && !Array.isArray(x)) && (!best || v.length > best.length)) best = v;
      if (depth < 4) v.slice(0, 3).forEach((x) => visit(x, depth + 1));
    } else if (v && typeof v === "object" && depth < 4) Object.values(v).forEach((x) => visit(x, depth + 1));
  };
  docs.forEach((d) => visit(d, 0));
  if (!best && docs.length === 1 && docs[0] && typeof docs[0] === "object" && !Array.isArray(docs[0])) best = [docs[0]];
  return { records: best || [], docs };
}
function fieldList(records) {
  const seen = new Map();
  for (const r of records.slice(0, 50)) for (const [k, v] of Object.entries(r)) {
    if (seen.has(k)) continue;
    seen.set(k, v && typeof v === "object" && !Array.isArray(v) ? `${k}{${Object.keys(v).slice(0, 6).join(",")}}` : k);
  }
  return [...seen.values()].slice(0, 40).join(", ");
}
function recordKey(r) { const k = r.id ?? r.node_id ?? r.runId ?? r.run_id ?? r.number ?? r.key; return k === undefined ? null : String(k); }
function findCursor(docs) {
  // explicit next-cursor keys first; a plain "cursor" (what Dagster's GraphQL returns) only as a fallback
  for (const pattern of [/^(next_?cursor|end_?cursor|next_?page_?token|after)$/i, /^cursor$/i]) {
    let found = null;
    const visit = (v, depth) => {
      if (!v || typeof v !== "object" || depth > 4 || found !== null) return;
      for (const [k, x] of Object.entries(v)) {
        if (pattern.test(k) && (typeof x === "string" || typeof x === "number") && x !== "") { found = x; return; }
      }
      Object.values(v).forEach((x) => visit(x, depth + 1));
    };
    docs.forEach((d) => visit(d, 0));
    if (found !== null) return found;
  }
  return null;
}

function toolDefs(mcpTools, user) {
  const defs = [];
  if (CFG.remember_table && user) {
    defs.push({ name: "remember", description: "Save a note for the person asking, when they ask you to remember something (a preference, " +
      "a fact about their work). It's saved under their signed-in identity; only they will find it, after the next ingestion run. " +
      "Returns a note_id.", input_schema: { type: "object", properties: { note: { type: "string", description: "The note, in their words." } }, required: ["note"] } });
    defs.push({ name: "forget", description: "Delete one of the asker's own notes by the note_id remember returned.",
      input_schema: { type: "object", properties: { note_id: { type: "string" } }, required: ["note_id"] } });
  }
  for (const kb of CFG.knowledge_bases) {
    defs.push({ name: `search_${kb.name}`, description: `Search the ${kb.name} knowledge base: ${kb.description}`,
      input_schema: { type: "object", properties: { query: { type: "string", description: "What to look for." } }, required: ["query"] } });
  }
  if (CFG.skill) {
    const s = skill();
    defs.push({ name: "read_skill_file", description: `Read a reference file of the ${s.name} guide (its SKILL.md is in your instructions). Files: ` +
      Object.keys(s.files).join(", ").slice(0, 6000),
      input_schema: { type: "object", properties: { path: { type: "string", description: "A path from the list, e.g. references/assets/INDEX.md" } }, required: ["path"] } });
  }
  if (CFG.charts) {
    defs.push({ name: "make_chart", description: "Draw a chart under the answer from ANY tool's data. Best: results (the r1, r2 ... " +
      "handles shown at the top of tool results; several pages are merged and de-duplicated) + time_field and bucket to count " +
      "(or sum value_field) per hour/day/week/month with empty periods as 0, or + category_field to count per category " +
      "(e.g. failures by job). group_field splits into series; where filters ({state: \"closed\"}). Field paths can be nested " +
      "(user.login, labels.name). Or give labels + series you computed (e.g. from several search total_counts).",
      input_schema: { type: "object", properties: {
        kind: { type: "string", enum: ["line", "bar", "area", "pie"] }, title: { type: "string" },
        x_label: { type: "string" }, y_label: { type: "string" },
        results: { type: "array", items: { type: "string" }, description: "Tool result handles, e.g. [\"r2\", \"r3\"]." },
        time_field: { type: "string" }, bucket: { type: "string", enum: ["hour", "day", "week", "month"] },
        category_field: { type: "string" }, group_field: { type: "string" }, value_field: { type: "string" },
        where: { type: "object", description: "Keep records whose field equals this value (or one of a list)." },
        from: { type: "string", description: "With time_field: drop records before this ISO date. Set it whenever the question names a period: list filters like GitHub's since often mean updated-since, not created-since." },
        to: { type: "string", description: "With time_field: drop records after this ISO date." },
        labels: { type: "array", items: { type: "string" } },
        series: { type: "array", items: { type: "object", properties: { name: { type: "string" }, values: { type: "array", items: { type: "number" } } }, required: ["name", "values"] } },
        records: { type: "array", items: { type: "object" }, description: "Only for a few records you typed yourself; prefer results." } },
        required: ["kind", "title"] } });
  }
  if (mcpTools.size) {
    defs.push({ name: "collect_pages", description: "Call one of the live tools page after page and keep every page as ONE result " +
      "handle, for charts or counts over many records (\"issues over the last 6 months\", \"failed runs this month\"). Pages are " +
      "numbered (page_param, default page) or, if the tool returns a next cursor, followed by cursor (cursor_param). Stops at an " +
      "empty page, a repeat, or max_pages. Ask for the biggest page size the tool allows (e.g. perPage: 100) and filter in the " +
      "arguments (dates, state) so fewer pages are needed. The records stay on the server (you see a count, the " +
      "field names and the first record), so don't narrow the fields returned: the page lets people regroup the chart by any field.",
      input_schema: { type: "object", properties: {
        tool: { type: "string", description: "A live tool's name, e.g. github__list_issues." },
        arguments: { type: "object" }, page_param: { type: "string" }, cursor_param: { type: "string" },
        max_pages: { type: "integer", minimum: 1, maximum: 30 } }, required: ["tool"] } });
  }
  for (const [name, { srv, tool: t }] of mcpTools) {
    defs.push({ name, description: (`${srv.label} (live${srv.read_only ? ", read-only" : ""}): ` + (t.description || t.name)).slice(0, 4000),
      input_schema: t.inputSchema && t.inputSchema.type === "object" ? t.inputSchema : { type: "object", properties: {} } });
  }
  return defs;
}

async function run({ claude, embed, retrieve, recordReceipt, passages, question, messages, hits, send, user }) {
  const mcpTools = new Map(), mcpNotes = [];
  await Promise.all((CFG.mcp_servers || []).map(async (srv) => {
    try {
      const conn = await connectMcp(srv);
      for (const [name, tool] of conn.byName) mcpTools.set(name, { srv, tool, conn });
      mcpNotes.push(`- ${srv.name}__ tools (${srv.label}): ${srv.instructions || "live data from " + srv.label}`);
    } catch (e) {
      mcpConns.delete(srv.name);
      mcpNotes.push(`- ${srv.label} is unavailable right now (${String((e && e.message) || e).slice(0, 200)}); say so if asked.`);
    }
  }));
  const tools = toolDefs(mcpTools, user);
  let system = CFG.system_prompt;
  if (CFG.remember_table) system += user
    ? `\n\nThe person asking is signed in as ${user}. When they ask you to remember (or forget) something, use remember (or forget); ` +
      "say it will show up in their searches after the next refresh."
    : "\n\nThe person asking isn't signed in, so you can't save notes for them; if they ask, say they need to sign in.";
  if (CFG.skill) system += `\n\n# ${skill().name} guide\n\n${skill().body}`;
  if (mcpNotes.length) system += "\n\nConnected services:\n" + mcpNotes.sort().join("\n");
  system += `\nToday is ${new Date().toISOString().slice(0, 10)} (UTC).`;
  const convo = messages.slice();
  convo.push({ role: "user", content: `Documentation passages:\n\n${passages(hits)}\n\nQuestion: ${question}` });
  const receipts = [], used = [];
  let model = null;
  const stored = new Map();  // "r1" -> {tool, records}
  const keep = (tool, records) => { const id = "r" + (stored.size + 1); stored.set(id, { tool, records }); return id; };
  const handleLine = (id, records) => `[result ${id}: ${records.length} record(s)` + (records.length ? `; fields: ${fieldList(records)}` : "") + "]\n";
  const callMcp = async (m, args) => {
    const r = await m.conn.client.callTool({ name: m.tool.name, arguments: args });
    const text = (r.content || []).map((c) => (c.type === "text" ? c.text : JSON.stringify(c))).join("\n")
      || JSON.stringify(r.structuredContent || {});
    return { r, text };
  };
  const runTool = async (block) => {
    const name = block.name, input = block.input || {};
    used.push(name);
    if (name.startsWith("search_")) {
      const kb = CFG.knowledge_bases.find((k) => `search_${k.name}` === name);
      if (!kb) return { error: true, text: "unknown knowledge base" };
      send({ type: "tool", label: `Searching ${kb.name}…` });
      const found = await retrieve(await embed(String(input.query || question)), kb.tables.map(tableName));
      if (CFG.receipts && kb.context_name) receipts.push(recordReceipt(question, found, kb.context_name).catch(() => null));
      return { text: passages(found) || "No results." };
    }
    if ((name === "remember" || name === "forget") && CFG.remember_table && user) {
      send({ type: "tool", label: name === "remember" ? "Saving a note…" : "Deleting a note…" });
      return name === "remember" ? remember(user, input.note) : forget(user, input.note_id);
    }
    if (name === "read_skill_file") {
      send({ type: "tool", label: "Reading the expert guide…" });
      const f = skill().files[String(input.path || "").replace(/^\.?\//, "")];
      return f ? { text: f } : { error: true, text: "No such file. Use one of the listed paths." };
    }
    if (name === "collect_pages") {
      const m = mcpTools.get(String(input.tool || ""));
      if (!m) return { error: true, text: `collect_pages: ${input.tool} is not one of the live tools.` };
      const maxPages = Math.min(Math.max(Number(input.max_pages) || 10, 1), 30);
      const pageParam = input.page_param || "page", cursorParam = input.cursor_param || null;
      const all = [], seen = new Set();
      let cursor = null, pages = 0, stop = "max_pages";
      for (let p = 1; p <= maxPages; p++) {
        send({ type: "tool", label: `Collecting from ${m.srv.label}… page ${p}` });
        const args = { ...(input.arguments || {}) };
        if (cursorParam) { if (cursor !== null) args[cursorParam] = cursor; } else args[pageParam] = p;
        const { r, text } = await callMcp(m, args);
        if (r.isError) { if (p === 1) return { error: true, text: clip(text) }; stop = "error on page " + p; break; }
        const { records, docs } = parseRecords(text);
        pages++;
        let fresh = 0;
        for (const rec of records) { const k = recordKey(rec); if (k !== null && seen.has(k)) continue; if (k !== null) seen.add(k); all.push(rec); fresh++; }
        if (!records.length || !fresh) { stop = records.length ? "repeated page" : "empty page"; break; }
        if (cursorParam) { const next = findCursor(docs); if (next === null || next === cursor) { stop = "no next cursor"; break; } cursor = next; }
      }
      const id = keep(m.tool.name, all);
      return { text: handleLine(id, all) + `Collected ${all.length} record(s) from ${pages} page(s) of ${input.tool} (stopped: ${stop}). ` +
                     `Use make_chart with results ["${id}"]` + (all.length ? `. First record: ${clip(JSON.stringify(all[0])).slice(0, 1500)}` : "") };
    }
    if (name === "make_chart") {
      let labels = input.labels || [], series = input.series || [];
      let records = Array.isArray(input.records) ? input.records : null;
      if (Array.isArray(input.results) && input.results.length) {
        const missing = input.results.filter((id) => !stored.has(id));
        if (missing.length) return { error: true, text: `Unknown result handle(s): ${missing.join(", ")}. Known: ${[...stored.keys()].join(", ") || "none"}.` };
        const seen = new Set(); records = [];
        for (const id of input.results) for (const rec of stored.get(id).records) {
          const k = recordKey(rec); if (k !== null && seen.has(k)) continue; if (k !== null) seen.add(k); records.push(rec);
        }
      }
      let data = null;
      if (records && (input.time_field || input.category_field)) {
        const view = { x: input.time_field || input.category_field, x_time: !!input.time_field, bucket: input.bucket || "day",
                       group: input.group_field || "", value: input.value_field || "", from: input.from || "", to: input.to || "" };
        try { data = chartData(records.filter((r) => r && matches(r, input.where)), view); } catch (e) { data = null; }
      }
      if (records && input.time_field) {
        ({ labels, series } = bucketRecords(records, input.time_field, input.group_field, input.bucket || "day", input.value_field, input.where, input.from, input.to));
      } else if (records && input.category_field) {
        ({ labels, series } = categoryCounts(records, input.category_field, input.group_field, input.value_field, input.where));
      } else if (records) {
        return { error: true, text: "make_chart: give time_field (with bucket) or category_field to chart these records." };
      }
      if (!labels.length || !series.length) return { error: true, text: "No data to chart: no records had that field. " +
        (records && records.length ? `Fields available: ${fieldList(records)}` : "Pass results, or labels + series.") };
      send({ type: "chart", spec: { kind: input.kind || "line", title: String(input.title || ""), x_label: input.x_label || "",
                                    y_label: input.y_label || "", labels, series, ...(data ? { data } : {}) } });
      return { text: `Chart drawn under the answer (${series.length} series, ${labels.length} points: ` +
                     series.map((s) => `${s.name} total ${s.values.reduce((a, b) => a + (Number(b) || 0), 0)}`).join("; ") + ")." };
    }
    const m = mcpTools.get(name);
    if (m) {
      send({ type: "tool", label: `Checking ${m.srv.label}…` });
      const { r, text } = await callMcp(m, input);
      if (r.isError) return { error: true, text };
      const { records } = parseRecords(text);
      return { text: (CFG.charts && records.length ? handleLine(keep(m.tool.name, records), records) : "") + text };
    }
    return { error: true, text: `unknown tool ${name}` };
  };
  for (let turn = 0; turn < CFG.max_tool_turns; turn++) {
    const last = turn === CFG.max_tool_turns - 1;
    const stream = claude().beta.messages.stream({
      model: CFG.model, max_tokens: CFG.max_tokens, system, messages: convo,
      ...(tools.length && !last ? { tools } : {}),
      output_config: { effort: CFG.effort },
      betas: ["server-side-fallback-2026-07-01"], fallbacks: "default",
    });
    for await (const ev of stream) {
      if (ev.type === "content_block_delta" && ev.delta.type === "text_delta") send({ type: "delta", text: ev.delta.text });
    }
    const final = await stream.finalMessage();
    model = final.model;
    if (final.stop_reason === "refusal") { send({ type: "error", error: "The model declined to answer this one." }); break; }
    const calls = final.content.filter((b) => b.type === "tool_use");
    if (final.stop_reason !== "tool_use" || !calls.length) break;
    send({ type: "delta", text: "\n\n" });
    convo.push({ role: "assistant", content: final.content });
    const results = await Promise.all(calls.map(async (b) => {
      try {
        const r = await runTool(b);
        return { type: "tool_result", tool_use_id: b.id, content: clip(String(r.text)), is_error: !!r.error };
      } catch (e) {
        return { type: "tool_result", tool_use_id: b.id, content: "Tool failed: " + String((e && e.message) || e).slice(0, 300), is_error: true };
      }
    }));
    convo.push({ role: "user", content: results });
  }
  return { model, receipts, tools: used };
}

module.exports = { run, toolDefs, remember, forget, bucketRecords, categoryCounts, chartData, parseRecords, findCursor, fieldValues, readOnly, connectMcp, expandHeaders };
"""
DIRECT_AGENT_JS = DIRECT_AGENT_JS.replace("/*CHART_HELPERS*/\n", CHART_HELPERS_JS)


DIRECT_LIMIT_JS = r"""// api/_limit.js -- written by the static_site component (chat.direct daily_questions_per_person / _total).
// Counts each question against today's (UTC) allowance before any model is called. A person is the email in a valid
// vercel_signin session cookie (checked with SIGNIN_SESSION_SECRET), else a hash of their IP address. If the count
// can't be recorded (database down) the question is let through and the error logged, so an outage doesn't stop chat.
const { CFG, db, tableName } = require("./_kb.js");
const { who, signedInEmail } = require("./_who.js");

const TABLE = tableName(CFG.limits.table);
let ready = null;
function ensureTable() {
  if (!ready) {
    ready = db().query(`CREATE TABLE IF NOT EXISTS ${TABLE} (who TEXT NOT NULL, day DATE NOT NULL,
        questions INTEGER NOT NULL DEFAULT 0, last_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (who, day))`)
      .catch((e) => { ready = null; throw e; });
  }
  return ready;
}

const bump = (c, key) => c.query(`INSERT INTO ${TABLE} (who, day, questions) VALUES ($1, (now() AT TIME ZONE 'UTC')::date, 1)
    ON CONFLICT (who, day) DO UPDATE SET questions = ${TABLE}.questions + 1, last_at = now() RETURNING questions`, [key])
  .then((r) => r.rows[0].questions);
const undo = (c, key) => c.query(`UPDATE ${TABLE} SET questions = questions - 1 WHERE who = $1 AND day = (now() AT TIME ZONE 'UTC')::date`, [key]);

// Returns null when the question may go ahead, or the message to show when it may not.
async function charge(req) {
  const L = CFG.limits, person = who(req);
  try {
    await ensureTable();
    const c = db();
    if (L.per_person) {
      const n = await bump(c, person);
      if (n > L.per_person) { await undo(c, person); return `You've used your ${L.per_person} questions for today. More tomorrow (the count resets at midnight UTC).`; }
    }
    if (L.total) {
      const n = await bump(c, "*");
      if (n > L.total) {
        await undo(c, "*");
        if (L.per_person) await undo(c, person);
        return "This site has answered all the questions it can today. Try again tomorrow (midnight UTC).";
      }
    }
    return null;
  } catch (e) {
    console.error("question limit not checked:", (e && e.message) || e);
    return null;
  }
}

module.exports = { charge, who, signedInEmail };
"""


DIRECT_WHO_JS = r"""// api/_who.js -- written by the static_site component. Who is asking: the email in a valid vercel_signin
// session cookie (checked with SIGNIN_SESSION_SECRET), else a hash of their IP address.
const crypto = require("crypto");

function signedInEmail(req) {
  const secret = process.env.SIGNIN_SESSION_SECRET;
  const m = /(?:^|;\s*)__Host-signin=([^;]+)/.exec(String((req.headers && req.headers.cookie) || ""));
  if (!secret || !m) return null;
  const [payload, sig] = m[1].split(".");
  if (!payload || !sig) return null;
  const want = crypto.createHmac("sha256", secret).update(payload).digest();
  let got; try { got = Buffer.from(sig, "base64url"); } catch (e) { return null; }
  if (got.length !== want.length || !crypto.timingSafeEqual(got, want)) return null;
  try {
    const s = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
    return s && typeof s.e === "string" && s.x > Date.now() / 1000 ? s.e.toLowerCase() : null;
  } catch (e) { return null; }
}

function who(req) {
  const email = signedInEmail(req);
  if (email) return email;
  const ip = String((req.headers && (req.headers["x-real-ip"] || req.headers["x-forwarded-for"])) || "").split(",")[0].trim() || "unknown";
  return "ip:" + crypto.createHash("sha256").update(ip).digest("hex").slice(0, 32);
}

module.exports = { who, signedInEmail };
"""


HITL_REQUEST_COLUMNS = (  # the requests table hitl_site_gate creates; keep in step with its REQUEST_COLUMNS
    "id", "source", "approval_key", "kind", "title", "question", "context", "context_format", "choices", "answer_mode",
    "allow_edit", "required_approvers", "approvers", "fingerprint", "deadline", "on_timeout", "partition_key", "run_id",
    "run_url", "status", "decided_by", "decided_at", "reason", "answer", "edited_output", "applied_at", "created_at",
    "updated_at",
)


HITL_LIB_JS = r"""// api/_hitl.js -- written by the static_site component (site_type: hitl). Shared by api/hitl.js; files starting with _
// are not routes. The store is the one hitl_site_gate files requests into: requests_table (one row per request) and
// events_table (every vote and status change, the audit trail). The database URL comes from the host's env only.
const CFG = __CONFIG__;

let pool = null;
function db() {
  if (!pool) {
    const url = process.env[CFG.db_url_env_var];
    if (!url) throw new Error(`${CFG.db_url_env_var} is not set on the host`);
    const { Pool } = require("pg");
    pool = new Pool({ connectionString: url, max: 3, idleTimeoutMillis: 10000 });
  }
  return pool;
}
const ident = (name) => '"' + String(name).replace(/"/g, '""') + '"';
const tableName = (dotted) => String(dotted).split(".").map(ident).join(".");
const T = { req: tableName(CFG.requests_table), ev: tableName(CFG.events_table) };

let ready = null;
function ensureTables() {  // the same shape hitl_site_gate creates (TEXT / INTEGER, ISO timestamps)
  if (!ready) {
    const cols = CFG.request_columns.map((c) => `${c} ${["allow_edit", "required_approvers"].includes(c) ? "INTEGER" : "TEXT"}${c === "id" ? " PRIMARY KEY" : ""}`);
    ready = db().query(`CREATE TABLE IF NOT EXISTS ${T.req} (${cols.join(", ")})`)
      .then(() => db().query(`CREATE TABLE IF NOT EXISTS ${T.ev} (id TEXT PRIMARY KEY, request_id TEXT NOT NULL, at TEXT NOT NULL,
          actor TEXT, action TEXT NOT NULL, reason TEXT, answer TEXT, edited_output TEXT, channel TEXT)`))
      .catch((e) => { ready = null; throw e; });
  }
  return ready;
}

function parseJson(s, dflt) {
  if (s == null || s === "") return dflt;
  if (typeof s !== "string") return s;
  try { return JSON.parse(s); } catch (e) { return dflt; }
}

// An email is on a list when the list is empty, names it, or names its domain ("@company.com").
function matches(email, list) {
  if (!list || !list.length) return true;
  if (!email) return false;
  const e = String(email).toLowerCase();
  return list.some((x) => { const v = String(x).toLowerCase().trim(); return v.startsWith("@") ? e.endsWith(v) : e === v; });
}
const canVote = (row, email) => !!email && matches(email, CFG.reviewers) && matches(email, parseJson(row.approvers, []));

// Why this vote can't be recorded, or null when it can. votes: the request's approve/reject events so far.
function checkVote(row, votes, email, body, now) {
  if (!email) return "Sign in to decide.";
  if (row.status !== "pending") return `This request is already ${String(row.status).replace(/_/g, " ")}.`;
  if (row.deadline && row.on_timeout !== "pending" && now > Date.parse(row.deadline)) return "The deadline has passed.";
  if (!canVote(row, email)) return "You are not a reviewer for this request.";
  if (votes.some((v) => String(v.actor).toLowerCase() === email)) return "You have already voted on this request.";
  const action = body && body.action;
  if (action !== "approve" && action !== "reject") return "action must be approve or reject.";
  if (String((body && body.reason) || "").length > 2000) return "The reason is too long (2000 characters at most).";
  if (action === "approve") {
    const choices = parseJson(row.choices, []);
    const answer = String((body && body.answer) || "").trim();
    if (choices.length && !choices.some((c) => c.value === answer)) return "Pick one of the choices to approve.";
    if (!choices.length && row.answer_mode === "required" && !answer) return "An answer is needed to approve.";
    if (answer.length > 20000) return "The answer is too long.";
    if (body.edited_output != null && !Number(row.allow_edit)) return "This request does not take edits.";
    if (body.edited_output != null && String(body.edited_output).length > 200000) return "The edit is too long.";
  }
  return null;
}

// The vote as stored: only what this request takes.
function cleanVote(row, body) {
  const approve = body.action === "approve";
  const takesAnswer = parseJson(row.choices, []).length || (row.answer_mode && row.answer_mode !== "none");
  const answer = approve && takesAnswer ? String(body.answer || "").trim() || null : null;
  const edited = approve && Number(row.allow_edit) && body.edited_output != null && String(body.edited_output) !== String(row.context || "")
    ? String(body.edited_output) : null;
  return { action: body.action, reason: String(body.reason || "").trim(), answer, edited_output: edited };
}

// The decision once enough votes are in, else null. required_approvers approve votes approve; as many reject votes
// reject (the same rule as slack_approval_gate and teams_approval_gate).
function tally(row, votes) {
  const n = Math.max(1, Number(row.required_approvers) || 1);
  const pick = (action) => votes.filter((v) => v.action === action);
  const decide = (status, vs) => {
    const last = (k) => { for (let i = vs.length - 1; i >= 0; i--) if (vs[i][k]) return vs[i][k]; return null; };
    return { status, decided_by: vs.map((v) => v.actor).join(","), reason: vs.map((v) => v.reason).filter(Boolean).join(" | "),
             answer: last("answer"), edited_output: last("edited_output") };
  };
  if (pick("approve").length >= n) return decide("approved", pick("approve"));
  if (pick("reject").length >= n) return decide("rejected", pick("reject"));
  return null;
}

module.exports = { CFG, T, db, ensureTables, parseJson, matches, canVote, checkVote, cleanVote, tally };
"""


HITL_FUNCTION_JS = r"""// api/hitl.js -- written by the static_site component (site_type: hitl). A Vercel function (Node 18+).
// GET            -> {me, requests}: pending requests and recent decisions, each with its votes and status changes.
// POST {id, action: approve|reject, reason, answer, edited_output} -> records the signed-in reviewer's vote and, once
//                   enough votes are in, the decision. hitl_site_gate's watcher then writes the approval token.
// Who is voting comes only from the vercel_signin session cookie; without a sign-in nobody can vote.
const crypto = require("crypto");
const H = require("./_hitl.js");
const { signedInEmail } = require("./_who.js");
const { CFG, T } = H;

function readJson(req) {
  if (req.body && typeof req.body === "object" && !Buffer.isBuffer(req.body)) return req.body;
  try { return JSON.parse(Buffer.isBuffer(req.body) ? req.body.toString("utf8") : req.body || "{}"); } catch (e) { return {}; }
}

const OUT = ["id", "source", "approval_key", "kind", "title", "question", "context", "context_format", "answer_mode", "required_approvers",
  "deadline", "on_timeout", "partition_key", "run_url", "status", "decided_by", "decided_at", "reason", "answer", "edited_output",
  "applied_at", "created_at", "updated_at"];

async function list(email) {
  await H.ensureTables();
  const since = new Date(Date.now() - CFG.history_days * 864e5).toISOString();
  const params = [since];
  let where = "(status = 'pending' OR updated_at >= $1)";
  if (CFG.sources && CFG.sources.length) { params.push(CFG.sources); where += " AND source = ANY($2)"; }
  const rows = (await H.db().query(`SELECT * FROM ${T.req} WHERE ${where} ORDER BY created_at DESC LIMIT ${Number(CFG.max_requests) || 300}`, params)).rows;
  const ids = rows.map((r) => r.id);
  const evs = ids.length ? (await H.db().query(`SELECT request_id, at, actor, action, reason, answer, edited_output, channel FROM ${T.ev}
      WHERE request_id = ANY($1) ORDER BY at`, [ids])).rows : [];
  const byId = {};
  for (const e of evs) (byId[e.request_id] = byId[e.request_id] || []).push(e);
  const requests = rows.map((r) => {
    const events = byId[r.id] || [];
    const mine = email ? events.find((e) => (e.action === "approve" || e.action === "reject") && String(e.actor).toLowerCase() === email) : null;
    const out = {};
    for (const k of OUT) out[k] = r[k] == null ? null : r[k];
    out.allow_edit = !!Number(r.allow_edit);
    out.choices = H.parseJson(r.choices, []);
    out.approvers = H.parseJson(r.approvers, []);
    out.events = events;
    out.my_vote = mine ? mine.action : null;
    out.can_vote = r.status === "pending" && !mine && H.canVote(r, email);
    return out;
  });
  return { me: email, can_review: !!email && H.matches(email, CFG.reviewers), requests };
}

async function decide(email, body) {
  if (!body || typeof body.id !== "string") return [400, { error: "id is required" }];
  await H.ensureTables();
  const client = await H.db().connect();
  try {
    await client.query("BEGIN");
    const row = (await client.query(`SELECT * FROM ${T.req} WHERE id = $1 FOR UPDATE`, [body.id])).rows[0];
    if (!row) { await client.query("ROLLBACK"); return [404, { error: "No such request." }]; }
    if (CFG.sources && CFG.sources.length && !CFG.sources.includes(row.source)) { await client.query("ROLLBACK"); return [404, { error: "No such request." }]; }
    const votes = (await client.query(`SELECT actor, action, at, reason, answer, edited_output FROM ${T.ev}
        WHERE request_id = $1 AND action IN ('approve', 'reject') ORDER BY at`, [row.id])).rows;
    const why = H.checkVote(row, votes, email, body, Date.now());
    if (why) { await client.query("ROLLBACK"); return [why.startsWith("You are not") ? 403 : 409, { error: why }]; }
    const v = H.cleanVote(row, body);
    const at = new Date().toISOString();
    await client.query(`INSERT INTO ${T.ev} (id, request_id, at, actor, action, reason, answer, edited_output, channel)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'site')`, [crypto.randomUUID(), row.id, at, email, v.action, v.reason, v.answer, v.edited_output]);
    votes.push({ actor: email, at, ...v });
    const t = H.tally(row, votes);
    if (t) {
      await client.query(`UPDATE ${T.req} SET status = $2, decided_by = $3, decided_at = $4, reason = $5, answer = $6, edited_output = $7,
          updated_at = $4 WHERE id = $1`, [row.id, t.status, t.decided_by, at, t.reason, t.answer, t.edited_output]);
    } else {
      await client.query(`UPDATE ${T.req} SET updated_at = $2 WHERE id = $1`, [row.id, at]);
    }
    await client.query("COMMIT");
    return [200, { ok: true, status: t ? t.status : "pending", votes: votes.length, required: Number(row.required_approvers) || 1 }];
  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (e2) { /* already closed */ }
    throw e;
  } finally {
    client.release();
  }
}

module.exports = async (req, res) => {
  res.setHeader("Cache-Control", "no-store");
  const email = signedInEmail(req);
  try {
    if (req.method === "GET") return res.status(200).json(await list(email));
    if (req.method === "POST") {
      // JSON only: a cross-site form can't send it without a CORS preflight this function never answers.
      if (!/^application\/json/i.test(String((req.headers && req.headers["content-type"]) || ""))) return res.status(415).json({ error: "Send JSON." });
      if (!email) return res.status(401).json({ error: "Sign in to decide (publish the site with static_site_publish vercel_signin)." });
      const [status, body] = await decide(email, readJson(req));
      return res.status(status).json(body);
    }
    res.setHeader("Allow", "GET, POST");
    return res.status(405).json({ error: "GET or POST" });
  } catch (e) {
    console.error("hitl:", (e && e.message) || e);
    return res.status(500).json({ error: "The review store is not reachable right now." });
  }
};
"""


TOOL_CONFIG_JS = r"""// api/_tool.js -- written by the static_site component (site_type: tool). Shared helpers; files starting with _ are
// not routes. The Dagster token, the Blob token and the secret key come from the host's env only.
const crypto = require("crypto");
const CFG = __CONFIG__;

let pool = null;
function db() {
  if (!pool) {
    const url = process.env[CFG.db_url_env_var];
    if (!url) throw new Error(`${CFG.db_url_env_var} is not set on the host`);
    const { Pool } = require("pg");
    pool = new Pool({ connectionString: url, max: 3, idleTimeoutMillis: 10000 });
  }
  return pool;
}
const ident = (name) => '"' + String(name).replace(/"/g, '""') + '"';
const tableName = (parts) => parts.map(ident).join(".");

// Who is asking: the email in a valid vercel_signin session cookie, else a hash of the IP address. Runs are tagged
// with it, and only the same person can read a run's status, download its result or delete it.
function signedInEmail(req) {
  const secret = process.env.SIGNIN_SESSION_SECRET;
  const m = /(?:^|;\s*)__Host-signin=([^;]+)/.exec(String((req.headers && req.headers.cookie) || ""));
  if (!secret || !m) return null;
  const [payload, sig] = m[1].split(".");
  if (!payload || !sig) return null;
  const want = crypto.createHmac("sha256", secret).update(payload).digest();
  let got; try { got = Buffer.from(sig, "base64url"); } catch (e) { return null; }
  if (got.length !== want.length || !crypto.timingSafeEqual(got, want)) return null;
  try {
    const s = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
    return s && typeof s.e === "string" && s.x > Date.now() / 1000 ? s.e.toLowerCase() : null;
  } catch (e) { return null; }
}
function who(req) {
  const email = signedInEmail(req);
  if (email) return email;
  const h = req.headers || {};
  const ip = String(h["x-real-ip"] || h["x-forwarded-for"] || "").split(",")[0].trim() || "unknown";
  return "ip:" + crypto.createHash("sha256").update(ip).digest("hex").slice(0, 32);
}
const ownerSlug = (owner) => crypto.createHash("sha256").update(owner).digest("hex").slice(0, 24);

// Secret fields: AES-256-GCM with key sha256(secret key); token = base64url(iv + ciphertext + tag). The run decrypts.
function encryptSecrets(values) {
  const material = process.env[CFG.secret_key_env_var];
  if (!material) throw new Error(`${CFG.secret_key_env_var} is not set on the host`);
  const key = crypto.createHash("sha256").update(material).digest(), iv = crypto.randomBytes(12);
  const c = crypto.createCipheriv("aes-256-gcm", key, iv);
  const body = Buffer.concat([c.update(JSON.stringify(values), "utf8"), c.final()]);
  return Buffer.concat([iv, body, c.getAuthTag()]).toString("base64url");
}

module.exports = { CFG, db, ident, tableName, who, ownerSlug, encryptSecrets };
"""

TOOL_FUNCTION_JS = r"""// api/tool.js -- written by the static_site component (site_type: tool). A Vercel function (Node 18+).
// POST ?op=upload   (raw file body, X-Filename header) -> stores it privately in the Blob store, returns {input}.
// POST              {fields, input}  -> starts one Dagster run of the configured asset, returns {run_id}.
// GET  ?run_id=...  [&after=cursor]  -> {status, logs, report, result, rows, total, skill_commit, run_url} for a run you started.
// GET  ?download=<run_id>            -> the run's result file.
// POST ?op=delete   {run_id}         -> deletes the run's result now.
// The function can only launch the one asset in _tool.js; it never sees a secret field's value after encrypting it.
const crypto = require("crypto");
const { CFG, who, ownerSlug, encryptSecrets } = require("./_tool.js");

const LAUNCH = `mutation Launch($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename
  ... on LaunchRunSuccess { run { runId } }
  ... on RunConfigValidationInvalid { errors { message } }
  ... on Error { message } } }`;
const RUN = `query Run($id: ID!, $after: String) { runOrError(runId: $id) { __typename
  ... on Run { status startTime endTime tags { key value } stepStats { stepKey status }
    assetMaterializations { assetKey { path } metadataEntries { label __typename
      ... on JsonMetadataEntry { jsonString } ... on TextMetadataEntry { text } ... on IntMetadataEntry { intValue }
      ... on FloatMetadataEntry { floatValue } ... on MarkdownMetadataEntry { mdStr } } }
    eventConnection(afterCursor: $after, limit: 500) { cursor events { __typename
      ... on MessageEvent { message level timestamp } } } }
  ... on Error { message } } }`;

async function gql(query, variables) {
  const headers = { "Content-Type": "application/json" };
  const token = process.env[CFG.token_env_var];
  if (token) headers["Dagster-Cloud-Api-Token"] = token;
  const r = await fetch(CFG.graphql_url, { method: "POST", headers, body: JSON.stringify({ query, variables }) });
  const text = await r.text();
  let body;
  try { body = JSON.parse(text); } catch (e) { throw new Error(`Dagster API HTTP ${r.status}: ${text.slice(0, 200)}`); }
  if (body.errors && body.errors.length) throw new Error(body.errors[0].message);
  return body.data;
}

const blobOpts = () => {
  const token = process.env[CFG.blob_token_env_var];
  return token ? { token } : {};
};

function readJson(req) {
  if (req.body && typeof req.body === "object" && !Buffer.isBuffer(req.body)) return req.body;
  try { return JSON.parse(Buffer.isBuffer(req.body) ? req.body.toString("utf8") : req.body || "{}"); } catch (e) { return {}; }
}

async function readRaw(req, limit) {
  if (Buffer.isBuffer(req.body)) return req.body;
  if (typeof req.body === "string") return Buffer.from(req.body, "binary");
  const chunks = [];
  let n = 0;
  for await (const c of req) {
    n += c.length;
    if (n > limit) throw Object.assign(new Error("too large"), { status: 413 });
    chunks.push(c);
  }
  return Buffer.concat(chunks);
}

async function upload(req, owner) {
  const name = String((req.headers && req.headers["x-filename"]) || "upload").replace(/[^\w.-]/g, "_").slice(-120) || "upload";
  const body = await readRaw(req, CFG.max_upload_bytes);
  if (!body.length) return [400, { error: "The file is empty." }];
  if (body.length > CFG.max_upload_bytes) return [413, { error: `Files up to ${Math.floor(CFG.max_upload_bytes / 1048576)} MB; use a URL for bigger inputs.` }];
  const { put } = require("@vercel/blob");
  const pathname = `${CFG.blob_prefix}/in/${ownerSlug(owner)}/${crypto.randomUUID()}/${name}`;
  await put(pathname, body, Object.assign({ access: "private", addRandomSuffix: false, ttlDays: 1,
                                            contentType: "application/octet-stream" }, blobOpts()));
  return [200, { input: pathname, bytes: body.length }];
}

async function launch(req, owner) {
  const body = readJson(req);
  const given = body.fields && typeof body.fields === "object" ? body.fields : {};
  const fields = {}, secrets = {};
  let input = "";
  // A field with show_when counts only while the fields it names hold one of its values (as the page shows it).
  const val = (name) => (given[name] == null ? "" : String(given[name]).trim());
  const shown = (f) => Object.entries(f.show_when || {}).every(([k, vs]) => vs.includes(val(k)));
  for (const f of CFG.fields) {
    const v = given[f.name] == null ? "" : String(given[f.name]).slice(0, 20000).trim();
    if (f.type === "file" || !shown(f)) continue;
    if (f.type === "select" && v && !f.options.includes(v)) return [400, { error: `${f.name}: not one of the choices` }];
    if (f.type === "url" && v) {
      if (!/^https?:\/\/[^\s]+$/.test(v)) return [400, { error: `${f.name}: not an http(s) URL` }];
      input = input || v;
    }
    if (f.type === "date" && v && (!/^\d{4}-\d{2}-\d{2}$/.test(v) || isNaN(Date.parse(v)))) return [400, { error: `${f.name}: not a date` }];
    if (f.type === "number" && v && !Number.isFinite(Number(v))) return [400, { error: `${f.name}: not a number` }];
    if (f.type === "secret") { if (v) secrets[f.name] = v; }
    else if (f.type !== "url") fields[f.name] = v;
    else fields[f.name] = v;
  }
  const uploaded = String(body.input || "");
  if (uploaded) {
    if (!uploaded.startsWith(`${CFG.blob_prefix}/in/${ownerSlug(owner)}/`)) return [403, { error: "That upload isn't yours." }];
    input = uploaded;
  }
  const hasInputField = CFG.fields.some((f) => f.type === "file" || f.type === "url");
  const inputRequired = CFG.fields.some((f) => (f.type === "file" || f.type === "url") && f.required);
  if (hasInputField && inputRequired && !input) return [400, { error: "Add a file or a URL." }];
  for (const f of CFG.fields) {
    if (f.required && f.type !== "file" && f.type !== "url" && shown(f) && !(fields[f.name] || secrets[f.name])) return [400, { error: `${f.name} is required` }];
  }
  if (CFG.limits) {
    const over = await require("./_limit.js").charge(req);
    if (over) return [429, { error: over }];
  }
  const typed = (f) => (f.type === "number" ? Number(fields[f.name]) : f.type === "checkbox" ? fields[f.name] === "true" : fields[f.name]);
  const config = CFG.fields_as === "run_config"
    ? Object.fromEntries(CFG.fields.filter((f) => fields[f.name]).map((f) => [f.name, typed(f)]))
    : { input, fields: JSON.stringify(fields), secrets: Object.keys(secrets).length ? encryptSecrets(secrets) : "", requested_by: owner };
  // route_field picks one of a fixed set of assets (e.g. one per skill); nothing the visitor sends names an asset.
  const assetKey = (CFG.route_field && CFG.asset_routes[fields[CFG.route_field]]) || CFG.asset_key;
  const tags = Object.assign({}, CFG.run_tags, { "tool/source": "web", "tool/owner": owner, "tool/asset": assetKey.join("/") });
  const opName = CFG.op_name || assetKey.join("__");
  const p = {
    selector: { repositoryLocationName: CFG.location_name, repositoryName: CFG.repository_name, jobName: CFG.job_name,
                assetSelection: [{ path: assetKey }, ...(CFG.extra_assets || []).map((path) => ({ path }))] },
    runConfigData: { ops: { [opName]: { config } } },
    executionMetadata: { tags: Object.entries(tags).map(([key, value]) => ({ key, value: String(value) })) },
  };
  const r = (await gql(LAUNCH, { p })).launchRun;
  if (r.__typename !== "LaunchRunSuccess") {
    const msg = r.message || (r.errors || []).map((e) => e.message).join("; ") || r.__typename;
    return [502, { error: `Dagster refused the run: ${msg}` }];
  }
  return [200, { run_id: r.run.runId }];
}

async function loadRun(runId, owner, after) {
  if (!/^[0-9a-f-]{36}$/.test(runId)) return [null, [400, { error: "bad run_id" }]];
  const run = (await gql(RUN, { id: runId, after: after || null })).runOrError;
  const tag = (k) => ((run.tags || []).find((t) => t.key === k) || {}).value;
  if (run.__typename !== "Run" || tag("tool/source") !== "web" || tag("tool/owner") !== owner) return [null, [404, { error: "not found" }]];
  return [run, null];
}

function metadata(run) {
  const tagged = ((run.tags || []).find((t) => t.key === "tool/asset") || {}).value;
  const allowed = [CFG.asset_key, ...Object.values(CFG.asset_routes || {})].map((k) => k.join("/"));
  const key = allowed.includes(tagged) ? tagged : CFG.asset_key.join("/");
  const mat = (run.assetMaterializations || []).filter((m) => m.assetKey.path.join("/") === key).pop();
  const out = {};
  for (const e of (mat && mat.metadataEntries) || []) {
    out[e.label] = e.jsonString != null ? JSON.parse(e.jsonString) : e.text != null ? e.text : e.intValue != null ? e.intValue
      : e.floatValue != null ? e.floatValue : e.mdStr != null ? e.mdStr : null;
  }
  return out;
}

// A metadata entry by its name, or an entry in a pipeline's `outputs` (pandas/outputs, polars/outputs).
function named(md, name) {
  if (md[name] !== undefined) return md[name];
  for (const [label, v] of Object.entries(md)) if (/(^|\/)outputs$/.test(label) && v && typeof v === "object" && name in v) return v[name];
  return null;
}

async function status(runId, owner, after) {
  const [run, err] = await loadRun(runId, owner, after);
  if (err) return err;
  const md = metadata(run);
  const made = CFG.rows_from && run.status === "SUCCESS" ? { rows: named(md, CFG.rows_from), total: CFG.total_from ? named(md, CFG.total_from) : null } : {};
  const conn = run.eventConnection || { events: [], cursor: after || null };
  const logs = conn.events.filter((e) => e.message && (e.level !== "DEBUG"))
    .map((e) => ({ t: Number(e.timestamp), level: e.level, msg: String(e.message).slice(0, 1500), kind: e.__typename }));
  const run_url = CFG.run_url_base ? CFG.run_url_base.replace(/\/$/, "") + "/runs/" + runId : null;
  // Progress: finished steps across the run (a chain of assets moves step by step); within a step, the page also reads
  // `progress: N%` / `progress: done/total` log lines the asset writes (skill_run relays its commands' status.json).
  const steps = { done: (run.stepStats || []).filter((s) => s.status === "SUCCESS" || s.status === "SKIPPED").length,
                  total: 1 + (CFG.extra_assets || []).length };
  return [200, { status: run.status, ...made, logs, cursor: conn.cursor, steps, report: md.report || null, skill_commit: md.skill_commit || null,
                 skill: md.skill || null, result: md.result_pathname ? { bytes: md.result_bytes || null, name: md.result_pathname.split("/").pop() } : null,
                 run_url }];
}

async function download(req, res, runId, owner) {
  const [run, err] = await loadRun(runId, owner);
  if (err) return res.status(err[0]).json(err[1]);
  const md = metadata(run);
  if (!md.result_pathname) return res.status(404).json({ error: "This run has no result (yet)." });
  const { get } = require("@vercel/blob");
  const got = await get(md.result_pathname, Object.assign({ access: "private" }, blobOpts()));
  if (!got || got.statusCode !== 200) return res.status(410).json({ error: "The result has expired or was deleted." });
  res.setHeader("Content-Type", "application/octet-stream");
  res.setHeader("Content-Disposition", `attachment; filename="${md.result_pathname.split("/").pop().replace(/"/g, "")}"`);
  res.setHeader("X-Content-Type-Options", "nosniff");
  const reader = got.stream.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    res.write(Buffer.from(value));
  }
  res.end();
}

async function remove(req, owner) {
  const body = readJson(req);
  const [run, err] = await loadRun(String(body.run_id || ""), owner);
  if (err) return err;
  const md = metadata(run);
  if (md.result_pathname) {
    const { del } = require("@vercel/blob");
    await del(md.result_pathname, blobOpts());
  }
  return [200, { deleted: Boolean(md.result_pathname) }];
}

async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  try {
    const q = req.query || {}, owner = who(req);
    if (req.method === "GET" && q.download) return await download(req, res, String(q.download), owner);
    let out;
    if (req.method === "POST" && q.op === "upload") out = await upload(req, owner);
    else if (req.method === "POST" && q.op === "delete") out = await remove(req, owner);
    else if (req.method === "POST") out = await launch(req, owner);
    else if (req.method === "GET") out = await status(String(q.run_id || ""), owner, q.after ? String(q.after) : null);
    else { res.setHeader("Allow", "GET, POST"); out = [405, { error: "method not allowed" }]; }
    res.status(out[0]).json(out[1]);
  } catch (e) {
    res.status(e.status || 502).json({ error: String((e && e.message) || e).slice(0, 300) });
  }
}

module.exports = handler;
"""


DIRECT_SHARE_JS = r"""// api/share.js -- written by the static_site component (site_type: chat, backend: direct, share_links).
//   POST   {turns: [{q, a, charts?}], title?}  -> {id, delete_token}      (the page builds the ?share=<id> link)
//   GET    ?id=<id>                             -> {turns, title, created_at}
//   DELETE ?id=<id>&token=<delete_token>        -> {deleted: true}
// A share is a frozen snapshot of the conversation. The id is 128 random bits and nothing lists shares, so the link is
// the only way in. Deleting needs the token the sharer's browser kept; only its SHA-256 is stored.
const crypto = require("crypto");
const { CFG, db, tableName, readBody } = require("./_kb.js");

const TABLE = tableName(CFG.share_table);
const MAX_BYTES = 1000000, MAX_TURNS = 100;
let ready = null;
function ensureTable() {
  if (!ready) {
    ready = db().query(
      `CREATE TABLE IF NOT EXISTS ${TABLE} (id TEXT PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), title TEXT,
         turns JSONB NOT NULL, delete_token_sha256 TEXT NOT NULL, views INTEGER NOT NULL DEFAULT 0)`)
      .catch((e) => { ready = null; throw e; });
  }
  return ready;
}
const sha256 = (s) => crypto.createHash("sha256").update(s).digest("hex");
const validId = (id) => typeof id === "string" && /^[A-Za-z0-9_-]{16,64}$/.test(id);
const validTurn = (t) => t && typeof t.q === "string" && typeof t.a === "string" && (t.charts === undefined || Array.isArray(t.charts));

async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  try {
    await ensureTable();
    if (req.method === "POST") {
      const b = readBody(req);
      const turns = b.turns;
      if (!Array.isArray(turns) || !turns.length || turns.length > MAX_TURNS || !turns.every(validTurn)) {
        return res.status(400).json({ error: `turns must be 1-${MAX_TURNS} {q, a} pairs` });
      }
      const json = JSON.stringify(turns.map((t) => ({ q: t.q, a: t.a, ...(t.charts && t.charts.length ? { charts: t.charts } : {}) })));
      if (Buffer.byteLength(json) > MAX_BYTES) return res.status(413).json({ error: "This conversation is too large to share (over 1 MB)." });
      const id = crypto.randomBytes(16).toString("base64url"), token = crypto.randomBytes(24).toString("base64url");
      await db().query(`INSERT INTO ${TABLE} (id, title, turns, delete_token_sha256) VALUES ($1, $2, $3::jsonb, $4)`,
        [id, typeof b.title === "string" ? b.title.slice(0, 200) : null, json, sha256(token)]);
      return res.status(201).json({ id, delete_token: token });
    }
    const id = req.query && req.query.id;
    if (!validId(id)) return res.status(400).json({ error: "missing or malformed id" });
    if (req.method === "GET") {
      const r = await db().query(`UPDATE ${TABLE} SET views = views + 1 WHERE id = $1 RETURNING title, created_at, turns`, [id]);
      if (!r.rowCount) return res.status(404).json({ error: "This shared conversation doesn't exist, or its owner stopped sharing it." });
      return res.status(200).json(r.rows[0]);
    }
    if (req.method === "DELETE") {
      const token = req.query.token;
      if (typeof token !== "string" || !token) return res.status(400).json({ error: "missing token" });
      const r = await db().query(`DELETE FROM ${TABLE} WHERE id = $1 AND delete_token_sha256 = $2`, [id, sha256(token)]);
      return r.rowCount ? res.status(200).json({ deleted: true }) : res.status(404).json({ error: "no share with that id and token" });
    }
    res.setHeader("Allow", "GET, POST, DELETE");
    res.status(405).json({ error: "method not allowed" });
  } catch (e) {
    res.status(502).json({ error: String((e && e.message) || e).slice(0, 300) });
  }
}

module.exports = handler;
"""


DIRECT_FEEDBACK_JS = r"""// api/feedback.js -- written by the static_site component (site_type: chat, backend: direct).
// POST {receipt_id, signal: thumbs_up|thumbs_down, voter} -> records an outcome on a receipt this page created, in the
// format slack_reply and knowledge_search_server write, so context_engineering_pipeline's receipts: policy learns from it.
// A later vote by the same voter on the same answer supersedes the earlier one (same outcome_ref).
const crypto = require("crypto");
const { CFG, db, receiptTable, readBody } = require("./_kb.js");

const VALUES = { thumbs_up: 1.0, thumbs_down: -1.0 };

async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  if (req.method !== "POST") { res.setHeader("Allow", "POST"); return res.status(405).json({ error: "method not allowed" }); }
  const b = readBody(req);
  // One answer may carry several receipts (one per knowledge base it searched); the vote applies to each.
  const ids = (Array.isArray(b.receipt_ids) ? b.receipt_ids : [b.receipt_id]).map((x) => String(x || "")).slice(0, 8);
  const signal = String(b.signal || ""), voter = String(b.voter || "");
  if (!ids.length || !ids.every((x) => /^[0-9A-HJKMNP-TV-Z]{26}$/.test(x)) || !(signal in VALUES) || !/^[A-Za-z0-9-]{6,64}$/.test(voter)) {
    return res.status(400).json({ error: "bad request" });
  }
  try {
    const found = await db().query(
      `SELECT receipt_id FROM ${receiptTable("context_receipts")} WHERE receipt_id = ANY($1) AND purpose = 'web_chat' AND context_name = ANY($2)`,
      [ids, CFG.receipts.contexts || [CFG.receipts.context_name]]);
    if (!found.rowCount) return res.status(404).json({ error: "unknown answer" });
    const payload = JSON.stringify({ outcome_ref: `web:${voter}`, signal, source: "web_chat", value: VALUES[signal] });
    for (const row of found.rows) {
      await db().query(
        `INSERT INTO ${receiptTable("context_receipt_events")} (event_id, receipt_id, event_type, occurred_at, payload_json)
         VALUES ($1, $2, 'outcome', now(), $3)`, [crypto.randomUUID(), row.receipt_id, payload]);
    }
    res.status(200).json({ ok: true, recorded: found.rowCount });
  } catch (e) {
    res.status(502).json({ error: String((e && e.message) || e).slice(0, 300) });
  }
}

module.exports = handler;
"""


DASH_SQL_JS = r"""// api/_dashsql.js -- written by the static_site component (site_type: dashboard, live). Shared by api/dash.js (Vercel)
// and netlify/functions/dash.mjs (Netlify). It runs ONE fixed query, chosen in the component's YAML at build time:
// the browser only sends a date range, passed as bound parameters, never SQL. Credentials are read from the host's
// environment and never reach the page. Give it a login that can only SELECT what the dashboard reads.
// Warehouse: __DIALECT__.
const CONFIG = __CONFIG__;

function env(name, required) {
  const v = name ? process.env[name] : undefined;
  if (required && !v) throw new Error(`${name} isn't set on this host`);
  return v || "";
}
function day(s) { return /^\d{4}-\d{2}-\d{2}$/.test(s || "") ? s : null; }
// 2026-12-11T21:32:17Z from what a warehouse returns: epoch seconds/ms, "YYYY-MM-DD", "YYYY-MM-DD hh:mm:ss[.fff]", ISO with or without zone
function iso(v) {
  if (v === null || v === undefined || v === "") return null;
  let d;
  if (typeof v === "number") d = new Date(v < 1e12 ? v * 1000 : v);
  else {
    const s = String(v).trim();
    if (/^\d{4}-\d{2}-\d{2}$/.test(s)) return s + "T00:00:00Z";
    const m = /^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$/.exec(s);
    d = m ? new Date(m[1] + "T" + m[2] + (m[3] || "").slice(0, 4) + (m[4] ? (m[4] === "Z" ? "Z" : m[4].replace(/^([+-]\d{2})(\d{2})$/, "$1:$2")) : "Z")) : new Date(s);
  }
  return isNaN(d.getTime()) ? String(v) : d.toISOString().replace(/\.\d{3}Z$/, "Z");
}
function num(v) { if (v === null || v === undefined || v === "") return null; const n = Number(v); return isNaN(n) ? null : n; }

__ADAPTER__

async function runQuery(from, to) {
  const A = ADAPTER;
  const cols = CONFIG.columns && CONFIG.columns.length ? CONFIG.columns.map(A.ident).join(", ") : "*";
  const src = CONFIG.query ? "(" + CONFIG.query + ") dash_src" : A.table(CONFIG.table);
  const tc = CONFIG.time_column, where = [], params = {};
  if (tc && day(from)) { params.from = day(from); where.push(A.since(A.ident(tc), "from")); }
  if (tc && day(to)) { params.to = day(to); where.push(A.until(A.ident(tc), "to")); }
  const sql = `SELECT ${cols} FROM ${src}` + (where.length ? " WHERE " + where.join(" AND ") : "") +
              (tc ? ` ORDER BY ${A.ident(tc)} DESC` : "") + ` LIMIT ${Number(CONFIG.max_rows) + 1}`;
  const out = await A.run(sql, params);
  // warehouses that fold unquoted names (Snowflake: STARTED_AT) answer in their own case: give back the names the tiles use
  const want = {}; (CONFIG.columns || []).forEach((c) => { want[c.toLowerCase()] = c; });
  const columns = out.columns.map((c) => want[c.toLowerCase()] || c), types = {};
  out.columns.forEach((c, i) => { types[columns[i]] = out.types[c]; });
  const truncated = out.rows.length > CONFIG.max_rows;
  return { columns, types, rows: truncated ? out.rows.slice(0, CONFIG.max_rows) : out.rows, truncated, as_of: new Date().toISOString() };
}

// what the page sees when something fails: the warehouse's message, minus anything that looks like a URL or a token
function publicError(e) {
  return String((e && e.message) || e).replace(/[a-z+]+:\/\/[^\s"']+/gi, "<url>").replace(/\b(eyJ[\w-]+\.[\w-]+\.[\w-]+|dapi[0-9a-f]{20,})\b/g, "<token>").slice(0, 300);
}

module.exports = { runQuery, publicError, cacheSeconds: CONFIG.cache_seconds };
"""

DASH_VERCEL_JS = r"""// api/dash.js -- written by the static_site component (site_type: dashboard, live). A Vercel function (Node 18+):
// GET /api/dash?from=YYYY-MM-DD&to=YYYY-MM-DD returns the dashboard's rows. Set the database URL in the project's env.
const { runQuery, publicError, cacheSeconds } = require("./_dashsql.js");

module.exports = async (req, res) => {
  const u = new URL(req.url, "http://localhost");
  try {
    const out = await runQuery(u.searchParams.get("from"), u.searchParams.get("to"));
    res.setHeader("Cache-Control", cacheSeconds ? `public, s-maxage=${cacheSeconds}, stale-while-revalidate=${cacheSeconds}` : "no-store");
    res.setHeader("Content-Type", "application/json");
    res.statusCode = 200;
    res.end(JSON.stringify(out));
  } catch (e) {
    res.statusCode = 500;
    res.setHeader("Content-Type", "application/json");
    res.setHeader("Cache-Control", "no-store");
    res.end(JSON.stringify({ error: publicError(e) }));
  }
};
"""

DASH_NETLIFY_JS = r"""// netlify/functions/dash.mjs -- written by the static_site component (site_type: dashboard, live). A Netlify function
// served at /api/dash, same contract as api/dash.js. Set the database URL in the site's environment variables.
import core from "../../api/_dashsql.js";

export default async (req) => {
  const u = new URL(req.url);
  const headers = { "content-type": "application/json" };
  try {
    const out = await core.runQuery(u.searchParams.get("from"), u.searchParams.get("to"));
    headers["cache-control"] = core.cacheSeconds ? `public, max-age=0, s-maxage=${core.cacheSeconds}` : "no-store";
    return new Response(JSON.stringify(out), { status: 200, headers });
  } catch (e) {
    return new Response(JSON.stringify({ error: core.publicError(e) }), { status: 500, headers: { ...headers, "cache-control": "no-store" } });
  }
};

export const config = { path: "/api/dash" };
"""

# Ask (dashboard.ask): settings whose value is one column, or a list of columns, checked against the dashboard's columns
DASH_ASK_COLUMN_KEYS = ("x", "y", "size", "source", "target", "region", "group", "value", "lat", "lon", "sort_by", "value2", "goal_value",
                        "item", "end", "lower", "upper", "open", "high", "low", "close", "parent", "lat2", "lon2", "facet")
DASH_ASK_COLUMN_LIST_KEYS = ("sets", "columns", "path", "rows", "cols")

DASH_ASK_CORE_JS = r"""// api/_dashask.js -- written by the static_site component (site_type: dashboard, ask). Shared by api/dash_ask.js (Vercel)
// and netlify/functions/dash_ask.mjs (Netlify): a question in plain English -> one tile, checked against the tile settings and the
// dashboard's columns. The Anthropic key is read from the host's env and never sent to the page.
const CFG = __CONFIG__;

let client = null;
function claude() {
  if (!client) {
    const mod = require("@anthropic-ai/sdk");
    const Anthropic = mod.default || mod.Anthropic || mod;
    client = new Anthropic({ apiKey: process.env[CFG.anthropic_api_key_env_var] });
  }
  return client;
}

function fail(status, message) { const e = new Error(message); e.status = status; return e; }

// the first {...} in the reply, parsed
function parseReply(text) {
  const s = String(text || ""), a = s.indexOf("{"), b = s.lastIndexOf("}");
  if (a < 0 || b < a) throw fail(502, "the reply had no JSON object");
  try { return JSON.parse(s.slice(a, b + 1)); } catch (e) { throw fail(502, "the reply wasn't valid JSON"); }
}

// only known settings, a known kind, and only this dashboard's columns
function checkTile(t) {
  if (!t || typeof t !== "object" || Array.isArray(t)) throw fail(502, "the reply wasn't a JSON object");
  if (typeof t.error === "string" && !t.kind) throw fail(422, t.error.slice(0, 300));
  const cols = new Set(CFG.columns), out = {}, problems = [];
  for (const k of Object.keys(t)) {
    if (t[k] == null || t[k] === "") continue;
    if (!CFG.tile_keys.includes(k)) { problems.push(`unknown setting ${k}`); continue; }
    out[k] = t[k];
  }
  if (!CFG.tile_kinds.includes(out.kind)) problems.push(`kind must be one of ${CFG.tile_kinds.join(", ")}`);
  out.title = String(out.title || "").slice(0, 120) || "New tile";
  for (const k of CFG.column_keys) if (k in out && !(typeof out[k] === "string" && cols.has(out[k]))) problems.push(`${k}: ${JSON.stringify(out[k])} is not a column`);
  for (const k of CFG.column_list_keys) {
    if (!(k in out)) continue;
    if (!Array.isArray(out[k])) problems.push(`${k} must be a list of columns`);
    else for (const c of out[k]) if (!cols.has(c)) problems.push(`${k}: ${JSON.stringify(c)} is not a column`);
  }
  if ("where" in out) {
    if (!out.where || typeof out.where !== "object" || Array.isArray(out.where)) problems.push("where must be an object");
    else for (const c of Object.keys(out.where)) if (!cols.has(c)) problems.push(`where: ${JSON.stringify(c)} is not a column`);
  }
  if ((out.kind === "text" || out.kind === "markdown") && typeof out.text !== "string") problems.push("a text tile needs text");
  if ("width" in out) out.width = Math.max(1, Math.min(4, Math.round(Number(out.width)) || 2));
  if (problems.length) throw fail(502, problems.join("; "));
  return out;
}

async function reply(messages) {
  const msg = await claude().beta.messages.create({
    model: CFG.model, max_tokens: CFG.max_tokens, messages,
    system: [{ type: "text", text: CFG.system, cache_control: { type: "ephemeral" } }],  // the same prompt on every question
    output_config: { effort: CFG.effort },
    betas: ["server-side-fallback-2026-07-01"], fallbacks: "default",  // a declined request is retried on a fallback model
  });
  if (msg.stop_reason === "refusal") throw fail(422, "The model declined to answer this one.");
  if (msg.stop_reason === "max_tokens") throw fail(502, "the reply was cut off (raise dashboard.ask.max_tokens)");
  return msg;
}

// {question} -> {tile}; one retry when the first tile doesn't check out, telling Claude what was wrong
async function askTile(body) {
  const question = String((body && body.question) || "").trim();
  if (!question) throw fail(400, "Ask a question first.");
  if (question.length > CFG.max_question_chars) throw fail(400, `Questions are at most ${CFG.max_question_chars} characters.`);
  if (!process.env[CFG.anthropic_api_key_env_var]) throw fail(500, `${CFG.anthropic_api_key_env_var} is not set on the host`);
  const messages = [{ role: "user", content: question }];
  let msg = await reply(messages);
  for (let attempt = 0; ; attempt++) {
    const text = msg.content.filter((b) => b.type === "text").map((b) => b.text).join("");
    try {
      return { tile: checkTile(parseReply(text)), model: msg.model };
    } catch (e) {
      if (attempt >= 1 || e.status !== 502) throw e;
      messages.push({ role: "assistant", content: msg.content });  // the whole reply, thinking blocks included, unchanged
      messages.push({ role: "user", content: `That tile doesn't work: ${e.message}. Reply with the corrected JSON object only.` });
      msg = await reply(messages);
    }
  }
}

// a browser on another site can't spend this site's key: an Origin header must match the host
function sameOrigin(origin, host) {
  if (!origin) return true;
  try { return new URL(origin).host === String(host || "").split(",")[0].trim(); } catch (e) { return false; }
}

function publicError(e) {
  return String((e && e.message) || e).replace(/sk-ant-[\w-]+/g, "<key>").slice(0, 300);
}

module.exports = { askTile, checkTile, parseReply, sameOrigin, publicError, CFG };
"""

DASH_ASK_VERCEL_JS = r"""// api/dash_ask.js -- written by the static_site component (site_type: dashboard, ask). A Vercel function (Node 18+):
// POST {question} returns {tile}. Set the Anthropic key in the project's env (dashboard.ask.anthropic_api_key_env_var).
const { askTile, sameOrigin, publicError } = require("./_dashask.js");

function readBody(req) {
  if (req.body && typeof req.body === "object") return Promise.resolve(req.body);
  if (typeof req.body === "string") { try { return Promise.resolve(JSON.parse(req.body)); } catch (e) { return Promise.resolve({}); } }
  return new Promise((resolve) => {
    let data = "";
    req.on("data", (c) => { data += c; if (data.length > 20000) req.destroy(); });
    req.on("end", () => { try { resolve(JSON.parse(data || "{}")); } catch (e) { resolve({}); } });
  });
}

module.exports = async (req, res) => {
  res.setHeader("Content-Type", "application/json");
  res.setHeader("Cache-Control", "no-store");
  const send = (status, obj) => { res.statusCode = status; res.end(JSON.stringify(obj)); };
  if (req.method !== "POST") return send(405, { error: "POST a question" });
  if (!sameOrigin(req.headers.origin, req.headers["x-forwarded-host"] || req.headers.host)) return send(403, { error: "Ask only answers this site's pages." });
  try {
    send(200, await askTile(await readBody(req)));
  } catch (e) {
    send(e.status || 500, { error: publicError(e) });
  }
};
"""

DASH_ASK_NETLIFY_JS = r"""// netlify/functions/dash_ask.mjs -- written by the static_site component (site_type: dashboard, ask). A Netlify function
// served at /api/dash_ask, same contract as api/dash_ask.js. Set the Anthropic key in the site's environment variables.
import core from "../../api/_dashask.js";

export default async (req) => {
  const headers = { "content-type": "application/json", "cache-control": "no-store" };
  const send = (status, obj) => new Response(JSON.stringify(obj), { status, headers });
  if (req.method !== "POST") return send(405, { error: "POST a question" });
  if (!core.sameOrigin(req.headers.get("origin"), req.headers.get("x-forwarded-host") || req.headers.get("host"))) return send(403, { error: "Ask only answers this site's pages." });
  let body = {};
  try { body = await req.json(); } catch (e) { body = {}; }
  try {
    return send(200, await core.askTile(body));
  } catch (e) {
    return send(e.status || 500, { error: core.publicError(e) });
  }
};

export const config = { path: "/api/dash_ask" };
"""

# one per live.dialect, spliced into DASH_SQL_JS at __ADAPTER__
DASH_ADAPTERS_JS = {
    "postgres": r"""// ---- Postgres (Neon, Supabase, RDS, Aurora, AlloyDB, Timescale...) through node-postgres: a READ ONLY transaction
// with a statement timeout. TLS as the URL says (sslmode=require / verify-full).
const { Pool, types: pgTypes } = require("pg");
pgTypes.setTypeParser(20, num); pgTypes.setTypeParser(1700, num);                 // int8, numeric
[1082, 1114, 1184].forEach((oid) => pgTypes.setTypeParser(oid, iso));            // date, timestamp, timestamptz
const PG_TIME = new Set([1082, 1114, 1184]), PG_NUMBER = new Set([20, 21, 23, 26, 700, 701, 790, 1700]);
let pool = null;
const ADAPTER = {
  ident: (n) => '"' + String(n).replace(/"/g, '""') + '"',
  table: (t) => t.split(".").map(ADAPTER.ident).join("."),
  since: (c, p) => `${c} >= {${p}}::date`,
  until: (c, p) => `${c} < ({${p}}::date + 1)`,
  async run(sql, params) {
    const values = [];
    sql = sql.replace(/\{(from|to)\}/g, (_, p) => { values.push(params[p]); return "$" + values.length; });
    pool = pool || new Pool({ connectionString: env(CONFIG.connection.url_env_var, true), max: 2, idleTimeoutMillis: 10000, connectionTimeoutMillis: 8000 });
    const client = await pool.connect();
    try {
      await client.query("BEGIN READ ONLY");
      await client.query(`SET LOCAL statement_timeout = ${Math.round(CONFIG.statement_timeout_seconds * 1000)}`);
      const res = await client.query({ text: sql, values, rowMode: "array" });
      await client.query("COMMIT");
      const columns = res.fields.map((f) => f.name), types = {};
      res.fields.forEach((f, i) => {
        types[f.name] = PG_TIME.has(f.dataTypeID) ? "time" : PG_NUMBER.has(f.dataTypeID) ? "number" : "text";
        if (types[f.name] === "text") res.rows.forEach((r) => { if (r[i] !== null && typeof r[i] !== "string") r[i] = typeof r[i] === "object" ? JSON.stringify(r[i]) : String(r[i]); });
      });
      return { columns, types, rows: res.rows };
    } catch (e) {
      await client.query("ROLLBACK").catch(() => {});
      throw e;
    } finally {
      client.release();
    }
  },
};
""",
    "snowflake": r"""// ---- Snowflake through the SQL API (v2) with key-pair JWT auth: no driver needed. One statement per request
// (Snowflake's default MULTI_STATEMENT_COUNT=1); the dates are positional bindings. Read-only comes from the role.
const crypto = require("crypto");
function b64url(b) { return Buffer.from(b).toString("base64").replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_"); }
function signJwt(claims, pem) {  // RS256
  const head = b64url(JSON.stringify({ alg: "RS256", typ: "JWT" })), body = b64url(JSON.stringify(claims));
  return head + "." + body + "." + b64url(crypto.createSign("RSA-SHA256").update(head + "." + body).sign(pem.replace(/\\n/g, "\n")));
}
async function fetchJson(url, opts, what) {
  const ctl = new AbortController(), timer = setTimeout(() => ctl.abort(), (CONFIG.statement_timeout_seconds + 15) * 1000);
  try {
    const r = await fetch(url, { ...opts, signal: ctl.signal }), text = await r.text();
    let d; try { d = text ? JSON.parse(text) : {}; } catch (e) { d = { message: text.slice(0, 200) }; }
    if (r.status >= 400) throw new Error(`${what}: ${(d.error && (d.error.message || d.error)) || d.message || d.error_description || r.status}`);
    return { status: r.status, d };
  } finally { clearTimeout(timer); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const SF_SIMPLE = /^[A-Za-z_][A-Za-z0-9_$]*$/;
function sfAccountForJwt(a) {  // uppercase; org-account names keep their hyphen, a locator drops its region (xy12345.us-east-1 -> XY12345)
  a = a.toUpperCase().replace(/\.SNOWFLAKECOMPUTING\.COM$/, "");
  return /^[A-Z0-9_]+-[A-Z0-9_]+$/.test(a) ? a : a.split(".")[0];
}
let sfKey = null;
function sfJwt(c) {
  const pem = env(c.private_key_env_var, true).replace(/\\n/g, "\n");
  if (!sfKey || sfKey.pem !== pem) {
    const der = crypto.createPublicKey(pem).export({ type: "spki", format: "der" });
    sfKey = { pem, fp: "SHA256:" + crypto.createHash("sha256").update(der).digest("base64") };
  }
  const acct = sfAccountForJwt(c.account), user = c.user.toUpperCase(), now = Math.floor(Date.now() / 1000);
  return signJwt({ iss: `${acct}.${user}.${sfKey.fp}`, sub: `${acct}.${user}`, iat: now, exp: now + 3540 }, pem);
}
function sfValue(v, t) {
  if (v === null || v === undefined) return null;
  switch (t) {
    case "fixed": case "real": return num(v);
    case "date": return iso(Number(v) * 86400);
    case "timestamp_ntz": case "timestamp_ltz": case "timestamp_tz": return iso(Number(String(v).split(" ")[0]));  // epoch seconds (TZ adds " <offset+1440>")
    case "time": { const s = Math.floor(Number(v)); return [s / 3600, (s % 3600) / 60, s % 60].map((x) => String(Math.floor(x)).padStart(2, "0")).join(":"); }
    default: return String(v);
  }
}
const ADAPTER = {
  ident: (n) => SF_SIMPLE.test(n) ? n : '"' + String(n).replace(/"/g, '""') + '"',   // unquoted names fold to upper case, as tables usually are
  table: (t) => t.split(".").map(ADAPTER.ident).join("."),
  since: (c, p) => `${c} >= {${p}}::DATE`,
  until: (c, p) => `${c} < DATEADD(day, 1, {${p}}::DATE)`,
  async run(sql, params) {
    const c = CONFIG.connection, bindings = {};
    let n = 0;
    sql = sql.replace(/\{(from|to)\}/g, (_, p) => { n++; bindings[String(n)] = { type: "TEXT", value: params[p] }; return "?"; });
    const base = c._base || `https://${c.host || c.account.toLowerCase() + ".snowflakecomputing.com"}`;
    const headers = { authorization: "Bearer " + sfJwt(c), "content-type": "application/json", accept: "application/json",
                      "user-agent": "static-site-dashboard/1.0", "x-snowflake-authorization-token-type": "KEYPAIR_JWT" };
    const body = { statement: sql, timeout: CONFIG.statement_timeout_seconds, bindings };
    for (const [k, f] of [["warehouse", "warehouse"], ["role", "role"], ["database", "database"], ["schema", "schema_name"]]) if (c[f]) body[k] = c[f];
    let r = await fetchJson(`${base}/api/v2/statements?requestId=${crypto.randomUUID()}&nullable=true`, { method: "POST", headers, body: JSON.stringify(body) }, "Snowflake");
    const deadline = Date.now() + (CONFIG.statement_timeout_seconds + 10) * 1000;
    while (r.status === 202 || r.status === 429) {  // still running: poll the statement
      if (Date.now() > deadline) throw new Error("Snowflake: the query is still running past statement_timeout_seconds");
      await sleep(700);
      r = await fetchJson(base + r.d.statementStatusUrl, { headers }, "Snowflake");
    }
    const meta = r.d.resultSetMetaData, rowType = meta.rowType.map((f) => f.type.toLowerCase());
    let data = r.d.data || [];
    for (let p = 1; p < (meta.partitionInfo || []).length; p++) {  // further partitions: data only
      const more = await fetchJson(`${base}/api/v2/statements/${r.d.statementHandle}?partition=${p}`, { headers }, "Snowflake");
      data = data.concat(more.d.data || []);
    }
    const columns = meta.rowType.map((f) => f.name), types = {};
    rowType.forEach((t, i) => { types[columns[i]] = /^(fixed|real)$/.test(t) ? "number" : /^(date|timestamp_)/.test(t) ? "time" : "text"; });
    return { columns, types, rows: data.map((row) => row.map((v, i) => sfValue(v, rowType[i]))) };
  },
};
""",
    "bigquery": r"""// ---- BigQuery through the REST API (jobs.query) with the service account's self-signed JWT (read-only scope):
// no client library needed. maximumBytesBilled stops a query that would scan more than the cap.
const crypto = require("crypto");
function b64url(b) { return Buffer.from(b).toString("base64").replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_"); }
function signJwt(claims, pem) {  // RS256
  const head = b64url(JSON.stringify({ alg: "RS256", typ: "JWT" })), body = b64url(JSON.stringify(claims));
  return head + "." + body + "." + b64url(crypto.createSign("RSA-SHA256").update(head + "." + body).sign(pem.replace(/\\n/g, "\n")));
}
async function fetchJson(url, opts, what) {
  const ctl = new AbortController(), timer = setTimeout(() => ctl.abort(), (CONFIG.statement_timeout_seconds + 15) * 1000);
  try {
    const r = await fetch(url, { ...opts, signal: ctl.signal }), text = await r.text();
    let d; try { d = text ? JSON.parse(text) : {}; } catch (e) { d = { message: text.slice(0, 200) }; }
    if (r.status >= 400) throw new Error(`${what}: ${(d.error && (d.error.message || d.error)) || d.message || d.error_description || r.status}`);
    return { status: r.status, d };
  } finally { clearTimeout(timer); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const BQ_NUMBER = /^(INTEGER|INT64|FLOAT|FLOAT64|NUMERIC|BIGNUMERIC)$/, BQ_TIME = /^(TIMESTAMP|DATE|DATETIME)$/;
let bqKey = null;
function bqToken(c) {
  const raw = env(c.credentials_env_var, true);
  if (!bqKey || bqKey.raw !== raw) {
    let k; try { k = JSON.parse(raw); } catch (e) { throw new Error(`${c.credentials_env_var} isn't a service account JSON key`); }
    bqKey = { raw, email: k.client_email, pem: k.private_key, kid: k.private_key_id };
  }
  const now = Math.floor(Date.now() / 1000);
  return signJwt({ iss: bqKey.email, sub: bqKey.email, aud: "https://bigquery.googleapis.com/", iat: now, exp: now + 3600 }, bqKey.pem);
}
const ADAPTER = {
  ident: (n) => "`" + String(n).replace(/`/g, "\\`") + "`",
  table: (t) => "`" + t.replace(/`/g, "") + "`",
  since: (c, p) => `CAST(${c} AS DATE) >= @${p}`,   // works for DATE, DATETIME and TIMESTAMP columns alike
  until: (c, p) => `CAST(${c} AS DATE) <= @${p}`,
  async run(sql, params) {
    const c = CONFIG.connection, base = c._base || "https://bigquery.googleapis.com";
    const headers = { authorization: "Bearer " + bqToken(c), "content-type": "application/json" };
    const timeoutMs = CONFIG.statement_timeout_seconds * 1000;
    const body = { query: sql, useLegacySql: false, parameterMode: "NAMED", maximumBytesBilled: String(c.max_bytes_billed || 10000000000),
                   timeoutMs, formatOptions: { useInt64Timestamp: true },
                   queryParameters: Object.keys(params).map((k) => ({ name: k, parameterType: { type: "DATE" }, parameterValue: { value: params[k] } })) };
    if (c.location) body.location = c.location;
    let { d } = await fetchJson(`${base}/bigquery/v2/projects/${encodeURIComponent(c.project)}/queries`, { method: "POST", headers, body: JSON.stringify(body) }, "BigQuery");
    const ref = d.jobReference || {}, deadline = Date.now() + timeoutMs + 10000;
    const page = (token) => {
      const q = new URLSearchParams({ timeoutMs: String(Math.min(timeoutMs, 10000)), formatOptions_useInt64Timestamp: "true" });
      if (ref.location) q.set("location", ref.location);
      if (token) q.set("pageToken", token);
      return fetchJson(`${base}/bigquery/v2/projects/${encodeURIComponent(ref.projectId || c.project)}/queries/${encodeURIComponent(ref.jobId)}?${q}`, { headers }, "BigQuery");
    };
    while (!d.jobComplete) {
      if (Date.now() > deadline) throw new Error("BigQuery: the query is still running past statement_timeout_seconds");
      d = (await page()).d;
    }
    const fields = d.schema.fields, kinds = fields.map((f) => f.mode === "REPEATED" || f.type === "RECORD" || f.type === "STRUCT" ? "json" : f.type);
    let rows = d.rows || [], token = d.pageToken;
    while (token && rows.length <= CONFIG.max_rows) { const more = (await page(token)).d; rows = rows.concat(more.rows || []); token = more.pageToken; }
    const columns = fields.map((f) => f.name), types = {};
    kinds.forEach((k, i) => { types[columns[i]] = BQ_NUMBER.test(k) ? "number" : BQ_TIME.test(k) ? "time" : "text"; });
    return { columns, types, rows: rows.map((r) => r.f.map((cell, i) => {
      const v = cell.v, k = kinds[i];
      if (v === null || v === undefined) return null;
      if (k === "TIMESTAMP") return iso(Number(v) / 1000);   // int64 microseconds (useInt64Timestamp)
      if (BQ_TIME.test(k)) return iso(v);
      if (BQ_NUMBER.test(k)) return num(v);
      return k === "json" ? JSON.stringify(v) : String(v);
    })) };
  },
};
""",
    "databricks": r"""// ---- Databricks SQL warehouse through the Statement Execution API: no driver needed. A token (or OAuth M2M for a
// service principal), named :from / :to parameters typed DATE, and on_wait_timeout CANCEL so a slow query stops.
const crypto = require("crypto");
function b64url(b) { return Buffer.from(b).toString("base64").replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_"); }
function signJwt(claims, pem) {  // RS256
  const head = b64url(JSON.stringify({ alg: "RS256", typ: "JWT" })), body = b64url(JSON.stringify(claims));
  return head + "." + body + "." + b64url(crypto.createSign("RSA-SHA256").update(head + "." + body).sign(pem.replace(/\\n/g, "\n")));
}
async function fetchJson(url, opts, what) {
  const ctl = new AbortController(), timer = setTimeout(() => ctl.abort(), (CONFIG.statement_timeout_seconds + 15) * 1000);
  try {
    const r = await fetch(url, { ...opts, signal: ctl.signal }), text = await r.text();
    let d; try { d = text ? JSON.parse(text) : {}; } catch (e) { d = { message: text.slice(0, 200) }; }
    if (r.status >= 400) throw new Error(`${what}: ${(d.error && (d.error.message || d.error)) || d.message || d.error_description || r.status}`);
    return { status: r.status, d };
  } finally { clearTimeout(timer); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const DB_NUMBER = /^(BYTE|SHORT|INT|LONG|FLOAT|DOUBLE|DECIMAL)$/, DB_TIME = /^(DATE|TIMESTAMP|TIMESTAMP_NTZ)$/;
let dbTok = null;
async function dbToken(c, base) {
  if (!c.client_id_env_var) return env(c.token_env_var, true);
  if (dbTok && dbTok.exp > Date.now() + 60000) return dbTok.value;
  const basic = Buffer.from(env(c.client_id_env_var, true) + ":" + env(c.client_secret_env_var, true)).toString("base64");
  const { d } = await fetchJson(`${base}/oidc/v1/token`, { method: "POST", headers: { authorization: "Basic " + basic, "content-type": "application/x-www-form-urlencoded" },
                                                          body: "grant_type=client_credentials&scope=all-apis" }, "Databricks OAuth");
  dbTok = { value: d.access_token, exp: Date.now() + (d.expires_in || 3600) * 1000 };
  return dbTok.value;
}
const ADAPTER = {
  ident: (n) => "`" + String(n).replace(/`/g, "``") + "`",
  table: (t) => t.split(".").map(ADAPTER.ident).join("."),
  since: (c, p) => `${c} >= :${p}`,
  until: (c, p) => `${c} < date_add(:${p}, 1)`,
  async run(sql, params) {
    const c = CONFIG.connection, base = c._base || "https://" + c.host.replace(/^https?:\/\//, "").replace(/\/$/, "");
    const headers = { authorization: "Bearer " + await dbToken(c, base), "content-type": "application/json" };
    const body = { warehouse_id: c.warehouse_id, statement: sql, disposition: "INLINE", format: "JSON_ARRAY",
                   wait_timeout: Math.min(50, Math.max(5, CONFIG.statement_timeout_seconds)) + "s", on_wait_timeout: "CANCEL",
                   parameters: Object.keys(params).map((k) => ({ name: k, value: params[k], type: "DATE" })) };
    if (c.catalog) body.catalog = c.catalog;
    if (c.schema_name) body.schema = c.schema_name;
    let { d } = await fetchJson(`${base}/api/2.0/sql/statements`, { method: "POST", headers, body: JSON.stringify(body) }, "Databricks");
    const deadline = Date.now() + (CONFIG.statement_timeout_seconds + 10) * 1000;
    while (d.status && (d.status.state === "PENDING" || d.status.state === "RUNNING")) {
      if (Date.now() > deadline) throw new Error("Databricks: the query is still running past statement_timeout_seconds");
      await sleep(700);
      d = (await fetchJson(`${base}/api/2.0/sql/statements/${d.statement_id}`, { headers }, "Databricks")).d;
    }
    if (d.status.state !== "SUCCEEDED") throw new Error(`Databricks: ${(d.status.error && d.status.error.message) || d.status.state}`);
    const cols = d.manifest.schema.columns, kinds = cols.map((x) => x.type_name);
    let res = d.result || {}, data = res.data_array || [];
    while (res.next_chunk_internal_link && data.length <= CONFIG.max_rows) {
      res = (await fetchJson(base + res.next_chunk_internal_link, { headers }, "Databricks")).d;
      data = data.concat(res.data_array || []);
    }
    const columns = cols.map((x) => x.name), types = {};
    kinds.forEach((k, i) => { types[columns[i]] = DB_NUMBER.test(k) ? "number" : DB_TIME.test(k) ? "time" : "text"; });
    return { columns, types, rows: data.map((row) => row.map((v, i) => v === null ? null : DB_TIME.test(kinds[i]) ? iso(v) : DB_NUMBER.test(kinds[i]) ? num(v) : String(v))) };
  },
};
""",
    "clickhouse": r"""// ---- ClickHouse (Cloud or self-hosted) over its HTTPS interface. The query runs with readonly=2 (reads only) and
// max_execution_time; the dates go in as typed query parameters ({from:Date}). A user the server already makes
// read-only (readonly=1) can't change settings, so then the query is sent again without them.
const CH_NUMBER = /^(U?Int\d+|Float\d+|Decimal)/, CH_TIME = /^(Date|DateTime)/;
function chType(t) { t = t.replace(/^(Nullable|LowCardinality)\((.*)\)$/, "$2").replace(/^(Nullable|LowCardinality)\((.*)\)$/, "$2"); return CH_TIME.test(t) ? "time" : CH_NUMBER.test(t) ? "number" : t === "Bool" ? "bool" : "text"; }
const ADAPTER = {
  ident: (n) => "`" + String(n).replace(/\\/g, "\\\\").replace(/`/g, "\\`") + "`",
  table: (t) => t.split(".").map(ADAPTER.ident).join("."),
  since: (c, p) => `${c} >= {${p}:Date}`,
  until: (c, p) => `${c} < {${p}:Date} + 1`,
  async run(sql, params) {
    const c = CONFIG.connection, url = new URL(c.url);
    const base = { default_format: "JSONCompact" };
    if (c.database) base.database = c.database;
    Object.keys(params).forEach((k) => { base["param_" + k] = params[k]; });
    const settings = { readonly: "2", max_execution_time: String(CONFIG.statement_timeout_seconds), date_time_output_format: "iso",
                       output_format_json_quote_64bit_integers: "0", output_format_json_quote_decimals: "0" };
    const headers = { "content-type": "text/plain", "X-ClickHouse-User": c.user || "default" };
    const pw = env(c.password_env_var, false); if (pw) headers["X-ClickHouse-Key"] = pw;
    const post = async (qs) => {
      const u = new URL(url); Object.entries(qs).forEach(([k, v]) => u.searchParams.set(k, v));
      const ctl = new AbortController(), timer = setTimeout(() => ctl.abort(), (CONFIG.statement_timeout_seconds + 10) * 1000);
      try { const r = await fetch(u, { method: "POST", headers, body: sql, signal: ctl.signal }); return { status: r.status, text: await r.text() }; }
      finally { clearTimeout(timer); }
    };
    let r = await post({ ...base, ...settings });
    if (r.status !== 200 && /Code: 164\b/.test(r.text)) r = await post(base);  // already read-only on the server side
    if (r.status !== 200) throw new Error(r.text.split("\n")[0].replace(/\(version [^)]*\)/, "").trim());
    const d = JSON.parse(r.text), columns = d.meta.map((m) => m.name), types = {}, kinds = d.meta.map((m) => chType(m.type));
    d.meta.forEach((m, i) => { types[m.name] = kinds[i] === "bool" ? "text" : kinds[i]; });
    const rows = d.data.map((row) => row.map((v, i) => kinds[i] === "time" ? iso(v) : kinds[i] === "number" ? num(v) : v === null ? null
                                                      : kinds[i] === "bool" ? String(v) : typeof v === "object" ? JSON.stringify(v) : String(v)));
    return { columns, types, rows };
  },
};
""",
}


def dashboard_preview_assets() -> Dict[str, str]:
    """Files next to template.html.j2 that let a browser render a dashboard preview without Python (the DCC agent's preview):
    dashboard.js (the page script) and dashboard_defaults.json (what model_dump fills in for the config, each tile and filter)."""
    def defaults(model, skip=()):
        return {k: (f.default.model_dump() if hasattr(f.default, "model_dump") else f.default)
                for k, f in model.model_fields.items() if k not in skip and not f.is_required() and f.default is not None}
    return {"dashboard.js": DASHBOARD_JS,
            "dashboard_defaults.json": json.dumps({"config": defaults(DashboardConfig, ("tiles", "filters", "live")),
                                                   "tile": defaults(DashboardTile), "filter": defaults(DashboardFilter)},
                                                  indent=2, sort_keys=True) + "\n"}


WORKBOOK_JS = r"""// static_site workbook: a spreadsheet-style view of one dataset. The rows ship as data.parquet next to the page and every
// view (formula columns, filters, grouping with subtotals, sorting, the chart) is a SQL query run in the browser by DuckDB-WASM.
// The whole view lives in the URL (#v=...), so a link is a saved analysis. Nothing is written anywhere.
(function () {
  "use strict";
  var CFG = JSON.parse(document.getElementById("wbcfg").textContent || "{}");
  var root = document.getElementById("wb");
  var DUCKDB = "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.32.0/+esm";
  var CHARTJS = "https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js";
  var ROWH = 30, BLOCK = 200, MAXH = 9000000, PALETTE = window.SITE_COLORS || ["#4f46e5", "#e4572e", "#17a398", "#d4a72c", "#8e5bd8", "#2f80ed", "#e86fa6", "#6c8d2f", "#c06c3e", "#5f6b7a"];
  var UNITS = ["second", "minute", "hour", "day", "week", "month", "quarter", "year"];
  var conn = null, DB = null, BASE = [], BASE0 = [], SRC = "base", TYPES = {}, SQL = {}, ERR = {}, epoch = 0, chart = null, RNG = {};

  // ------------------------------------------------------------------ state (all of it in the URL)
  function initial() {
    var st = {
      f: (CFG.formulas || []).map(function (x) { return {n: x.name, x: x.formula}; }),
      o: (CFG.columns || []).slice(), h: (CFG.hidden || []).slice(), r: Object.assign({}, CFG.labels || {}),
      q: {}, g: (CFG.group_by || []).slice(), a: Object.assign({}, CFG.summarize || {}),
      s: CFG.sort_by ? {c: CFG.sort_by, d: CFG.sort !== "asc"} : null,
      c: chartInit(CFG.chart),
      x: {prof: CFG.profile !== false}
    };
    if (CFG.pivot) { st.m = CFG.mode === "sql" ? "grid" : CFG.mode || "grid"; st.p = pivotInit(CFG.pivot); }
    if (CFG.formatting) st.cf = JSON.parse(JSON.stringify(CFG.formatting));
    if (CFG.sql) { st.m = CFG.mode || st.m || "grid"; st.sq = CFG.sql.query || ""; }
    if (CFG.tables) st.j = joinsInit(CFG.joins);  // each only with its option: older views and links stay as they were
    return st;
  }
  function chartInit(c) { return c ? {k: c.kind || "bar", x: c.x, b: c.bucket || "day", y: c.value || "", a: c.agg || "count", g: c.group || ""} : null; }
  function joinsInit(js) { return (js || []).map(function (j) { return {t: j.table, on: Object.keys(j.on).map(function (k) { return [k, j.on[k]]; }), h: j.how || "left"}; }); }
  // A YAML view: the starting view with the view's changes.
  function viewState(v) {
    var st = initial();
    if (v.columns) st.o = v.columns.slice();
    if (v.hidden) st.h = v.hidden.slice();
    if (v.labels) Object.assign(st.r, v.labels);
    (v.formulas || []).forEach(function (x) { if (!st.f.some(function (f) { return f.n === x.name; })) st.f.push({n: x.name, x: x.formula}); });
    if (v.filters) Object.keys(v.filters).forEach(function (c) {
      var x = v.filters[c];
      if (x && typeof x === "object" && !Array.isArray(x)) {
        if (x.min != null || x.max != null) st.q[c] = {lo: x.min != null ? String(x.min) : "", hi: x.max != null ? String(x.max) : ""};
        else if (x.from || x.to) st.q[c] = {from: x.from || "", to: x.to || ""};
        else if (x.contains) st.q[c] = {s: String(x.contains)};
      } else st.q[c] = {v: (Array.isArray(x) ? x : [x]).map(function (y) { return y === null ? null : String(y); })};
    });
    if (v.group_by) st.g = v.group_by.slice();
    if (v.summarize) st.a = Object.assign({}, v.summarize);
    if (v.sort_by) st.s = {c: v.sort_by, d: v.sort !== "asc"};
    if (v.chart) st.c = chartInit(v.chart);
    if (v.pivot && st.p) st.p = pivotInit(v.pivot);
    if (v.query != null && CFG.sql) st.sq = v.query;
    if (v.joins && CFG.tables) st.j = joinsInit(v.joins);
    if (v.formatting) st.cf = JSON.parse(JSON.stringify(v.formatting));
    st.m = v.mode || (v.query && CFG.sql ? "sql" : v.pivot && st.p ? "pivot" : st.m);
    if (st.m === undefined) delete st.m;
    st.vn = v.name;
    return st;
  }
  function pivotInit(P) {
    P = P || {};
    return {r: (P.rows || []).slice(), c: (P.columns || []).slice(), v: (P.values || [{agg: "count"}]).map(function (v) { return {c: v.column || "", a: v.agg || "count"}; }),
            rt: P.row_totals !== false, ct: P.column_totals !== false, cl: [], s: null};
  }
  function fromHash() {
    var m = /[#&]v=([^&]+)/.exec(location.hash);
    if (!m) return null;
    try { return JSON.parse(decodeURIComponent(escape(atob(decodeURIComponent(m[1]).replace(/-/g, "+").replace(/_/g, "/"))))); } catch (e) { return null; }
  }
  function fromViewHash() {
    var m = /[#&]view=([^&]+)/.exec(location.hash), name = m && decodeURIComponent(m[1]);
    var v = name && (CFG.views || []).filter(function (x) { return x.name === name; })[0];
    return v ? viewState(v) : null;
  }
  var S = fromViewHash() || Object.assign(initial(), fromHash() || {});
  function enc(st) { return btoa(unescape(encodeURIComponent(JSON.stringify(st)))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, ""); }
  function save() {
    try { history.replaceState(null, "", location.pathname + location.search + "#v=" + enc(S)); } catch (e) {}  // sandboxed previews refuse URL changes
  }

  // ------------------------------------------------------------------ helpers
  function el(tag, cls, html) { var e = document.createElement(tag); if (cls) e.className = cls; if (html != null) e.innerHTML = html; return e; }
  function esc(v) { return String(v).replace(/[&<>"']/g, function (c) { return {"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]; }); }
  // ---- sqlgen:begin -- pure SQL builders (no DOM, no state): the tests run this block under node and the SQL in DuckDB
  function qi(n) { return '"' + String(n).replace(/"/g, '""') + '"'; }
  function ql(v) { return "'" + String(v).replace(/'/g, "''") + "'"; }
  // A pivot level as SQL: {expr, time}; its key comes out as epoch ms (time) or text, so it travels to JS and back as a literal.
  function keyOut(dm) { return dm.time ? "epoch_ms(" + dm.expr + ")" : "CAST(" + dm.expr + " AS VARCHAR)"; }
  function keyEq(col, dm, v) { return v === null || v === undefined ? col + " IS NULL" : dm.time ? col + " = " + Number(v) : col + " = " + ql(v); }
  // Pivot step 1: the column keys, the most frequent maxCols combinations of the column levels, in key order, with the total count.
  // o: {src: "WITH d AS (...) ", where: " WHERE ..." or "", cols: [{expr, time}], maxCols}
  function pivotKeysSql(o) {
    var ks = o.cols.map(function (dm, j) { return keyOut(dm) + " AS __k" + j; });
    return o.src + ", __keys AS (SELECT " + ks.join(", ") + ", COUNT(*) AS __n FROM d" + o.where + " GROUP BY ALL) " +
      "SELECT *, (SELECT COUNT(*) FROM __keys) AS __total FROM (SELECT * FROM __keys ORDER BY __n DESC" +
      o.cols.map(function (_, j) { return ", __k" + j + " NULLS LAST"; }).join("") + " LIMIT " + Math.max(1, o.maxCols | 0) + ") ORDER BY " +
      o.cols.map(function (_, j) { return "__k" + j + " NULLS LAST"; }).join(", ");
  }
  // Pivot step 2: one row per row-level combination plus ROLLUP subtotals and the grand total (__g<i> = 1 where level i is rolled
  // up), one cell per (column key, value) by conditional aggregation (__x<key>_<value>) and a row total per value (__t<value>).
  // o adds {rows: [{expr, time}], vals: [{c, a, kind}], maxRows}; keys: [[value per column level], ...] from step 1.
  function pivotSql(o, keys) {
    var sel = [];
    o.rows.forEach(function (dm, i) { sel.push(keyOut(dm) + " AS __r" + i); });
    o.cols.forEach(function (dm, j) { sel.push(keyOut(dm) + " AS __c" + j); });
    o.vals.forEach(function (v, i) {
      var c = qi(v.c);
      sel.push((v.a === "count" ? "1" : (v.a === "min" || v.a === "max") && v.kind === "time" ? "epoch_ms(CAST(" + c + " AS TIMESTAMP))" : c) + " AS __v" + i);
    });
    function agg(v, i, cond) {
      var x = cond ? "CASE WHEN " + cond + " THEN __v" + i + " END" : "__v" + i;
      var e = v.a === "count" ? "COUNT(" + x + ")" : v.a === "count_distinct" ? "COUNT(DISTINCT " + x + ")" : v.a.toUpperCase() + "(" + x + ")";
      return (v.a === "min" || v.a === "max") && v.kind === "text" ? "CAST(" + e + " AS VARCHAR)" : "CAST(" + e + " AS DOUBLE)";
    }
    var out = o.rows.map(function (_, i) { return "__r" + i; }).concat(o.rows.map(function (_, i) { return "GROUPING(__r" + i + ") AS __g" + i; }));
    (o.cols.length ? keys : []).forEach(function (k, ki) {
      var cond = o.cols.map(function (dm, j) { return keyEq("__c" + j, dm, k[j]); }).join(" AND ");
      o.vals.forEach(function (v, vi) { out.push(agg(v, vi, cond) + " AS __x" + ki + "_" + vi); });
    });
    o.vals.forEach(function (v, vi) { out.push(agg(v, vi, null) + " AS __t" + vi); });
    var rs = o.rows.map(function (_, i) { return "__r" + i; });
    return o.src + ", __p AS (SELECT " + sel.join(", ") + " FROM d" + o.where + ") SELECT " + out.join(", ") + " FROM __p" +
      (rs.length ? " GROUP BY ROLLUP(" + rs.join(", ") + ") ORDER BY " + rs.map(function (r, i) { return "__g" + i + " DESC"; }).concat(rs.map(function (r) { return r + " NULLS LAST"; })).join(", ") +
        " LIMIT " + ((o.maxRows | 0) + 1) : "");
  }
  // Conditional formatting: a cell's style from its column's rules (first matching op rule; a scale or bar over rng {lo, hi}).
  var TONE = {good: "#17803d", bad: "#b42318", warn: "#b45309", muted: "#6b7280", white: "#ffffff"};
  var TONEBG = {good: "#dcf5e3", bad: "#fde2e1", warn: "#fef3c7", muted: "rgba(127,127,127,.15)", white: "#ffffff"};
  var STOPS = {white: "#ffffff", good: "#57bb8a", bad: "#e67c73", warn: "#f6c26b", muted: "#c3c7ce", accent: getComputedStyle(document.documentElement).getPropertyValue("--accent").trim() || "#4f46e5"};
  function cfColor(c, bg) {
    if (!c) return null;
    if (c === "accent") return bg ? "color-mix(in srgb,var(--accent) 22%,transparent)" : "var(--accent-text)";
    return (bg ? TONEBG : TONE)[c] || (/^#([0-9a-f]{3}|[0-9a-f]{6})$/i.test(c) ? c : null);
  }
  function cfHit(r, v) {
    var none = v === null || v === undefined || v === "";
    if (r.op === "empty") return none;
    if (r.op === "not_empty") return !none;
    if (none || !r.op) return false;
    if (r.op === "contains") return String(v).toLowerCase().indexOf(String(r.value).toLowerCase()) >= 0;
    var x = Number(r.value);
    if (typeof v !== "number" || r.value === "" || r.value === null || isNaN(x)) {
      return r.op === "=" ? String(v) === String(r.value) : r.op === "!=" ? String(v) !== String(r.value) : false;
    }
    return r.op === ">" ? v > x : r.op === ">=" ? v >= x : r.op === "<" ? v < x : r.op === "<=" ? v <= x : r.op === "=" ? v === x : r.op === "!=" ? v !== x
      : r.op === "between" ? v >= x && v <= Number(r.value2) : false;
  }
  function rgbOf(c) {
    var h = (STOPS[c] || c || "").replace("#", "");
    if (h.length === 3) h = h.replace(/./g, "$&$&");
    return /^[0-9a-f]{6}$/i.test(h) ? [0, 2, 4].map(function (i) { return parseInt(h.slice(i, i + 2), 16); }) : null;
  }
  function scaleColor(stops, t) {
    var cs = stops.map(rgbOf).filter(Boolean); if (cs.length < 2) return null;
    t = Math.max(0, Math.min(1, t)); var seg = t * (cs.length - 1), i = Math.min(cs.length - 2, Math.floor(seg)), f = seg - i;
    return "rgb(" + [0, 1, 2].map(function (k) { return Math.round(cs[i][k] + (cs[i + 1][k] - cs[i][k]) * f); }).join(",") + ")";
  }
  function cfStyle(rules, v, rng) {
    var bg = null, fg = null, img = null, hit = null;
    (rules || []).forEach(function (r) {
      if (r.scale && typeof v === "number" && rng && rng.hi != null) bg = rng.hi > rng.lo ? scaleColor(r.scale, (v - rng.lo) / (rng.hi - rng.lo)) : scaleColor(r.scale, 1);
      else if (r.bar && typeof v === "number" && rng && rng.hi != null) {
        var lo = Math.min(0, rng.lo), hi = Math.max(0, rng.hi), a = hi > lo ? (Math.min(v, 0) - lo) / (hi - lo) * 100 : 0, b = hi > lo ? (Math.max(v, 0) - lo) / (hi - lo) * 100 : 0;
        var col = r.bar === "accent" || !r.bar ? "color-mix(in srgb,var(--accent) 30%,transparent)" : (cfColor(r.bar, true) || r.bar);
        img = "linear-gradient(90deg,transparent " + a.toFixed(1) + "%," + col + " " + a.toFixed(1) + "%," + col + " " + b.toFixed(1) + "%,transparent " + b.toFixed(1) + "%)";
      } else if (r.op && !hit && cfHit(r, v)) hit = r;
    });
    if (hit) { bg = cfColor(hit.background, true) || bg; fg = cfColor(hit.color, false); }
    return (bg ? "background-color:" + bg + ";" : "") + (img ? "background-image:" + img + ";" : "") + (fg ? "color:" + fg + ";font-weight:600;" : "");
  }
  // SQL mode runs one read-only statement: a query (SELECT, WITH, FROM, VALUES, PIVOT, SUMMARIZE, DESCRIBE, ...), nothing that writes,
  // attaches, installs or sets. Returns an error message, or null. Comments and quoted text are ignored when looking.
  function sqlCheck(text) {
    var bare = String(text || "").replace(/--[^\n]*/g, " ").replace(/\/\*[\s\S]*?\*\//g, " ").replace(/'(?:[^']|'')*'/g, "''").replace(/"(?:[^"]|"")*"/g, '""').trim().replace(/;\s*$/, "");
    if (!bare) return "Write a query first.";
    if (bare.indexOf(";") >= 0) return "One statement at a time.";
    if (!/^\(*\s*(select|with|from|values|table|pivot|unpivot|summarize|describe|show)\b/i.test(bare)) return "Only queries run here (SELECT, WITH, FROM, PIVOT, SUMMARIZE, DESCRIBE…); the workbook is read-only.";
    var bad = /\b(insert|update|delete|merge|create|drop|alter|truncate|copy|attach|detach|install|load|pragma|set|reset|export|import|call|checkpoint|vacuum|use|begin|commit|rollback|grant)\b/i.exec(bare);
    return bad ? bad[1].toUpperCase() + " isn't allowed: the workbook is read-only." : null;
  }
  function sqlWrap(text, maxRows) { return "CREATE OR REPLACE TEMP TABLE wbsql AS SELECT * FROM (" + String(text).trim().replace(/;\s*$/, "") + "\n) LIMIT " + (maxRows | 0); }
  // The rows with their joins: base b, then each table as t1, t2... (LEFT or INNER, ANDed key pairs). A joined column is named
  // "<table>.<column>" and a later join may key on it. Keys of different types compare as text.
  // joins: [{t: table, on: [[left column, table column], ...], h: "left" | "inner"}]; cols: {base: [{name, type}], <table>: [...]}
  function joinSql(joins, cols) {
    var expr = {}, sel = ["b.*"], from = "base b";
    cols.base.forEach(function (c) { expr[c.name] = {sql: "b." + qi(c.name), type: c.type}; });
    joins.forEach(function (j, i) {
      var a = "t" + (i + 1), tc = cols[j.t] || [];
      var on = j.on.map(function (pr) {
        var l = expr[pr[0]], r = tc.filter(function (c) { return c.name === pr[1]; })[0];
        if (!l) throw new Error("no column " + pr[0] + " to join " + j.t + " on");
        if (!r) throw new Error(j.t + " has no column " + pr[1]);
        var rs = a + "." + qi(r.name);
        return String(l.type) === String(r.type) ? l.sql + " = " + rs : "CAST(" + l.sql + " AS VARCHAR) = CAST(" + rs + " AS VARCHAR)";
      });
      from += (j.h === "inner" ? " INNER JOIN " : " LEFT JOIN ") + qi(j.t) + " " + a + " ON " + on.join(" AND ");
      tc.forEach(function (c) { var n = j.t + "." + c.name; sel.push(a + "." + qi(c.name) + " AS " + qi(n)); expr[n] = {sql: a + "." + qi(c.name), type: c.type}; });
    });
    return "SELECT " + sel.join(", ") + " FROM " + from;
  }
  // ---- sqlgen:end
  function kindOf(t) {
    t = String(t || "").toUpperCase();
    if (/^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|UHUGEINT|FLOAT|DOUBLE|REAL|DECIMAL)/.test(t)) return "num";
    if (/^(TIMESTAMP|DATE)/.test(t)) return "time";
    if (t === "BOOLEAN") return "bool";
    return "text";
  }
  function K(c) { return kindOf(TYPES[c]); }
  function label(c) { return S.r[c] || c; }
  function num(v) { return typeof v === "bigint" ? Number(v) : v; }
  function fmtTime(ms, unit) {
    var d = new Date(ms); if (isNaN(d)) return "";
    var iso = d.toISOString();
    if (unit === "year") return iso.slice(0, 4);
    if (unit === "month" || unit === "quarter") return iso.slice(0, 7);
    if (unit === "day" || unit === "week") return iso.slice(0, 10);
    return iso.slice(11, 19) === "00:00:00" ? iso.slice(0, 10) : iso.slice(0, 16).replace("T", " ");
  }
  function fmt(v, kind, unit) {
    if (v === null || v === undefined) return '<span class="wbnull">∅</span>';
    v = num(v);
    if (kind === "time") return esc(fmtTime(v, unit));
    if (typeof v === "number") return esc(Number.isInteger(v) ? v.toLocaleString() : v.toLocaleString(undefined, {maximumFractionDigits: 2}));
    if (typeof v === "boolean") return v ? "true" : "false";
    return esc(v);
  }
  function plain(v, kind, unit) { v = num(v); return v == null ? "" : kind === "time" ? fmtTime(v, unit) : String(v); }
  function query(sql) {
    return conn.query(sql).then(function (t) { return t.toArray().map(function (r) { return r.toJSON(); }); });
  }

  // ------------------------------------------------------------------ formulas: Sigma-style syntax compiled to DuckDB SQL
  var FN = {
    if: function (a) {
      if (a.length < 2) throw new Error("If(condition, then, [condition, then, ...] else)");
      var out = "CASE", i = 0;
      for (; i + 1 < a.length; i += 2) out += " WHEN " + a[i] + " THEN " + a[i + 1];
      return out + (i < a.length ? " ELSE " + a[i] : "") + " END";
    },
    coalesce: function (a) { return "COALESCE(" + a.join(", ") + ")"; }, zn: function (a) { return "COALESCE(" + a[0] + ", 0)"; },
    isnull: function (a) { return "(" + a[0] + " IS NULL)"; }, isnotnull: function (a) { return "(" + a[0] + " IS NOT NULL)"; },
    round: function (a) { return "ROUND(" + a[0] + ", " + (a[1] || "0") + ")"; },
    abs: 1, floor: 1, ceiling: "CEIL", sqrt: 1, power: 2, ln: 1, log10: 1, exp: 1, sign: 1,
    mod: function (a) { return "(" + a[0] + " % " + a[1] + ")"; },
    least: "*", greatest: "*",
    lower: 1, upper: 1, trim: 1, len: "LENGTH", left: 2, right: 2, replace: 3, concat: "*",
    mid: function (a) { return "SUBSTRING(" + a[0] + ", " + a[1] + (a[2] ? ", " + a[2] : "") + ")"; },
    contains: function (a) { return "CONTAINS(CAST(" + a[0] + " AS VARCHAR), " + a[1] + ")"; },
    startswith: function (a) { return "STARTS_WITH(CAST(" + a[0] + " AS VARCHAR), " + a[1] + ")"; },
    endswith: function (a) { return "SUFFIX(CAST(" + a[0] + " AS VARCHAR), " + a[1] + ")"; },
    splitpart: function (a) { return "SPLIT_PART(" + a[0] + ", " + a[1] + ", " + a[2] + ")"; },
    regexpmatch: function (a) { return "REGEXP_MATCHES(CAST(" + a[0] + " AS VARCHAR), " + a[1] + ")"; },
    regexpextract: function (a) { return "REGEXP_EXTRACT(CAST(" + a[0] + " AS VARCHAR), " + a[1] + (a[2] ? ", " + a[2] : "") + ")"; },
    text: function (a) { return "CAST(" + a[0] + " AS VARCHAR)"; },
    number: function (a) { return "TRY_CAST(" + a[0] + " AS DOUBLE)"; },
    date: function (a) { return "TRY_CAST(" + a[0] + " AS TIMESTAMP)"; },
    datediff: function (a, raw) { return "DATE_DIFF(" + unit(raw[0]) + ", " + a[1] + ", " + a[2] + ")"; },
    datetrunc: function (a, raw) { return "DATE_TRUNC(" + unit(raw[0]) + ", " + a[1] + ")"; },
    dateadd: function (a, raw) { return "(" + a[2] + " + (" + a[1] + ") * INTERVAL 1 " + JSON.parse(unit(raw[0]).replace(/'/g, '"')) + ")"; },
    datepart: function (a, raw) { return "DATE_PART(" + unit(raw[0]) + ", " + a[1] + ")"; },
    year: "YEAR", quarter: "QUARTER", month: "MONTH", day: "DAY", hour: "HOUR", minute: "MINUTE",
    weekday: "ISODOW", dayname: "DAYNAME", monthname: "MONTHNAME",
    now: function () { return "CAST(NOW() AS TIMESTAMP)"; }, today: function () { return "CURRENT_DATE"; }
  };
  function unit(tok) {
    var u = tok && tok.t === "str" ? tok.v.toLowerCase().replace(/s$/, "") : null;
    if (UNITS.indexOf(u) < 0) throw new Error('the first argument is a unit in quotes: "' + UNITS.join('", "') + '"');
    return ql(u);
  }
  function tokenize(src) {
    var out = [], i = 0, m;
    var re = {ws: /^\s+/, num: /^\d+(\.\d+)?/, str: /^"((?:[^"]|"")*)"|^'((?:[^']|'')*)'/, col: /^\[([^\]]+)\]/, id: /^[A-Za-z_][A-Za-z0-9_]*/,
              op: /^(<=|>=|!=|<>|=|<|>|\+|-|\*|\/|%|&|\(|\)|,)/};
    while (i < src.length) {
      var rest = src.slice(i);
      if ((m = re.ws.exec(rest))) { i += m[0].length; continue; }
      if ((m = re.num.exec(rest))) out.push({t: "num", v: m[0]});
      else if ((m = re.str.exec(rest))) out.push({t: "str", v: m[1] != null ? m[1].replace(/""/g, '"') : m[2].replace(/''/g, "'")});
      else if ((m = re.col.exec(rest))) out.push({t: "col", v: m[1]});
      else if ((m = re.id.exec(rest))) out.push({t: "id", v: m[0]});
      else if ((m = re.op.exec(rest))) out.push({t: "op", v: m[0]});
      else throw new Error("can't read " + JSON.stringify(rest.slice(0, 12)));
      i += m[0].length;
    }
    return out;
  }
  // compile(src, resolve): resolve(name) gives the SQL for a [column] reference.
  function compile(src, resolve) {
    var t = tokenize(src), p = 0;
    function peek(v) { return t[p] && (v === undefined || (t[p].t === "op" || t[p].t === "id") && t[p].v.toLowerCase() === v); }
    function eat(v) { if (!peek(v)) throw new Error("expected " + v + (t[p] ? " before " + JSON.stringify(t[p].v) : " at the end")); p++; }
    function orE() { var l = andE(); while (peek("or")) { p++; l = "(" + l + " OR " + andE() + ")"; } return l; }
    function andE() { var l = notE(); while (peek("and")) { p++; l = "(" + l + " AND " + notE() + ")"; } return l; }
    function notE() { if (peek("not")) { p++; return "(NOT " + notE() + ")"; } return cmpE(); }
    function cmpE() {
      var l = catE();
      while (t[p] && t[p].t === "op" && /^(=|!=|<>|<|>|<=|>=)$/.test(t[p].v)) { var o = t[p++].v; l = "(" + l + " " + (o === "!=" ? "<>" : o) + " " + catE() + ")"; }
      return l;
    }
    function catE() { var l = addE(); while (peek("&")) { p++; l = "CONCAT(" + l + ", " + addE() + ")"; } return l; }
    function addE() { var l = mulE(); while (peek("+") || peek("-")) { var o = t[p++].v; l = "(" + l + " " + o + " " + mulE() + ")"; } return l; }
    function mulE() {
      var l = unE();
      while (peek("*") || peek("/") || peek("%")) { var o = t[p++].v; var r = unE(); l = o === "/" ? "(CAST(" + l + " AS DOUBLE) / NULLIF(" + r + ", 0))" : "(" + l + " " + o + " " + r + ")"; }
      return l;
    }
    function unE() { if (peek("-")) { p++; return "(-" + unE() + ")"; } return prim(); }
    function prim() {
      var k = t[p];
      if (!k) throw new Error("the formula ends too soon");
      p++;
      if (k.t === "num") return k.v;
      if (k.t === "str") return ql(k.v);
      if (k.t === "col") return resolve(k.v);
      if (k.t === "op" && k.v === "(") { var e = orE(); eat(")"); return "(" + e + ")"; }
      if (k.t === "id") {
        var name = k.v.toLowerCase();
        if (name === "true" || name === "false") return name.toUpperCase();
        if (name === "null") return "NULL";
        if (!peek("(")) throw new Error("unknown name " + k.v + " (columns go in [brackets])");
        p++;
        var args = [], raw = [];
        if (!peek(")")) { do { raw.push(t[p]); args.push(orE()); } while (peek(",") && ++p); }
        eat(")");
        var f = FN[name];
        if (f === undefined) throw new Error("unknown function " + k.v + "()");
        if (typeof f === "function") return f(args, raw);
        var sqlName = typeof f === "string" && f !== "*" ? f : name.toUpperCase();
        if (typeof f === "number" && args.length !== f) throw new Error(k.v + "() takes " + f + " argument" + (f > 1 ? "s" : ""));
        return sqlName + "(" + args.join(", ") + ")";
      }
      throw new Error("unexpected " + JSON.stringify(k.v));
    }
    var out = orE();
    if (p < t.length) throw new Error("unexpected " + JSON.stringify(t[p].v));
    return out;
  }
  // SQL for every formula column (references to other formulas are inlined), and an error per broken one.
  function compileAll() {
    SQL = {}; ERR = {};
    var byName = {}; S.f.forEach(function (f) { byName[f.n] = f; });
    var baseNames = BASE.map(function (c) { return c.name; });
    function sqlOf(name, seen) {
      if (SQL[name]) return SQL[name];
      if (ERR[name]) throw new Error("[" + name + "] has an error");
      if (seen.indexOf(name) >= 0) throw new Error("[" + name + "] refers to itself");
      var src = compile(byName[name].x, function (ref) {
        if (byName[ref]) return "(" + sqlOf(ref, seen.concat([name])) + ")";
        if (baseNames.indexOf(ref) >= 0) return qi(ref);
        throw new Error("no column [" + ref + "]");
      });
      return (SQL[name] = src);
    }
    S.f.forEach(function (f) {
      try { sqlOf(f.n, []); } catch (e) { if (!(isSql() && /^no column|has an error$/.test(e.message))) ERR[f.n] = e.message; }  // a query result may not have a formula's columns
    });
  }
  function okFormulas() { return S.f.filter(function (f) { return SQL[f.n] && !ERR[f.n]; }); }
  function src() {
    var sel = BASE.map(function (c) { return qi(c.name); }).concat(okFormulas().map(function (f) { return "(" + SQL[f.n] + ") AS " + qi(f.n); }));
    return "WITH d AS (SELECT " + sel.join(", ") + " FROM " + SRC + ") ";
  }
  // Column types, including formulas; a formula DuckDB rejects gets its error shown and is left out.
  function describe() {
    compileAll();
    return query("DESCRIBE " + src() + "SELECT * FROM d").catch(function () {
      return S.f.reduce(function (pr, f) {
        return pr.then(function () {
          if (!SQL[f.n]) return;
          // SQL[f.n] already has other formulas inlined, so each one is checked against the base columns alone
          return query("DESCRIBE SELECT (" + SQL[f.n] + ") AS x FROM " + SRC).catch(function (e) { ERR[f.n] = cleanErr(e); delete SQL[f.n]; });
        });
      }, Promise.resolve()).then(function () { return query("DESCRIBE " + src() + "SELECT * FROM d"); });
    }).then(function (rows) {
      TYPES = {}; rows.forEach(function (r) { TYPES[r.column_name] = r.column_type; });
    });
  }
  function cleanErr(e) { return String(e && e.message || e).replace(/^.*?Error: /, "").split("\n")[0].slice(0, 220); }

  // ------------------------------------------------------------------ columns, filters, output expressions
  function allCols() { return BASE.map(function (c) { return c.name; }).concat(okFormulas().map(function (f) { return f.n; })); }
  function visible() {
    var all = allCols(), order = S.o.filter(function (c) { return all.indexOf(c) >= 0; });
    all.forEach(function (c) { if (order.indexOf(c) < 0) order.push(c); });
    return order.filter(function (c) { return S.h.indexOf(c) < 0; });
  }
  function out(c) {  // a column as JS-friendly output: times as epoch ms, exotic types as text
    var t = String(TYPES[c] || "").toUpperCase(), k = kindOf(t);
    if (k === "time") return "epoch_ms(CAST(" + qi(c) + " AS TIMESTAMP))";
    if (/^(DECIMAL|HUGEINT|UHUGEINT|UBIGINT)/.test(t)) return "CAST(" + qi(c) + " AS DOUBLE)";
    if (k === "text" && t !== "VARCHAR") return "CAST(" + qi(c) + " AS VARCHAR)";
    return qi(c);
  }
  function cond(c, f) {
    var col = qi(c);
    if (!f) return null;
    if (f.v && f.v.length) {
      var hasNull = f.v.indexOf(null) >= 0, vals = f.v.filter(function (v) { return v !== null; });
      var parts = []; if (vals.length) parts.push("CAST(" + col + " AS VARCHAR) IN (" + vals.map(ql).join(", ") + ")"); if (hasNull) parts.push(col + " IS NULL");
      return "(" + parts.join(" OR ") + ")";
    }
    var p = [];
    if (f.lo !== undefined && f.lo !== "") p.push(col + " >= " + Number(f.lo));
    if (f.hi !== undefined && f.hi !== "") p.push(col + " <= " + Number(f.hi));
    if (f.from) p.push("CAST(" + col + " AS TIMESTAMP) >= CAST(" + ql(f.from) + " AS TIMESTAMP)");
    if (f.to) p.push("CAST(" + col + " AS TIMESTAMP) < CAST(" + ql(f.to) + " AS TIMESTAMP) + INTERVAL 1 DAY");
    if (f.s) p.push("CONTAINS(LOWER(CAST(" + col + " AS VARCHAR)), " + ql(String(f.s).toLowerCase()) + ")");
    return p.length ? "(" + p.join(" AND ") + ")" : null;
  }
  function where(skip, extra) {
    var all = allCols(), c = Object.keys(S.q).filter(function (k) { return k !== skip && all.indexOf(k) >= 0; }).map(function (k) { return cond(k, S.q[k]); }).filter(Boolean);
    return (extra || []).concat(c).length ? " WHERE " + (extra || []).concat(c).join(" AND ") : "";
  }
  function orderBy() {
    if (!S.s || allCols().indexOf(S.s.c) < 0) return "";
    return " ORDER BY " + qi(S.s.c) + (S.s.d ? " DESC" : " ASC") + " NULLS LAST";
  }
  function groups() { return isPivot() ? [] : S.g.map(dimOf).filter(Boolean); }  // [{c, b, expr, time}] from S.g ("col" or "col:month")
  function dimOf(g) {
    var parts = String(g).split(":"), c = parts[0], b = parts[1] || "day";
    if (allCols().indexOf(c) < 0) return null;
    var time = K(c) === "time";
    return {c: c, b: time ? b : null, key: g, time: time, expr: time ? "DATE_TRUNC(" + ql(b) + ", CAST(" + qi(c) + " AS TIMESTAMP))" : qi(c)};
  }
  function isPivot() { return !!(CFG.pivot && S.p && S.m === "pivot"); }
  function isSql() { return !!(CFG.sql && S.m === "sql"); }
  function aggSql(c, a) {
    var col = qi(c);
    return {count_distinct: "COUNT(DISTINCT " + col + ")", sum: "SUM(" + col + ")", avg: "AVG(" + col + ")", min: "MIN(" + col + ")", max: "MAX(" + col + ")"}[a];
  }
  function aggOut(c, a) {  // aggregate expression as JS-friendly output
    var e = aggSql(c, a), k = K(c);
    if ((a === "min" || a === "max") && k === "time") return "epoch_ms(CAST(" + e + " AS TIMESTAMP))";
    if (a === "min" || a === "max") return k === "num" ? "CAST(" + e + " AS DOUBLE)" : "CAST(" + e + " AS VARCHAR)";
    return "CAST(" + e + " AS DOUBLE)";
  }
  function groupKeyCond(g, v) {
    if (v === null || v === undefined) return g.expr + " IS NULL";
    if (g.b) return "epoch_ms(" + g.expr + ") = " + Number(num(v));
    return "CAST(" + g.expr + " AS VARCHAR) = " + ql(String(num(v)));
  }

  // ------------------------------------------------------------------ layout
  var css = el("style", null, [
    ".wbbar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 10px}",
    ".wbbtn{border:1px solid var(--border);background:var(--card,var(--bg));color:var(--text);border-radius:8px;padding:6px 10px;font:inherit;font-size:13px;cursor:pointer}",
    ".wbbtn:hover{border-color:var(--accent)}.wbbtn.on{border-color:var(--accent);color:var(--accent-text)}",
    ".wbchip{display:inline-flex;align-items:center;gap:6px;background:color-mix(in srgb,var(--accent) 10%,transparent);color:var(--text);border-radius:999px;padding:4px 6px 4px 10px;font-size:12.5px;cursor:pointer}",
    ".wbchip b{font-weight:600}.wbchip i{font-style:normal;opacity:.6;padding:0 4px;border-radius:50%}.wbchip i:hover{opacity:1;background:var(--border)}",
    ".wbmeta{margin-left:auto;color:var(--muted);font-size:12.5px;white-space:nowrap}",
    ".wbsql[hidden],.wbpiv[hidden],.wberr[hidden],.wbchart[hidden]{display:none}",
    ".wberr{background:#fde8e8;color:#9b1c1c;border-radius:8px;padding:8px 12px;margin:0 0 10px;font-size:13px}",
    ".wbgrid{position:relative;overflow:auto;height:min(68vh,720px);border:1px solid var(--border);border-radius:10px;background:var(--card,var(--bg))}",
    ".wbgrid table{border-collapse:separate;border-spacing:0;table-layout:fixed;font-size:13px;min-width:100%}",
    ".wbgrid th{position:sticky;top:0;z-index:2;background:var(--card,var(--bg));text-align:left;font-weight:600;padding:0;border-bottom:1px solid var(--border);border-right:1px solid var(--border);height:34px}",
    ".wbgrid th .wbh{display:flex;align-items:center;gap:4px;padding:0 8px;height:34px;cursor:pointer;white-space:nowrap;overflow:hidden}",
    ".wbgrid th .wbh span{overflow:hidden;text-overflow:ellipsis;flex:1}.wbgrid th .wbh em{font-style:normal;color:var(--muted);font-size:11px}",
    ".wbgrid th.fx .wbh span:before{content:'ƒ ';color:var(--accent-text)}.wbgrid th.bad .wbh{color:#c0392b}",
    ".wbgrid td{padding:0 8px;height:" + (ROWH - 1) + "px;border-bottom:1px solid color-mix(in srgb,var(--border) 60%,transparent);border-right:1px solid color-mix(in srgb,var(--border) 60%,transparent);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}",
    ".wbgrid td.n{text-align:right;font-variant-numeric:tabular-nums}.wbgrid td.rn,.wbgrid th.rn{color:var(--muted);text-align:right;width:56px;font-size:11.5px;position:sticky;left:0;background:var(--card,var(--bg));z-index:1}",
    ".wbgrid th.rn{z-index:3}.wbgrid tr.sp td{border:0;padding:0}.wbnull{color:var(--muted);opacity:.6}",
    ".wbgrid tr.g td{font-weight:600;background:color-mix(in srgb,var(--accent) 5%,transparent);cursor:pointer}.wbgrid tr.g.l1 td{background:color-mix(in srgb,var(--accent) 3%,transparent)}",
    ".wbgrid tr.tot td{font-weight:700;background:color-mix(in srgb,var(--accent) 9%,transparent)}",
    ".wbgrid .tw{display:inline-block;width:14px;color:var(--muted)}.wbgrid a{color:var(--accent-text);text-decoration:none}.wbgrid a:hover{text-decoration:underline}",
    ".wbgrid tr.more td{color:var(--muted);font-style:italic}",
    ".wbpop{position:absolute;z-index:50;background:var(--card,var(--bg));color:var(--text);border:1px solid var(--border);border-radius:10px;box-shadow:0 8px 28px rgba(0,0,0,.18);padding:6px;min-width:200px;font-size:13px}",
    ".wbpop button.it{display:block;width:100%;text-align:left;border:0;background:none;color:inherit;font:inherit;padding:7px 10px;border-radius:6px;cursor:pointer}",
    ".wbpop button.it:hover{background:color-mix(in srgb,var(--accent) 10%,transparent)}.wbpop hr{border:0;border-top:1px solid var(--border);margin:4px 0}",
    ".wbpop .sub{color:var(--muted);font-size:11.5px;padding:4px 10px 2px;text-transform:uppercase;letter-spacing:.04em}",
    ".wbpop input[type=text],.wbpop input[type=number],.wbpop input[type=date],.wbpop textarea,.wbpop select{width:100%;box-sizing:border-box;border:1px solid var(--border);border-radius:6px;background:var(--bg);color:var(--text);font:inherit;padding:6px 8px;margin:3px 0}",
    ".wbpop textarea{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12.5px;min-height:70px}",
    ".wbpop .vals{max-height:240px;overflow:auto;margin:4px 0}.wbpop .vals label{display:flex;gap:8px;align-items:center;padding:3px 6px;cursor:pointer}.wbpop .vals label span{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.wbpop .vals em{font-style:normal;color:var(--muted);font-size:11.5px}",
    ".wbpop .row{display:flex;gap:6px;justify-content:flex-end;margin-top:6px}.wbpop .msg{font-size:12px;color:var(--muted);margin:4px 2px;border:0;background:none;padding:0;max-width:none;border-radius:0;line-height:1.45}.wbpop .msg.bad{color:#c0392b}",
    ".wbpop .help{font-size:11.5px;color:var(--muted);line-height:1.5;margin:4px 2px;max-width:420px}",
    ".wbchart{border:1px solid var(--border);border-radius:10px;background:var(--card,var(--bg));padding:10px 12px;margin:0 0 10px}",
    ".wbchart .ctl{display:flex;flex-wrap:wrap;gap:6px;align-items:center;font-size:12.5px;color:var(--muted);margin-bottom:6px}.wbchart select{border:1px solid var(--border);border-radius:6px;background:var(--bg);color:var(--text);font:inherit;padding:3px 6px}",
    ".wbchart .cv{position:relative;height:260px}",
    ".wbload{padding:60px 20px;text-align:center;color:var(--muted)}",
    ".wbgrid tr.prof th{top:34px;height:auto;cursor:pointer;font-weight:400;vertical-align:top;background:color-mix(in srgb,var(--accent) 3%,var(--card,var(--bg)))}.wbgrid tr.prof th:hover{background:color-mix(in srgb,var(--accent) 8%,var(--card,var(--bg)))}",
    ".wbgrid .pc{padding:5px 8px 6px;min-height:40px}.psv rect{fill:var(--accent);opacity:.75}.wbgrid .pl,.wbpop .pl{font-size:10.5px;color:var(--muted);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;line-height:1.4}",
    ".wbgrid .pe{color:#b7791f}.wbgrid .pbar{display:flex;height:8px;border-radius:4px;overflow:hidden;background:var(--border);margin:6px 0 4px}.wbgrid .pbar span{display:block;height:100%}",
    ".wbpop .pbig{margin:6px 0}.wbpop .pbig .pl{display:flex;justify-content:space-between}.wbpop .pst{width:100%;border-collapse:collapse;font-size:12.5px;margin:4px 0}.wbpop .pst td{padding:3px 4px;border-bottom:1px solid var(--border)}.wbpop .pst td:last-child{text-align:right;font-variant-numeric:tabular-nums}",
    ".wbpop .ptop button{position:relative;display:flex;justify-content:space-between;gap:8px;width:100%;border:0;background:none;color:inherit;font:inherit;font-size:12.5px;padding:4px 6px;border-radius:5px;cursor:pointer;text-align:left;overflow:hidden}",
    ".wbpop .ptop button:hover{outline:1px solid var(--accent)}.wbpop .ptop i{position:absolute;left:0;top:0;bottom:0;background:color-mix(in srgb,var(--accent) 12%,transparent);z-index:0}.wbpop .ptop span{position:relative;z-index:1}.wbpop .ptop .pv{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.wbpop .ptop .pn{color:var(--muted);white-space:nowrap}",
    ".wbpop.wbfx{display:grid;grid-template-columns:minmax(0,1fr) 270px;gap:12px;width:min(760px,94vw);padding:10px}",
    ".wbfx .fxl{min-width:0}.wbfx textarea{min-height:84px}.wbfx .fxhint{font-size:12.5px;min-height:18px;margin:2px}.wbfx .fxhint u{text-decoration:none;background:color-mix(in srgb,var(--accent) 18%,transparent);border-radius:3px;padding:0 2px}",
    ".wbfx .fxsugg{display:flex;flex-wrap:wrap;gap:4px;align-items:center;min-height:4px}.wbfx .fxsugg button{border:1px solid var(--border);background:var(--bg);color:var(--text);border-radius:6px;font:12px ui-monospace,Menlo,Consolas,monospace;padding:2px 7px;cursor:pointer}",
    ".wbfx .fxsugg button i{font-style:normal;color:var(--muted);font-family:inherit;font-size:10.5px}.wbfx .fxsugg button.on{border-color:var(--accent)}.wbfx .msg.ok{color:#17803d}",
    ".wbfx .fxprev table{border-collapse:collapse;font-size:12px;margin:4px 0;width:100%}.wbfx .fxprev th,.wbfx .fxprev td{border-bottom:1px solid var(--border);padding:3px 6px;text-align:left;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:160px}",
    ".wbfx .fxideas{display:grid;gap:4px;margin-top:4px}.wbfx .fxidea{display:block;text-align:left;border:1px solid var(--border);background:var(--bg);color:var(--text);border-radius:8px;padding:6px 8px;cursor:pointer;font:inherit;font-size:12.5px}",
    ".wbfx .fxidea:hover,.wbfx .fxit:hover{border-color:var(--accent)}.wbfx code{display:block;font:11.5px ui-monospace,Menlo,Consolas,monospace;color:var(--muted);margin-top:2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}",
    ".wbfx .fxr{border-left:1px solid var(--border);padding-left:12px;display:flex;flex-direction:column;min-height:0;max-height:440px}",
    ".wbfx .fxtabs{display:flex;gap:4px;margin-bottom:4px}.wbfx .fxtabs button{flex:1;border:1px solid var(--border);background:none;color:var(--muted);border-radius:6px;padding:4px;font:inherit;font-size:12.5px;cursor:pointer}.wbfx .fxtabs button.on{color:var(--accent-text);border-color:var(--accent)}",
    ".wbfx .fxlist{overflow:auto;flex:1;margin-top:4px}.wbfx .fxcat{font-size:11px;text-transform:uppercase;letter-spacing:.05em;color:var(--muted);margin:8px 2px 3px}",
    ".wbfx .fxit{display:block;width:100%;text-align:left;border:1px solid transparent;background:none;color:var(--text);border-radius:6px;padding:5px 6px;cursor:pointer;font:inherit;font-size:12.5px}",
    ".wbfx .fxit b{font:600 12px ui-monospace,Menlo,Consolas,monospace;display:block}.wbfx .fxit span{display:block;color:var(--muted);font-size:11.5px;line-height:1.35}.wbfx .fxops{font-size:11.5px;color:var(--muted);line-height:1.6;padding:0 4px}",
    ".wbseg{display:inline-flex;border:1px solid var(--border);border-radius:8px;overflow:hidden}.wbseg button{border:0;border-right:1px solid var(--border);background:var(--card,var(--bg));color:var(--muted);font:inherit;font-size:13px;padding:6px 12px;cursor:pointer}",
    ".wbseg button:last-child{border-right:0}.wbseg button.on{background:color-mix(in srgb,var(--accent) 12%,transparent);color:var(--accent-text);font-weight:600}",
    ".wbpiv{display:flex;flex-wrap:wrap;gap:6px 14px;align-items:center;border:1px solid var(--border);border-radius:10px;background:var(--card,var(--bg));padding:8px 10px;margin:0 0 10px;font-size:13px}",
    ".wbpiv .zone{display:inline-flex;flex-wrap:wrap;gap:5px;align-items:center}.wbpiv .zl{color:var(--muted);font-size:11.5px;text-transform:uppercase;letter-spacing:.05em;margin-right:2px}",
    ".wbpiv .add{border:1px dashed var(--border);background:none;color:var(--muted);border-radius:999px;padding:3px 9px;font:inherit;font-size:12.5px;cursor:pointer}.wbpiv .add:hover{border-color:var(--accent);color:var(--accent-text)}",
    ".wbpiv label{display:inline-flex;gap:5px;align-items:center;color:var(--muted);font-size:12.5px;cursor:pointer}.wbpiv .note{color:var(--muted);font-size:12px;margin-left:auto}",
    ".wbgrid table.pv th{text-align:center}.wbgrid table.pv th.rl{text-align:left}.wbgrid table.pv th .wbh{justify-content:center}.wbgrid table.pv th.rl .wbh{justify-content:flex-start}",
    ".wbgrid table.pv th.srt{cursor:pointer}.wbgrid table.pv th.srt:hover{color:var(--accent-text)}.wbgrid table.pv td.t,.wbgrid table.pv th.t{background:color-mix(in srgb,var(--accent) 5%,transparent)}",
    ".wbgrid table.pv tr.sub td{font-weight:600}.wbgrid table.pv tr.sub td.lab{cursor:pointer}.wbgrid table.pv tr.l0 td{background:color-mix(in srgb,var(--accent) 4%,transparent)}",
    ".wbsql{display:grid;grid-template-columns:minmax(0,1fr) 250px;gap:10px;border:1px solid var(--border);border-radius:10px;background:var(--card,var(--bg));padding:10px;margin:0 0 10px}",
    ".wbsql textarea{width:100%;box-sizing:border-box;min-height:150px;resize:vertical;border:1px solid var(--border);border-radius:8px;background:var(--bg);color:var(--text);font:13px/1.5 ui-monospace,Menlo,Consolas,monospace;padding:8px 10px;tab-size:2}",
    ".wbsql .row{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin-top:6px}.wbsql .st{font-size:12.5px;color:var(--muted)}.wbsql .st.bad{color:#c0392b}.wbsql .hint{font-size:11.5px;color:var(--muted);margin-left:auto}",
    ".wbsql .sch{border-left:1px solid var(--border);padding-left:10px;max-height:220px;overflow:auto;font-size:12.5px}.wbsql .sub{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.05em;margin-bottom:4px}",
    ".wbsql summary{cursor:pointer;font:600 12.5px ui-monospace,Menlo,Consolas,monospace;padding:2px 0}.wbsql summary em,.wbsql .sch button em{font:normal 11px system-ui,sans-serif;color:var(--muted)}",
    ".wbsql .sch button{display:flex;justify-content:space-between;gap:6px;width:100%;border:0;background:none;color:var(--text);font:12px ui-monospace,Menlo,Consolas,monospace;padding:2px 4px 2px 14px;border-radius:4px;cursor:pointer;text-align:left}.wbsql .sch button:hover{background:color-mix(in srgb,var(--accent) 10%,transparent)}",
    ".wbgrid table.pv thead tr+tr th{top:34px}.wbgrid table.pv thead tr+tr+tr th{top:68px}.wbgrid table.pv thead tr+tr+tr+tr th{top:102px}"
  ].join("\n"));
  document.head.appendChild(css);
  var bar = el("div", "wbbar"), errBox = el("div", "wberr"), chartBox = el("div", "wbchart"), pivBox = el("div", "wbpiv"), sqlBox = el("div", "wbsql"), grid = el("div", "wbgrid");
  errBox.hidden = true; chartBox.hidden = true; pivBox.hidden = true; sqlBox.hidden = true;
  root.appendChild(bar); root.appendChild(sqlBox); root.appendChild(errBox); root.appendChild(chartBox); root.appendChild(pivBox); root.appendChild(grid);
  grid.innerHTML = '<div class="wbload">Loading the data…</div>';
  function showErr(msg) { errBox.hidden = !msg; errBox.textContent = msg || ""; }

  // ------------------------------------------------------------------ popovers
  var pop = null;
  function closePop() { if (pop) { pop.remove(); pop = null; } }
  document.addEventListener("mousedown", function (e) { if (pop && !pop.contains(e.target)) closePop(); });
  document.addEventListener("keydown", function (e) { if (e.key === "Escape") closePop(); });
  function openPop(anchor, build) {
    closePop();
    pop = el("div", "wbpop"); build(pop); document.body.appendChild(pop);
    var r = anchor.getBoundingClientRect(), w = pop.offsetWidth;
    pop.style.top = (window.scrollY + r.bottom + 4) + "px";
    pop.style.left = Math.max(8, Math.min(window.scrollX + r.left, window.scrollX + document.documentElement.clientWidth - w - 8)) + "px";
    return pop;
  }
  function item(p, text, fn) { var b = el("button", "it", text); b.type = "button"; b.onclick = function () { closePop(); fn(); }; p.appendChild(b); }

  function headerMenu(th, c) {
    var isF = S.f.some(function (f) { return f.n === c; }), k = K(c), gs = groups(), inGroup = gs.some(function (g) { return g.c === c; });
    openPop(th, function (p) {
      item(p, "Sort ascending", function () { S.s = {c: c, d: false}; changed(); });
      item(p, "Sort descending", function () { S.s = {c: c, d: true}; changed(); });
      p.appendChild(el("hr"));
      item(p, "Filter…", function () { filterPop(th, c); });
      item(p, "Profile…", function () { profilePop(th, c); });
      if (!inGroup) {
        if (k === "time") ["day", "week", "month", "quarter", "year"].forEach(function (b) { item(p, "Group by " + b, function () { S.g.push(c + ":" + b); changed(); }); });
        else item(p, "Group by this column", function () { S.g.push(c); changed(); });
      } else item(p, "Ungroup", function () { S.g = S.g.filter(function (g) { return String(g).split(":")[0] !== c; }); changed(); });
      if (gs.length && !inGroup) {
        p.appendChild(el("div", "sub", "Summarize in groups"));
        var opts = k === "num" ? ["sum", "avg", "min", "max", "count_distinct"] : ["count_distinct", "min", "max"];
        opts.forEach(function (a) { item(p, (S.a[c] === a ? "✓ " : "") + {sum: "Sum", avg: "Average", min: "Min", max: "Max", count_distinct: "Count distinct"}[a], function () { if (S.a[c] === a) delete S.a[c]; else S.a[c] = a; changed(); }); });
      }
      if (CFG.pivot && S.p) {
        item(p, isPivot() ? "Add to pivot rows" : "Pivot by this column", function () { if (S.p.r.indexOf(c) < 0) S.p.r.push(k === "time" ? c + ":month" : c); S.m = "pivot"; changed(); });
        if (isPivot()) item(p, "Add to pivot columns", function () { S.p.c.push(k === "time" ? c + ":month" : c); changed(); });
      }
      p.appendChild(el("div", "sub", "New column from this"));
      columnIdeas(c).forEach(function (x) { item(p, x[0] + "…", function () { formulaPop(th, "", [x[1], x[2]]); }); });
      p.appendChild(el("hr"));
      if (CFG.formatting) item(p, "Conditional formatting…" + (S.cf && S.cf[c] && S.cf[c].length ? " (" + S.cf[c].length + ")" : ""), function () { formatPop(th, c); });
      item(p, "Rename…", function () { var v = window.prompt("Column label", label(c)); if (v != null) { if (v.trim() && v !== c) S.r[c] = v.trim(); else delete S.r[c]; changed(); } });
      item(p, "Hide", function () { S.h.push(c); changed(); });
      if (isF) {
        item(p, "Edit formula…", function () { formulaPop(th, c); });
        item(p, "Delete column", function () { S.f = S.f.filter(function (f) { return f.n !== c; }); delete S.q[c]; changed(); });
      }
    });
  }

  // ------------------------------------------------------------------ formula editor: function reference, column picker, autocomplete, live preview
  var FN_DOC = [
    ["Logic", "If", "If(condition, then, [condition2, then2, …], [else])", "Pick a value by condition; pairs are checked in order.", 'If([status] = "FAILURE", 1, 0)'],
    ["Logic", "Coalesce", "Coalesce(value, value2, …)", "The first value that isn't empty.", 'Coalesce([ended_at], Now())'],
    ["Logic", "Zn", "Zn(number)", "Empty numbers become 0.", "Zn([duration_seconds])"],
    ["Logic", "IsNull", "IsNull(value)", "True when the value is empty.", "IsNull([ended_at])"],
    ["Logic", "IsNotNull", "IsNotNull(value)", "True when the value isn't empty.", "IsNotNull([ended_at])"],
    ["Math", "Round", "Round(number, [digits])", "Round to a number of decimal places.", "Round([duration_seconds] / 60, 1)"],
    ["Math", "Floor", "Floor(number)", "Round down. Floor(x / 10) * 10 makes buckets of 10.", "Floor([duration_seconds] / 10) * 10"],
    ["Math", "Ceiling", "Ceiling(number)", "Round up.", "Ceiling([duration_seconds])"],
    ["Math", "Abs", "Abs(number)", "Drop the minus sign.", "Abs([delta])"],
    ["Math", "Mod", "Mod(number, divisor)", "Remainder after dividing.", "Mod([id], 2)"],
    ["Math", "Power", "Power(number, exponent)", "Raise to a power.", "Power([x], 2)"],
    ["Math", "Sqrt", "Sqrt(number)", "Square root.", "Sqrt([x])"],
    ["Math", "Ln", "Ln(number)", "Natural log.", "Ln([x])"],
    ["Math", "Log10", "Log10(number)", "Base-10 log.", "Log10([x])"],
    ["Math", "Least", "Least(a, b, …)", "The smallest of the values.", "Least([a], [b])"],
    ["Math", "Greatest", "Greatest(a, b, …)", "The largest of the values.", "Greatest([a], 0)"],
    ["Text", "Contains", 'Contains(text, "part")', "True when the text contains the part (case-sensitive).", 'Contains([jobName], "etl")'],
    ["Text", "StartsWith", 'StartsWith(text, "start")', "True when the text starts with it.", 'StartsWith([jobName], "daily")'],
    ["Text", "EndsWith", 'EndsWith(text, "end")', "True when the text ends with it.", 'EndsWith([email], ".com")'],
    ["Text", "Upper", "Upper(text)", "UPPERCASE.", "Upper([status])"],
    ["Text", "Lower", "Lower(text)", "lowercase.", "Lower([email])"],
    ["Text", "Trim", "Trim(text)", "Remove spaces at both ends.", "Trim([name])"],
    ["Text", "Len", "Len(text)", "Number of characters.", "Len([title])"],
    ["Text", "Left", "Left(text, n)", "The first n characters.", "Left([runId], 8)"],
    ["Text", "Right", "Right(text, n)", "The last n characters.", "Right([runId], 4)"],
    ["Text", "Mid", "Mid(text, start, [length])", "Characters from a position (1 is the first).", "Mid([code], 3, 2)"],
    ["Text", "Replace", 'Replace(text, "find", "with")', "Replace every occurrence.", 'Replace([jobName], "_", " ")'],
    ["Text", "SplitPart", 'SplitPart(text, "separator", n)', "The nth piece after splitting.", 'SplitPart([email], "@", 2)'],
    ["Text", "RegexpMatch", 'RegexpMatch(text, "pattern")', "True when a regular expression matches.", 'RegexpMatch([runId], "^[0-9a-f]{8}")'],
    ["Text", "RegexpExtract", 'RegexpExtract(text, "pattern", [group])', "The part a regular expression matches.", 'RegexpExtract([url], "https?://([^/]+)", 1)'],
    ["Text", "Concat", "Concat(a, b, …)", "Join values as text (or use &).", 'Concat([jobName], " / ", [status])'],
    ["Dates", "DateDiff", 'DateDiff("unit", start, end)', "Whole units from start to end. Units: second, minute, hour, day, week, month, quarter, year.", 'DateDiff("minute", [started_at], [ended_at])'],
    ["Dates", "DateAdd", 'DateAdd("unit", amount, date)', "Move a date by an amount of units.", 'DateAdd("day", 7, [created_at])'],
    ["Dates", "DateTrunc", 'DateTrunc("unit", date)', "Start of the period: the day, week, month… a date falls in.", 'DateTrunc("week", [started_at])'],
    ["Dates", "DatePart", 'DatePart("unit", date)', "One part of a date as a number.", 'DatePart("hour", [started_at])'],
    ["Dates", "Year", "Year(date)", "The year.", "Year([created_at])"],
    ["Dates", "Quarter", "Quarter(date)", "The quarter, 1–4.", "Quarter([created_at])"],
    ["Dates", "Month", "Month(date)", "The month, 1–12.", "Month([created_at])"],
    ["Dates", "Day", "Day(date)", "Day of the month.", "Day([created_at])"],
    ["Dates", "Hour", "Hour(date)", "Hour of the day, 0–23.", "Hour([started_at])"],
    ["Dates", "Minute", "Minute(date)", "Minute of the hour.", "Minute([started_at])"],
    ["Dates", "Weekday", "Weekday(date)", "Day of the week, 1 (Monday) to 7.", "Weekday([started_at])"],
    ["Dates", "DayName", "DayName(date)", "Monday, Tuesday, …", "DayName([started_at])"],
    ["Dates", "MonthName", "MonthName(date)", "January, February, …", "MonthName([started_at])"],
    ["Dates", "Now", "Now()", "The current date and time (UTC).", 'DateDiff("hour", [created_at], Now())'],
    ["Dates", "Today", "Today()", "Today's date.", "Today()"],
    ["Convert", "Number", "Number(value)", "Text to a number (empty if it isn't one).", "Number([amount_text])"],
    ["Convert", "Text", "Text(value)", "Any value as text.", "Text([id])"],
    ["Convert", "Date", "Date(value)", "Text to a date/time.", 'Date("2026-01-01")']
  ];
  var FN_BY = {}; FN_DOC.forEach(function (f) { FN_BY[f[1].toLowerCase()] = f; });

  // Ready-made formulas from the real columns: a starting point instead of a blank box.
  function ideas() {
    var vis = visible(), cols = vis.concat(allCols().filter(function (c) { return vis.indexOf(c) < 0; })), out = [], times = cols.filter(function (c) { return K(c) === "time"; }), nums = cols.filter(function (c) { return K(c) === "num"; }), texts = cols.filter(function (c) { return K(c) === "text" && topValue[c] && topValue[c].n <= 50; });
    nums = nums.filter(function (c) { return !/time|epoch|_ts$|^id$|_id$/i.test(c); });
    if (times.length > 1) out.push(["Time between " + label(times[0]) + " and " + label(times[1]), "minutes", 'DateDiff("minute", [' + times[0] + "], [" + times[1] + "])"]);
    if (times.length) {
      out.push(["Week of " + label(times[0]), times[0] + "_week", 'DateTrunc("week", [' + times[0] + "])"]);
      out.push(["Day of week of " + label(times[0]), times[0] + "_day", "DayName([" + times[0] + "])"]);
      out.push(["Hours since " + label(times[0]), "hours_ago", 'DateDiff("hour", [' + times[0] + "], Now())"]);
    }
    if (nums.length) out.push(["Bucket " + label(nums[0]) + " into tens", nums[0] + "_bucket", "Floor([" + nums[0] + "] / 10) * 10"]);
    if (texts.length) out.push(["Flag rows by " + label(texts[0]), "is_match", "If([" + texts[0] + '] = "' + (topValue[texts[0]].v || "value") + '", 1, 0)']);
    if (texts.length > 1) out.push(["Join " + label(texts[0]) + " and " + label(texts[1]), "label", "[" + texts[0] + '] & " · " & [' + texts[1] + "]"]);
    return out;
  }
  var topValue = {};
  function loadTopValues() {  // the most common value of a few text columns, for the ideas above
    var vis = visible();
    vis.concat(allCols().filter(function (c) { return vis.indexOf(c) < 0; })).filter(function (c) { return K(c) === "text"; }).slice(0, 8).forEach(function (c) {
      if (topValue[c] !== undefined) return; topValue[c] = null;
      query(src() + "SELECT CAST(" + qi(c) + " AS VARCHAR) AS v, (SELECT approx_count_distinct(" + qi(c) + ") FROM d) AS n FROM d WHERE " + qi(c) + " IS NOT NULL GROUP BY 1 ORDER BY COUNT(*) DESC LIMIT 1")
        .then(function (r) { if (r[0]) topValue[c] = {v: String(r[0].v).slice(0, 40), n: Number(num(r[0].n))}; }).catch(function () {});
    });
  }
  // Starting formulas for one column (its header menu).
  function columnIdeas(c) {
    var k = K(c), L = "[" + c + "]";
    if (k === "time") return [["Week", c + "_week", 'DateTrunc("week", ' + L + ")"], ["Month", c + "_month", 'DateTrunc("month", ' + L + ")"], ["Day of week", c + "_day", "DayName(" + L + ")"],
                              ["Hour of day", c + "_hour", "Hour(" + L + ")"], ["Days ago", c + "_days_ago", 'DateDiff("day", ' + L + ", Now())"]];
    if (k === "num") return [["Rounded", c + "_round", "Round(" + L + ", 0)"], ["Buckets of 10", c + "_bucket", "Floor(" + L + " / 10) * 10"], ["Empty as 0", c + "_zn", "Zn(" + L + ")"],
                             ["Above a threshold", c + "_high", "If(" + L + " > 100, 1, 0)"]];
    return [["Is a value", c + "_is", "If(" + L + ' = "' + (topValue[c] && topValue[c].v || "value") + '", 1, 0)'], ["Contains", c + "_has", "Contains(" + L + ', "text")'], ["First word", c + "_first", "SplitPart(" + L + ', " ", 1)'],
            ["Length", c + "_len", "Len(" + L + ")"], ["Uppercase", c + "_upper", "Upper(" + L + ")"]];
  }

  function dist(a, b) {  // edit distance, for "did you mean"
    var row = []; for (var j = 0; j <= b.length; j++) row[j] = j;
    for (var i = 1; i <= a.length; i++) { var prev = row[0]; row[0] = i; for (j = 1; j <= b.length; j++) { var t = row[j]; row[j] = Math.min(row[j] + 1, row[j - 1] + 1, prev + (a[i - 1] === b[j - 1] ? 0 : 1)); prev = t; } }
    return row[b.length];
  }
  function formulaPop(anchor, name, preset) {
    var f = S.f.filter(function (x) { return x.n === name; })[0] || {n: preset ? preset[0] : "", x: preset ? preset[1] : ""};
    loadTopValues();
    openPop(anchor, function (p) {
      p.className = "wbpop wbfx";
      var left = el("div", "fxl"), right = el("div", "fxr");
      p.appendChild(left); p.appendChild(right);
      left.appendChild(el("div", "sub", name ? "Edit formula column" : "New formula column"));
      var nm = el("input"); nm.type = "text"; nm.placeholder = "Column name"; nm.value = f.n; left.appendChild(nm);
      var tx = el("textarea"); tx.placeholder = "Type a formula, pick an idea below, or click a function or column on the right →"; tx.value = f.x; tx.spellcheck = false; left.appendChild(tx);
      var hint = el("div", "fxhint"), sugg = el("div", "fxsugg"), msg = el("div", "msg"), prev = el("div", "fxprev"), idea = el("div", "fxideas");
      left.appendChild(hint); left.appendChild(sugg); left.appendChild(msg); left.appendChild(prev); left.appendChild(idea);
      var row = el("div", "row"), ok = el("button", "wbbtn", "Save"), cancel = el("button", "wbbtn", "Cancel");
      row.appendChild(cancel); row.appendChild(ok); left.appendChild(row);

      // reference panel: functions by category, then columns; search filters both; click inserts
      var tabs = el("div", "fxtabs"), search = el("input"), list = el("div", "fxlist"), tab = "fn";
      search.type = "text"; search.placeholder = "Search functions";
      tabs.innerHTML = '<button type="button" data-t="fn" class="on">Functions</button><button type="button" data-t="col">Columns</button>';
      right.appendChild(tabs); right.appendChild(search); right.appendChild(list);
      tabs.querySelectorAll("button").forEach(function (b) {
        b.onclick = function () { tab = b.getAttribute("data-t"); tabs.querySelectorAll("button").forEach(function (x) { x.classList.toggle("on", x === b); }); search.placeholder = tab === "fn" ? "Search functions" : "Search columns"; drawList(); };
      });
      function drawList() {
        var q = search.value.trim().toLowerCase(), html = "";
        if (tab === "fn") {
          var cat = null;
          FN_DOC.filter(function (d) { return !q || (d[1] + " " + d[3] + " " + d[0]).toLowerCase().indexOf(q) >= 0; }).forEach(function (d) {
            if (d[0] !== cat) { cat = d[0]; html += '<div class="fxcat">' + cat + "</div>"; }
            html += '<button type="button" class="fxit" data-fn="' + esc(d[1]) + '"><b>' + esc(d[2]) + "</b><span>" + esc(d[3]) + "</span><code>" + esc(d[4]) + "</code></button>";
          });
          html += '<div class="fxcat">Operators</div><div class="fxops">+ − * / % · &amp; joins text · = != &lt; &gt; &lt;= &gt;= · and, or, not · "text" in quotes · [Column] in brackets</div>';
        } else {
          allCols().filter(function (c) { return !q || (c + " " + label(c)).toLowerCase().indexOf(q) >= 0; }).forEach(function (c) {
            html += '<button type="button" class="fxit" data-col="' + esc(c) + '"><b>[' + esc(c) + "]</b><span>" + kindLabel(K(c)) + (label(c) !== c ? " · shown as " + esc(label(c)) : "") + "</span></button>";
          });
        }
        list.innerHTML = html || '<div class="msg">Nothing matches.</div>';
        list.querySelectorAll("[data-fn]").forEach(function (b) { b.onclick = function () { insertFn(FN_BY[b.getAttribute("data-fn").toLowerCase()]); }; });
        list.querySelectorAll("[data-col]").forEach(function (b) { b.onclick = function () { insert("[" + b.getAttribute("data-col") + "]"); }; });
      }
      search.oninput = drawList; drawList();

      function insert(text, back) {  // put text at the cursor (replacing the half-typed word it completes)
        var a = tx.selectionStart, b = tx.selectionEnd, v = tx.value, m = tok(v.slice(0, a));
        if (m && back !== false) a -= m.raw.length;
        tx.value = v.slice(0, a) + text + v.slice(b);
        var caret = a + text.length - (back > 0 ? back : 0);
        tx.focus(); tx.setSelectionRange(caret, caret); update();
      }
      function insertFn(d) {  // Name() with the cursor inside, or the example when the box is empty
        if (!tx.value.trim()) { tx.value = d[4]; tx.focus(); update(); return; }
        insert(d[1] + "()", 1);
      }
      function tok(before) {  // the half-typed column or function name just before the cursor
        var m = /\[([^\]\[]*)$/.exec(before); if (m) return {kind: "col", text: m[1], raw: m[0]};
        m = /(?:^|[^A-Za-z0-9_"'\]])([A-Za-z_][A-Za-z0-9_]*)$/.exec(before); if (m && !/"[^"]*$/.test(before)) return {kind: "fn", text: m[1], raw: m[1]};
        return null;
      }
      function callAt(before) {  // the innermost function call the cursor is inside, and which argument
        var depth = 0, arg = 0, inStr = false;
        for (var i = before.length - 1; i >= 0; i--) {
          var ch = before[i];
          if (ch === '"') inStr = !inStr;
          if (inStr) continue;
          if (ch === ")") depth++;
          else if (ch === "(") { if (depth === 0) { var m = /([A-Za-z_][A-Za-z0-9_]*)\s*$/.exec(before.slice(0, i)); return m ? {name: m[1], arg: arg} : null; } depth--; }
          else if (ch === "," && depth === 0) arg++;
        }
        return null;
      }
      var timer = null;
      function update() {
        var before = tx.value.slice(0, tx.selectionStart), t = tok(before), call = callAt(before);
        // argument hint
        var d = call && FN_BY[call.name.toLowerCase()];
        if (d) {
          var parts = d[2].replace(/^[^(]*\(|\)$/g, "").split(/,\s*(?![^\[]*\])/);
          hint.innerHTML = "<b>" + esc(d[1]) + "</b>(" + parts.map(function (a, i) { return i === Math.min(call.arg, parts.length - 1) ? "<u>" + esc(a) + "</u>" : esc(a); }).join(", ") + ") — " + esc(d[3]);
        } else hint.innerHTML = "";
        // suggestions for the half-typed word
        var items = [];
        // columns of the type the current argument wants come first (dates inside DateDiff, numbers inside Round, …)
        var want = d && (d[0] === "Dates" ? (/^Date(Diff|Trunc|Part|Add)$/.test(d[1]) && call.arg === 0 ? null : "time") : d[0] === "Math" ? "num" : d[0] === "Text" && call.arg === 0 ? "text" : null);
        if (d && d[1] === "DateAdd" && call.arg === 1) want = "num";
        var lt = t ? t.text.toLowerCase() : "", rank = function (c) { var i = c.toLowerCase().indexOf(lt); return (i === 0 ? 0 : i > 0 ? 1 : 9) + (want && K(c) !== want ? 3 : 0); };
        if (t && t.kind === "col") items = allCols().filter(function (c) { return rank(c) < 9; }).sort(function (a, b) { return rank(a) - rank(b); }).slice(0, 8).map(function (c) { return ["[" + c + "]", "col", c]; });
        else if (t && t.kind === "fn" && t.text.length >= 1) {
          items = FN_DOC.filter(function (x) { return x[1].toLowerCase().indexOf(t.text.toLowerCase()) === 0; }).slice(0, 6).map(function (x) { return [x[1] + "(", "fn", x[1]]; })
            .concat(allCols().filter(function (c) { return c.toLowerCase().indexOf(t.text.toLowerCase()) === 0; }).slice(0, 4).map(function (c) { return ["[" + c + "]", "col", c]; }));
        }
        sugg.innerHTML = items.length ? items.map(function (s, i) { return '<button type="button" data-i="' + i + '"' + (i === 0 ? ' class="on"' : "") + ">" + esc(s[0]) + (s[1] === "col" ? " <i>" + kindLabel(K(s[2])) + "</i>" : "") + "</button>"; }).join("") + '<span class="msg">Tab to accept</span>' : "";
        sugg.querySelectorAll("button").forEach(function (b) { b.onclick = function () { accept(items[+b.getAttribute("data-i")]); }; });
        sugg._items = items;
        // ideas when the box is empty
        idea.innerHTML = tx.value.trim() ? "" : '<div class="sub">Ideas from your columns</div>' + ideas().map(function (x, i) { return '<button type="button" class="fxidea" data-i="' + i + '"><b>' + esc(x[0]) + "</b><code>" + esc(x[2]) + "</code></button>"; }).join("");
        idea.querySelectorAll("button").forEach(function (b) { b.onclick = function () { var x = ideas()[+b.getAttribute("data-i")]; if (!nm.value.trim()) nm.value = x[1]; tx.value = x[2]; tx.focus(); update(); }; });
        check();
      }
      function accept(s) { if (!s) return; if (s[1] === "fn") insert(s[2] + "()", 1); else insert(s[0]); }
      tx.addEventListener("keydown", function (e) {
        if (e.key === "Tab" && sugg._items && sugg._items.length) { e.preventDefault(); accept(sugg._items[0]); }
        else if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); ok.click(); }
      });
      tx.addEventListener("input", update); tx.addEventListener("click", update); tx.addEventListener("keyup", function (e) { if (/Arrow|Home|End/.test(e.key)) update(); });

      function call0() {  // the outermost function's signature, for type errors
        var m = /^\s*([A-Za-z_]+)\s*\(/.exec(tx.value), d = m && FN_BY[m[1].toLowerCase()];
        return d ? d[1] + " takes " + d[2] + "." : "";
      }
      function check() {  // compile, ask DuckDB for the type, and preview the first rows with the columns it uses
        clearTimeout(timer);
        timer = setTimeout(function () {
          if (!tx.value.trim()) { msg.className = "msg"; msg.textContent = ""; prev.innerHTML = ""; return; }
          var others = S.f.filter(function (x) { return x.n !== name; }), refs = [];
          try {
            var sql = compile(tx.value, function (ref) {
              if (refs.indexOf(ref) < 0) refs.push(ref);
              var g = others.filter(function (x) { return x.n === ref; })[0];
              if (g) { if (!SQL[g.n]) throw new Error("[" + ref + "] has an error"); return "(" + SQL[g.n] + ")"; }
              if (BASE.some(function (b) { return b.name === ref; })) return qi(ref);
              var close = allCols().map(function (c) { return [dist(c.toLowerCase(), ref.toLowerCase()), c]; }).sort(function (a, b) { return a[0] - b[0]; })[0];
              close = close && close[0] <= Math.max(2, ref.length / 3) ? close[1] : null;
              throw new Error("no column [" + ref + "]" + (close ? " — did you mean [" + close + "]?" : ""));
            });
          } catch (e) { msg.className = "msg bad"; msg.textContent = e.message; prev.innerHTML = ""; return; }
          var shown = refs.filter(function (r) { return allCols().indexOf(r) >= 0; }).slice(0, 3);
          query(src() + "SELECT " + shown.map(function (c) { return out(c) + " AS " + qi(c); }).concat(["(" + sql + ") AS __x"]).join(", ") + " FROM d" + where() + " LIMIT 5").then(function (rows) {
            return query("DESCRIBE " + src() + "SELECT (" + sql + ") AS x FROM d").then(function (dsc) {
              var k = kindOf(dsc[0].column_type);
              msg.className = "msg ok"; msg.textContent = "✓ Works — gives a " + kindLabel(k);
              prev.innerHTML = rows.length ? "<table><tr>" + shown.map(function (c) { return "<th>" + esc(label(c)) + "</th>"; }).join("") + "<th>" + esc(nm.value.trim() || "result") + "</th></tr>" +
                rows.map(function (r) { return "<tr>" + shown.map(function (c) { return "<td>" + fmt(r[c], K(c)) + "</td>"; }).join("") + "<td><b>" + fmt(r.__x, k) + "</b></td></tr>"; }).join("") + "</table>" : "";
            });
          }).catch(function (e) {
            var m = cleanErr(e), types = shown.map(function (c) { return "[" + c + "] is a " + kindLabel(K(c)); }).join(", ");
            if (/No function matches|Cannot compare|Conversion Error|Could not convert/i.test(m)) m = "The types don't fit: " + (types || "check the values") + ". " + (call0() || "") + " Number(), Text() and Date() convert.";
            msg.className = "msg bad"; msg.textContent = m; prev.innerHTML = "";
          });
        }, 250);
      }
      cancel.onclick = closePop;
      ok.onclick = function () {
        var n = nm.value.trim(), x = tx.value.trim();
        if (!n || !x) { msg.className = "msg bad"; msg.textContent = "Give it a name and a formula."; return; }
        if (n !== name && allCols().indexOf(n) >= 0) { msg.className = "msg bad"; msg.textContent = "There's already a column called " + n + "."; return; }
        if (name) {
          S.f = S.f.map(function (y) { return y.n === name ? {n: n, x: x} : y; });
          if (n !== name) { S.o = S.o.map(function (c) { return c === name ? n : c; }); if (S.q[name]) { S.q[n] = S.q[name]; delete S.q[name]; } }
        } else { S.f.push({n: n, x: x}); }
        closePop(); changed();
      };
      update();
      setTimeout(function () { (name || preset ? tx : nm).focus(); if (preset) tx.setSelectionRange(tx.value.length, tx.value.length); }, 0);
    });
  }
  function kindLabel(k) { return {num: "number", time: "date/time", bool: "true/false", text: "text"}[k]; }

  function filterPop(anchor, c) {
    var k = K(c), cur = S.q[c] || {};
    openPop(anchor, function (p) {
      p.style.width = "300px";
      p.appendChild(el("div", "sub", "Filter " + esc(label(c))));
      var apply = el("button", "wbbtn", "Apply"), clear = el("button", "wbbtn", "Clear"), row = el("div", "row");
      row.appendChild(clear); row.appendChild(apply);
      clear.onclick = function () { delete S.q[c]; closePop(); changed(); };
      if (k === "num") {
        var lo = el("input"), hi = el("input"); lo.type = hi.type = "number"; lo.placeholder = "min"; hi.placeholder = "max";
        lo.value = cur.lo != null ? cur.lo : ""; hi.value = cur.hi != null ? cur.hi : "";
        p.appendChild(lo); p.appendChild(hi); p.appendChild(row);
        rangeHint(c, lo, hi);
        apply.onclick = function () { if (lo.value === "" && hi.value === "") delete S.q[c]; else S.q[c] = {lo: lo.value, hi: hi.value}; closePop(); changed(); };
      } else if (k === "time") {
        var a = el("input"), b = el("input"); a.type = b.type = "date"; a.value = cur.from || ""; b.value = cur.to || "";
        p.appendChild(el("div", "msg", "From")); p.appendChild(a); p.appendChild(el("div", "msg", "To")); p.appendChild(b); p.appendChild(row);
        apply.onclick = function () { if (!a.value && !b.value) delete S.q[c]; else S.q[c] = {from: a.value, to: b.value}; closePop(); changed(); };
      } else {
        var srch = el("input"); srch.type = "text"; srch.placeholder = "Search values, or filter rows containing this text"; srch.value = cur.s || "";
        var box = el("div", "vals", '<div class="msg">Loading values…</div>'), picked = (cur.v || []).slice();
        p.appendChild(srch); p.appendChild(box); p.appendChild(row);
        var all = [];
        function draw() {
          var needle = srch.value.toLowerCase();
          box.innerHTML = "";
          all.filter(function (r) { return !needle || String(r.v == null ? "(empty)" : r.v).toLowerCase().indexOf(needle) >= 0; }).slice(0, 300).forEach(function (r) {
            var lab = el("label"), cb = el("input"); cb.type = "checkbox"; cb.checked = picked.indexOf(r.v) >= 0;
            cb.onchange = function () { if (cb.checked) picked.push(r.v); else picked = picked.filter(function (x) { return x !== r.v; }); };
            lab.appendChild(cb); lab.appendChild(el("span", null, r.v == null ? "<i>(empty)</i>" : esc(r.v))); lab.appendChild(el("em", null, Number(num(r.n)).toLocaleString()));
            box.appendChild(lab);
          });
          if (!box.childNodes.length) box.innerHTML = '<div class="msg">No values match.</div>';
        }
        query(src() + "SELECT CAST(" + qi(c) + " AS VARCHAR) AS v, COUNT(*) AS n FROM d" + where(c) + " GROUP BY 1 ORDER BY n DESC LIMIT 1000")
          .then(function (r) { all = r; draw(); }).catch(function (e) { box.innerHTML = '<div class="msg bad">' + esc(cleanErr(e)) + "</div>"; });
        srch.oninput = draw;
        apply.onclick = function () {
          if (picked.length) S.q[c] = {v: picked}; else if (srch.value.trim()) S.q[c] = {s: srch.value.trim()}; else delete S.q[c];
          closePop(); changed();
        };
        setTimeout(function () { srch.focus(); }, 0);
      }
    });
  }
  function rangeHint(c, lo, hi) {
    query(src() + "SELECT CAST(MIN(" + qi(c) + ") AS DOUBLE) AS lo, CAST(MAX(" + qi(c) + ") AS DOUBLE) AS hi FROM d" + where(c)).then(function (r) {
      if (r[0]) { lo.placeholder = "min (" + fmtPlain(r[0].lo) + ")"; hi.placeholder = "max (" + fmtPlain(r[0].hi) + ")"; }
    }).catch(function () {});
  }
  function fmtPlain(v) { v = num(v); return v == null ? "–" : Number(v).toLocaleString(undefined, {maximumFractionDigits: 2}); }

  // ------------------------------------------------------------------ conditional formatting editor (a column's menu)
  var OPS_NUM = [[">", ">"], [">=", "≥"], ["<", "<"], ["<=", "≤"], ["=", "="], ["!=", "≠"], ["between", "between"], ["empty", "is empty"], ["not_empty", "is not empty"]];
  var OPS_TXT = [["=", "is"], ["!=", "is not"], ["contains", "contains"], ["empty", "is empty"], ["not_empty", "is not empty"]];
  var SCALES = [["white,good", "White → green"], ["good,white", "Green → white"], ["bad,white,good", "Red → white → green"], ["good,white,bad", "Green → white → red"], ["white,bad", "White → red"], ["white,accent", "White → accent"]];
  function ruleText(r, k) {
    if (r.scale) return "Color scale: " + ((SCALES.filter(function (x) { return x[0] === r.scale.join(","); })[0] || [0, r.scale.join(" → ")])[1]);
    if (r.bar) return "Data bar (" + r.bar + ")";
    var op = ((k === "num" ? OPS_NUM : OPS_TXT).filter(function (x) { return x[0] === r.op; })[0] || [0, r.op])[1];
    return "When " + op + (r.op === "empty" || r.op === "not_empty" ? "" : " " + r.value + (r.op === "between" ? " and " + r.value2 : "")) +
      (r.background ? " · fill " + r.background : "") + (r.color ? " · text " + r.color : "");
  }
  function colorPick(title, def) {  // a named tone or any color
    var w = el("span"), s = el("select"), c = el("input"); c.type = "color"; c.value = "#4f46e5"; c.style.cssText = "width:34px;height:28px;padding:0;border:0;vertical-align:middle";
    s.style.width = "auto"; s.innerHTML = '<option value="">' + title + ": none</option>" + ["good", "bad", "warn", "muted"].map(function (x) { return '<option value="' + x + '">' + title + ": " + x + "</option>"; }).join("") + '<option value="custom">' + title + ": pick…</option>";
    s.value = def || ""; c.hidden = s.value !== "custom"; s.onchange = function () { c.hidden = s.value !== "custom"; };
    w.appendChild(s); w.appendChild(c);
    w.val = function () { return s.value === "custom" ? c.value : s.value || null; };
    return w;
  }
  function formatPop(anchor, c) {
    var k = K(c), rules = JSON.parse(JSON.stringify((S.cf && S.cf[c]) || []));
    openPop(anchor, function (p) {
      p.style.width = "360px";
      p.appendChild(el("div", "sub", "Conditional formatting · " + esc(label(c))));
      var list = el("div", "vals"); p.appendChild(list);
      function drawList() {
        list.innerHTML = rules.length ? "" : '<div class="msg">No rules yet: add one below. The first rule that matches colors the cell.</div>';
        rules.forEach(function (r, i) {
          var row = el("label"), sw = el("span", null, "Aa"), x = el("em", null, "×");
          sw.style.cssText = "flex:0 0 auto;padding:1px 6px;border-radius:4px;border:1px solid var(--border);" + cfStyle([r], r.scale || r.bar ? 0.7 : (r.op === "empty" ? null : r.op === "between" ? Number(r.value) : k === "num" ? Number(r.value) + (r.op === ">" ? 1 : r.op === "<" ? -1 : 0) : r.op === "!=" ? "\u0000" : r.value), {lo: 0, hi: 1});
          row.appendChild(sw); row.appendChild(el("span", null, esc(ruleText(r, k)))); row.appendChild(x);
          x.style.cursor = "pointer"; x.title = "Remove"; x.onclick = function (e) { e.preventDefault(); rules.splice(i, 1); drawList(); };
          list.appendChild(row);
        });
      }
      drawList();
      p.appendChild(el("div", "sub", "Add"));
      var kind = el("select"); kind.innerHTML = '<option value="op">A rule: when the value…</option>' + (k === "num" ? '<option value="scale">A color scale (low to high)</option><option value="bar">Data bars</option>' : "");
      var form = el("div"), add = el("button", "wbbtn", "Add"); p.appendChild(kind); p.appendChild(form);
      var fx = {};
      function drawForm() {
        form.innerHTML = ""; fx = {};
        if (kind.value === "op") {
          fx.op = el("select"); fx.op.innerHTML = (k === "num" ? OPS_NUM : OPS_TXT).map(function (o) { return '<option value="' + o[0] + '">' + esc(o[1]) + "</option>"; }).join("");
          fx.v = el("input"); fx.v.type = k === "num" ? "number" : "text"; fx.v.placeholder = "value";
          fx.v2 = el("input"); fx.v2.type = "number"; fx.v2.placeholder = "and"; fx.v2.hidden = true;
          fx.op.onchange = function () { fx.v.hidden = /empty/.test(fx.op.value); fx.v2.hidden = fx.op.value !== "between"; };
          fx.bg = colorPick("Fill", "bad"); fx.fg = colorPick("Text", "");
          [fx.op, fx.v, fx.v2, fx.bg, fx.fg].forEach(function (x) { form.appendChild(x); });
        } else if (kind.value === "scale") {
          fx.sc = el("select"); fx.sc.innerHTML = SCALES.map(function (x) { return '<option value="' + x[0] + '">' + x[1] + "</option>"; }).join(""); form.appendChild(fx.sc);
        } else {
          fx.bar = el("select"); fx.bar.innerHTML = ["accent", "good", "bad", "warn"].map(function (x) { return '<option value="' + x + '">Bar color: ' + x + "</option>"; }).join(""); form.appendChild(fx.bar);
        }
        var r = el("div", "row"); r.appendChild(add); form.appendChild(r);
      }
      kind.onchange = drawForm; drawForm();
      var msg = el("div", "msg"); p.appendChild(msg);
      add.onclick = function () {
        var r;
        if (kind.value === "op") {
          r = {op: fx.op.value}; var bg = fx.bg.val(), fg = fx.fg.val();
          if (!/empty/.test(r.op)) { if (fx.v.value === "") { msg.className = "msg bad"; msg.textContent = "Give it a value."; return; } r.value = k === "num" ? Number(fx.v.value) : fx.v.value; }
          if (r.op === "between") { if (fx.v2.value === "") { msg.className = "msg bad"; msg.textContent = "Give the upper bound."; return; } r.value2 = Number(fx.v2.value); }
          if (!bg && !fg) { msg.className = "msg bad"; msg.textContent = "Pick a fill or a text color."; return; }
          if (bg) r.background = bg; if (fg) r.color = fg;
        } else if (kind.value === "scale") r = {scale: fx.sc.value.split(",")};
        else r = {bar: fx.bar.value};
        msg.textContent = ""; rules.push(r); drawList();
      };
      var row = el("div", "row"), clear = el("button", "wbbtn", "Clear all"), apply = el("button", "wbbtn", "Apply");
      row.appendChild(clear); row.appendChild(apply); p.appendChild(row);
      clear.onclick = function () { rules = []; drawList(); };
      apply.onclick = function () { S.cf = S.cf || {}; if (rules.length) S.cf[c] = rules; else delete S.cf[c]; closePop(); changedSoft(); };
    });
  }

  function columnsPop(anchor) {
    openPop(anchor, function (p) {
      p.appendChild(el("div", "sub", "Columns"));
      var box = el("div", "vals");
      allCols().forEach(function (c) {
        var lab = el("label"), cb = el("input"); cb.type = "checkbox"; cb.checked = S.h.indexOf(c) < 0;
        cb.onchange = function () { if (cb.checked) S.h = S.h.filter(function (x) { return x !== c; }); else S.h.push(c); changed(); };
        lab.appendChild(cb); lab.appendChild(el("span", null, esc(label(c)) + (S.f.some(function (f) { return f.n === c; }) ? ' <em>ƒ</em>' : ""))); lab.appendChild(el("em", null, kindLabel(K(c))));
        box.appendChild(lab);
      });
      p.appendChild(box);
    });
  }

  // ------------------------------------------------------------------ column profiles: a strip under the headers and a full profile per column
  var PROF = {};
  function profile(c) {  // {n, nn, nd, lo, hi, avg, med, bins, top} over the filtered rows; cached per view
    var key = epoch + "|" + c;
    if (PROF[key]) return PROF[key];
    var k = K(c), col = qi(c), notNull = [col + " IS NOT NULL"];
    var stats = "SELECT COUNT(*) AS n, COUNT(" + col + ") AS nn, approx_count_distinct(" + col + ") AS nd" +
      (k === "num" ? ", CAST(MIN(" + col + ") AS DOUBLE) AS lo, CAST(MAX(" + col + ") AS DOUBLE) AS hi, CAST(AVG(" + col + ") AS DOUBLE) AS avg, CAST(MEDIAN(" + col + ") AS DOUBLE) AS med"
        : k === "time" ? ", epoch_ms(MIN(CAST(" + col + " AS TIMESTAMP))) AS lo, epoch_ms(MAX(CAST(" + col + " AS TIMESTAMP))) AS hi" : "") + " FROM d" + where();
    return (PROF[key] = query(src() + stats).then(function (r) {
      var p = {}; Object.keys(r[0]).forEach(function (x) { p[x] = num(r[0][x]); });
      var top = query(src() + "SELECT CAST(" + col + " AS VARCHAR) AS v, COUNT(*) AS n FROM d" + where(null, notNull) + " GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 10");
      var bins = Promise.resolve(null);
      if ((k === "num" || k === "time") && p.hi != null && p.hi > p.lo) {
        var x = k === "time" ? "epoch_ms(CAST(" + col + " AS TIMESTAMP))" : "CAST(" + col + " AS DOUBLE)";
        bins = query(src() + "SELECT CAST(LEAST(FLOOR((" + x + " - (" + p.lo + ")) / " + (p.hi - p.lo) + " * 24), 23) AS INTEGER) AS b, COUNT(*) AS n FROM d" + where(null, notNull) + " GROUP BY 1");
      }
      return Promise.all([top, bins]).then(function (res) {
        p.top = res[0].map(function (t) { return {v: t.v, n: num(t.n)}; });
        if (res[1]) { p.bins = []; for (var i = 0; i < 24; i++) p.bins.push(0); res[1].forEach(function (b) { p.bins[num(b.b)] = num(b.n); }); }
        return p;
      });
    }));
  }
  function spark(bins, w, h) {
    var m = Math.max.apply(null, bins) || 1, bw = w / bins.length;
    return '<svg width="' + w + '" height="' + h + '" class="psv">' + bins.map(function (v, i) {
      var bh = v ? Math.max(1, Math.round(v / m * h)) : 0; return '<rect x="' + (i * bw).toFixed(1) + '" y="' + (h - bh) + '" width="' + Math.max(1, bw - 1).toFixed(1) + '" height="' + bh + '"/>';
    }).join("") + "</svg>";
  }
  function rangeText(c, p) { return K(c) === "time" ? fmtTime(p.lo, "day") + " → " + fmtTime(p.hi, "day") : fmtPlain(p.lo) + " – " + fmtPlain(p.hi); }
  function miniProfile(c, p) {
    var empty = p.n ? (p.n - p.nn) / p.n * 100 : 0, html;
    if (p.bins) html = spark(p.bins, width(c) - 18, 20) + '<div class="pl">' + esc(rangeText(c, p)) + "</div>";
    else if (p.nn && p.nd >= p.nn * 0.8 && p.nd > 10) html = '<div class="pl">nearly all different · ' + Number(p.nn).toLocaleString() + " values</div>";
    else {
      var tot = p.nn || 1;
      html = '<div class="pbar">' + p.top.slice(0, 5).map(function (t, i) { return '<span style="width:' + (t.n / tot * 100).toFixed(1) + "%;background:" + PALETTE[i] + '"></span>'; }).join("") + "</div>" +
        '<div class="pl">' + Number(p.nd).toLocaleString() + " distinct" + (p.top[0] ? " · " + esc(String(p.top[0].v).slice(0, 16)) + " " + Math.round(p.top[0].n / tot * 100) + "%" : "") + "</div>";
    }
    return html + (empty >= 0.5 ? '<div class="pl pe">' + (empty < 1 ? "<1" : Math.round(empty)) + "% empty</div>" : "");
  }
  function fillProfiles(table) {
    var my = epoch;
    table.querySelectorAll("th[data-p]").forEach(function (th) {
      var c = th.getAttribute("data-p");
      th.onclick = function () { profilePop(th, c); };
      profile(c).then(function (p) { if (my === epoch) th.querySelector(".pc").innerHTML = miniProfile(c, p); }).catch(function () { th.querySelector(".pc").textContent = ""; });
    });
  }
  function profilePop(anchor, c) {
    var k = K(c);
    openPop(anchor, function (pp) {
      pp.style.width = "330px";
      pp.innerHTML = '<div class="sub">' + esc(label(c)) + " · " + kindLabel(k) + '</div><div class="msg">Profiling…</div>';
      profile(c).then(function (p) {
        var empty = p.n - p.nn, stat = function (a, b) { return "<tr><td>" + a + "</td><td>" + b + "</td></tr>"; };
        var rows = stat("Rows", Number(p.n).toLocaleString()) + stat("Empty", Number(empty).toLocaleString() + (p.n ? " (" + (empty / p.n * 100).toFixed(1) + "%)" : "")) + stat("Distinct", "≈ " + Number(p.nd).toLocaleString());
        if (k === "num") rows += stat("Min / max", fmtPlain(p.lo) + " / " + fmtPlain(p.hi)) + stat("Average", fmtPlain(p.avg)) + stat("Median", fmtPlain(p.med));
        if (k === "time") rows += stat("From", esc(fmtTime(p.lo))) + stat("To", esc(fmtTime(p.hi)));
        var tot = p.nn || 1, m = p.top.length ? p.top[0].n : 1;
        pp.innerHTML = '<div class="sub">' + esc(label(c)) + " · " + kindLabel(k) + " · filtered rows</div>" +
          (p.bins ? '<div class="pbig">' + spark(p.bins, 306, 64) + '<div class="pl"><span>' + esc(k === "time" ? fmtTime(p.lo, "day") : fmtPlain(p.lo)) + "</span><span>" + esc(k === "time" ? fmtTime(p.hi, "day") : fmtPlain(p.hi)) + "</span></div></div>" : "") +
          '<table class="pst">' + rows + "</table>" +
          (p.top.length && !(k === "num" && p.nd > 30) && !(p.nd > 10 && p.nd >= p.nn * 0.8) ? '<div class="sub">Most common</div><div class="ptop">' + p.top.map(function (t) {
            return '<button type="button" data-v="' + esc(t.v) + '"><span class="pv">' + esc(k === "time" ? fmtTime(Number(new Date(t.v + "Z"))) || t.v : t.v) + '</span><span class="pn">' + Number(t.n).toLocaleString() + " · " + (t.n / tot * 100).toFixed(1) + '%</span><i style="width:' + (t.n / m * 100).toFixed(1) + '%"></i></button>';
          }).join("") + "</div>" : "");
        if (k !== "num" && k !== "time") pp.querySelectorAll(".ptop button").forEach(function (b) { b.title = "Filter to this value"; b.onclick = function () { S.q[c] = {v: [b.getAttribute("data-v")]}; closePop(); changed(); }; });
      }).catch(function (e) { pp.innerHTML = '<div class="msg bad">' + esc(cleanErr(e)) + "</div>"; });
    });
  }

  // ------------------------------------------------------------------ named views: the YAML's (everyone's) and the viewer's own (localStorage)
  var VKEY = "wbviews:" + location.pathname;
  function myViews() { try { var v = JSON.parse(localStorage.getItem(VKEY) || "[]"); return Array.isArray(v) ? v : []; } catch (e) { return []; } }
  function setMyViews(list) { try { localStorage.setItem(VKEY, JSON.stringify(list)); return true; } catch (e) { showErr("Couldn't save the view: this browser blocks localStorage."); return false; } }
  function stable(o) {  // JSON with sorted keys, to tell whether the view changed since it was opened or saved
    if (Array.isArray(o)) return "[" + o.map(stable).join(",") + "]";
    if (o && typeof o === "object") return "{" + Object.keys(o).sort().filter(function (k) { return k !== "vn" && o[k] !== undefined; }).map(function (k) { return JSON.stringify(k) + ":" + stable(o[k]); }).join(",") + "}";
    return JSON.stringify(o === undefined ? null : o);
  }
  function viewBase(name) {  // the state a named view starts from, or null
    var y = (CFG.views || []).filter(function (v) { return v.name === name; })[0];
    if (y) return viewState(y);
    var m = myViews().filter(function (v) { return v.name === name; })[0];
    return m ? m.state : null;
  }
  function viewModified() { if (!S.vn) return false; var b = viewBase(S.vn); return !!b && stable(b) !== stable(S); }
  function openView(st) {
    S = JSON.parse(JSON.stringify(st)); ranSql = null; open = {};
    if (sqlEd) sqlEd.value = S.sq || sqlStarter();
    changed();
  }
  function viewLink(name, st) {
    var base = location.origin + location.pathname + location.search;
    return st ? base + "#v=" + enc(st) : base + "#view=" + encodeURIComponent(name);
  }
  function copyText(text, b, done) {
    var orig = b.textContent;
    (navigator.clipboard ? navigator.clipboard.writeText(text) : Promise.reject()).then(function () { b.textContent = done; setTimeout(function () { b.textContent = orig; }, 1600); },
      function () { window.prompt("Copy this link", text); });
  }
  function viewsPop(anchor) {
    openPop(anchor, function (p) {
      p.style.width = "360px";
      var mod = viewModified();
      function rowFor(name, desc, onOpen, tools) {
        var r = el("div"); r.style.cssText = "display:flex;align-items:center;gap:4px";
        var b = el("button", "it", (S.vn === name ? "✓ " : "") + esc(name) + (desc ? '<div class="msg" style="margin:0">' + esc(desc) + "</div>" : "")); b.type = "button"; b.style.flex = "1";
        b.onclick = function () { closePop(); onOpen(); };
        r.appendChild(b);
        tools.forEach(function (t) { var x = el("button", "add", t[0]); x.type = "button"; x.title = t[1]; x.style.cssText = "border:0;background:none;color:var(--muted);cursor:pointer;padding:4px 6px;font:inherit;font-size:13px"; x.onclick = function (e) { e.stopPropagation(); t[2](x); }; r.appendChild(x); });
        p.appendChild(r);
      }
      if ((CFG.views || []).length) {
        p.appendChild(el("div", "sub", "Shared views"));
        CFG.views.forEach(function (v) { rowFor(v.name, v.description, function () { openView(viewState(v)); }, [["🔗", "Copy a link to this view", function (x) { copyText(viewLink(v.name), x, "✓"); }]]); });
      }
      if (CFG.saved_views) {
        var mine = myViews();
        p.appendChild(el("div", "sub", "My views · in this browser"));
        if (!mine.length) p.appendChild(el("div", "msg", "None yet: set up the grid, then save it here."));
        mine.forEach(function (v, i) {
          rowFor(v.name, null, function () { openView(v.state); }, [
            ["🔗", "Copy a link (it carries the whole view)", function (x) { copyText(viewLink(v.name, v.state), x, "✓"); }],
            ["✎", "Rename", function () {
              var n = window.prompt("Rename the view", v.name); if (n == null || !(n = n.trim()) || n === v.name) return;
              if (mine.some(function (o) { return o.name === n; })) { window.alert("There's already a view called " + n + "."); return; }
              v.state.vn = n; if (S.vn === v.name) S.vn = n; v.name = n; setMyViews(mine); save(); drawBar(lastTotal, null); viewsPop(anchor);
            }],
            ["×", "Delete", function () {
              if (!window.confirm("Delete the view " + v.name + " from this browser?")) return;
              mine.splice(i, 1); setMyViews(mine); if (S.vn === v.name) { delete S.vn; save(); } drawBar(lastTotal, null); viewsPop(anchor);
            }]
          ]);
        });
        p.appendChild(el("hr"));
        var mineNow = mine.filter(function (v) { return v.name === S.vn; })[0];
        if (mineNow && mod) item(p, "Update “" + esc(mineNow.name) + "” with these changes", function () { mineNow.state = JSON.parse(JSON.stringify(S)); mineNow.saved = Date.now(); setMyViews(mine); save(); drawBar(lastTotal, null); });
        var nm = el("input"); nm.type = "text"; nm.placeholder = "Save this view as…"; nm.value = S.vn && !mineNow ? S.vn + (mod ? " (copy)" : "") : "";
        var sv = el("button", "wbbtn", "Save"), r2 = el("div", "row"), msg = el("div", "msg");
        r2.appendChild(sv); p.appendChild(nm); p.appendChild(r2); p.appendChild(msg);
        sv.onclick = function () {
          var n = nm.value.trim(); if (!n) { msg.className = "msg bad"; msg.textContent = "Give it a name."; return; }
          var list = myViews(), at = list.filter(function (v) { return v.name === n; })[0];
          if (at && !window.confirm("Replace your view " + n + "?")) return;
          S.vn = n; var st = JSON.parse(JSON.stringify(S));
          if (at) { at.state = st; at.saved = Date.now(); } else list.push({name: n, state: st, saved: Date.now()});
          if (setMyViews(list)) { closePop(); save(); drawBar(lastTotal, null); }
        };
        nm.addEventListener("keydown", function (e) { if (e.key === "Enter") sv.click(); });
      }
      p.appendChild(el("hr"));
      item(p, "Starting view (reset)", function () { S = initial(); ranSql = null; if (sqlEd) sqlEd.value = S.sq || sqlStarter(); changed(); });
    });
  }

  // ------------------------------------------------------------------ toolbar
  var lastTotal = null;
  function drawBar(total, ms) {
    if (total != null) lastTotal = total;
    bar.innerHTML = "";
    function btn(text, fn, on) { var b = el("button", "wbbtn" + (on ? " on" : ""), text); b.type = "button"; b.onclick = function () { fn(b); }; bar.appendChild(b); return b; }
    var modes = [["grid", "Grid"]].concat(CFG.pivot && S.p ? [["pivot", "Pivot"]] : []).concat(CFG.sql ? [["sql", "SQL"]] : []);
    if (modes.length > 1) {
      var seg = el("span", "wbseg"); bar.appendChild(seg);
      modes.forEach(function (m) {
        var b = el("button", (S.m || "grid") === m[0] ? "on" : "", m[1]); b.type = "button"; seg.appendChild(b);
        b.onclick = function () { if ((S.m || "grid") === m[0]) return; S.m = m[0]; if (m[0] === "pivot") pivotSeed(); changed(); };
      });
    }
    if ((CFG.views || []).length || CFG.saved_views) {
      var vb = btn("Views" + (S.vn ? ": " + S.vn + (viewModified() ? " •" : "") : "") + " ▾", function (b) { viewsPop(b); }, !!S.vn);
      vb.title = S.vn && viewModified() ? "Changed since the view was opened" : "Named views";
    }
    btn("+ Column", function (b) { formulaPop(b, ""); });
    btn("Columns", function (b) { columnsPop(b); });
    if (CFG.tables && !isSql()) btn("Join", function (b) { joinPop(b, null); }, joins().length > 0);
    btn("Chart", function () { if (S.c) { S.x.chartOff = !S.x.chartOff; } else { var v = visible(); var x = v.filter(function (c) { return K(c) === "time"; })[0] || v.filter(function (c) { return K(c) === "text"; })[0] || v[0]; S.c = {k: "bar", x: x, b: "day", y: "", a: "count", g: ""}; S.x.chartOff = false; } changed(); }, S.c && !S.x.chartOff);
    if (!isPivot()) btn("Profile", function () { S.x.prof = !S.x.prof; changedSoft(); }, S.x.prof && !groups().length);
    btn("Download CSV", function () { downloadCsv(); });
    btn("Copy link to this view", function (b) { save(); (navigator.clipboard ? navigator.clipboard.writeText(location.href) : Promise.reject()).then(function () { b.textContent = "Link copied: it opens this exact view"; setTimeout(function () { b.textContent = "Copy link to this view"; }, 2000); }, function () { window.prompt("Copy this link", location.href); }); });
    btn("Reset", function () { S = initial(); ranSql = null; if (sqlEd) sqlEd.value = S.sq || sqlStarter(); changed(); });
    if (!isSql()) joins().forEach(function (j) {
      var i = S.j.indexOf(j), t = tableCfg(j.t);
      var ch = el("span", "wbchip", "⋈ <b>" + esc(t.label || t.name) + "</b> " + (j.h === "inner" ? "inner" : "left") + " on " + esc(j.on.map(function (pr) { return pr[0] + " = " + pr[1]; }).join(", ")) + '<i title="Remove">×</i>');
      ch.onclick = function () { joinPop(ch, i); };
      ch.querySelector("i").onclick = function (e) { e.stopPropagation(); S.j.splice(i, 1); changed(); };
      bar.appendChild(ch);
    });
    groups().forEach(function (g, i) {
      var ch = el("span", "wbchip", "Group " + (i + 1) + ": <b>" + esc(label(g.c)) + (g.b ? " (" + g.b + ")" : "") + "</b><i title=\"Remove\">×</i>");
      ch.querySelector("i").onclick = function (e) { e.stopPropagation(); S.g.splice(i, 1); changed(); };
      bar.appendChild(ch);
    });
    Object.keys(S.q).forEach(function (c) {
      if (allCols().indexOf(c) < 0) return;
      var f = S.q[c], d = f.v ? f.v.slice(0, 3).map(function (v) { return v == null ? "(empty)" : v; }).join(", ") + (f.v.length > 3 ? " +" + (f.v.length - 3) : "")
        : f.s ? "contains “" + f.s + "”" : f.from || f.to ? (f.from || "…") + " → " + (f.to || "…") : (f.lo !== "" && f.lo != null ? "≥ " + f.lo : "") + (f.hi !== "" && f.hi != null ? " ≤ " + f.hi : "");
      var ch = el("span", "wbchip", esc(label(c)) + ": <b>" + esc(d) + "</b><i title=\"Clear\">×</i>");
      ch.onclick = function () { filterPop(ch, c); };
      ch.querySelector("i").onclick = function (e) { e.stopPropagation(); delete S.q[c]; changed(); };
      bar.appendChild(ch);
    });
    var meta = el("span", "wbmeta", total == null ? "" : Number(total).toLocaleString() + (isSql() ? " result rows" : joins().length ? " rows (" + Number(CFG.rows || 0).toLocaleString() + " before joins)" : " of " + Number(CFG.rows || 0).toLocaleString() + " rows") + (ms != null ? " · " + ms + " ms" : ""));
    bar.appendChild(meta);
  }

  // ------------------------------------------------------------------ the grid: detail rows (virtual scroll) or grouped (levels with subtotals)
  var detail = null;
  function colHead(c, extra) {
    var isF = S.f.some(function (f) { return f.n === c; }), s = S.s && S.s.c === c ? (S.s.d ? " ↓" : " ↑") : "";
    return '<th class="' + (isF ? "fx" : "") + '" data-c="' + esc(c) + '" style="width:' + width(c) + 'px"><div class="wbh"><span title="' + esc(c) + '">' + esc(label(c)) + "</span><em>" + (extra || "") + s + " ▾</em></div></th>";
  }
  function width(c) { var k = K(c); return k === "num" ? 120 : k === "time" ? 150 : k === "bool" ? 90 : 180; }
  function badHeads() {
    return S.f.filter(function (f) { return ERR[f.n]; }).map(function (f) {
      return '<th class="fx bad" data-bad="' + esc(f.n) + '" style="width:200px"><div class="wbh" title="' + esc(ERR[f.n]) + '"><span>' + esc(label(f.n)) + "</span><em>⚠ ▾</em></div></th>";
    }).join("");
  }
  function wireHeads(table) {
    table.querySelectorAll("th[data-c]").forEach(function (th) { th.onclick = function () { headerMenu(th, th.getAttribute("data-c")); }; });
    table.querySelectorAll("th[data-bad]").forEach(function (th) {
      th.onclick = function () {
        var n = th.getAttribute("data-bad");
        openPop(th, function (p) {
          p.appendChild(el("div", "msg bad", esc(ERR[n])));
          item(p, "Edit formula…", function () { formulaPop(th, n); });
          item(p, "Delete column", function () { S.f = S.f.filter(function (f) { return f.n !== n; }); changed(); });
        });
      };
    });
  }
  function linkFor(c, row) {
    var t = CFG.links && CFG.links[c]; if (!t) return null;
    var whole = /^\{([^{}]+)\}$/.exec(String(t));  // {url}: the column already holds the link
    if (whole) { var w = row[whole[1]]; w = w == null ? "" : String(plain(w, K(whole[1]))); return /^https?:\/\//i.test(w) ? w : null; }
    var ok = true, u = String(t).replace(/\{([^{}]+)\}/g, function (_, k) { var v = row[k]; if (v == null || v === "") { ok = false; return ""; } return encodeURIComponent(plain(v, K(k))); });
    return ok && /^https?:\/\//i.test(u) ? u : null;
  }
  function cellHtml(c, v, row) {
    var k = K(c), h = fmt(v, k), href = row && v != null ? linkFor(c, row) : null, st = S.cf && S.cf[c] ? cfStyle(S.cf[c], k === "num" ? num(v) : v == null ? v : plain(v, k), RNG[c]) : "";
    return '<td class="' + (k === "num" ? "n" : "") + '"' + (st ? ' style="' + st + '"' : "") + ' title="' + esc(plain(v, k)) + '">' + (href ? '<a href="' + esc(href) + '" target="_blank" rel="noopener noreferrer">' + h + "</a>" : h) + "</td>";
  }

  function drawDetail(total) {
    var cols = visible(), extra = linkCols(cols), my = epoch;
    // the filtered, sorted view is numbered once into a temp table, so scrolling reads ranges instead of re-sorting
    var sel = cols.concat(extra).map(function (c) { return out(c) + " AS " + qi(c); }).join(", ");
    var ob = orderBy().replace(" ORDER BY ", "");
    var ready = query("CREATE OR REPLACE TEMP TABLE wbview AS " + src() + "SELECT " + sel + ", ROW_NUMBER() OVER (" + (ob ? "ORDER BY " + ob : "") + ") AS __r FROM d" + where());
    detail = {cols: cols, extra: extra, total: total, blocks: {}, pending: {}, ready: ready};
    var w = 56 + cols.reduce(function (a, c) { return a + width(c); }, 0);
    var profRow = S.x.prof ? '<tr class="prof"><th class="rn"></th>' + cols.map(function (c) { return '<th data-p="' + esc(c) + '" title="Click for the full profile"><div class="pc"><div class="pl">…</div></div></th>'; }).join("") + "</tr>" : "";
    grid.innerHTML = '<table style="width:' + w + 'px"><thead><tr><th class="rn">#</th>' + cols.map(function (c) { return colHead(c); }).join("") + badHeads() + "</tr>" + profRow + "</thead><tbody></tbody></table>";
    wireHeads(grid.querySelector("table"));
    if (S.x.prof) fillProfiles(grid.querySelector("table"));
    grid.onscroll = function () { if (my === epoch) paint(); };
    paint();
  }
  function linkCols(cols) {
    var need = [];
    Object.keys(CFG.links || {}).forEach(function (c) { String(CFG.links[c]).replace(/\{([^{}]+)\}/g, function (_, k) { if (cols.indexOf(k) < 0 && need.indexOf(k) < 0 && allCols().indexOf(k) >= 0) need.push(k); }); });
    return need;
  }
  function fetchBlock(b) {
    var d = detail, my = epoch;
    if (d.blocks[b] || d.pending[b]) return;
    d.pending[b] = true;
    d.ready.then(function () {
      return query("SELECT * EXCLUDE (__r) FROM wbview WHERE __r > " + b * BLOCK + " AND __r <= " + (b + 1) * BLOCK + " ORDER BY __r");
    }).then(function (rows) {
      if (my !== epoch) return;
      d.blocks[b] = rows; delete d.pending[b]; paint();
    }).catch(function (e) { delete d.pending[b]; showErr(cleanErr(e)); });
  }
  function paint() {
    var d = detail; if (!d) return;
    var tb = grid.querySelector("tbody"); if (!tb) return;
    // browsers cap element heights (~16-33M px), so past MAXH the scrollbar maps proportionally onto the rows
    var full = d.total * ROWH + (S.x.prof ? 130 : 60), h = Math.min(full, MAXH), ch = grid.clientHeight, top = grid.scrollTop;
    var scale = full > h && h > ch ? (full - ch) / (h - ch) : 1, pos = top * scale, at = Math.floor(pos / ROWH);
    var first = Math.max(0, at - 10), n = Math.ceil(ch / ROWH) + 20, last = Math.min(d.total, first + n);
    var topH = Math.max(0, Math.round(top - (pos - at * ROWH) - (at - first) * ROWH));
    for (var b = Math.floor(first / BLOCK); b <= Math.floor(Math.max(first, last - 1) / BLOCK); b++) fetchBlock(b);
    var span = d.cols.length + 1, html = '<tr class="sp"><td colspan="' + span + '" style="height:' + topH + 'px"></td></tr>';
    for (var i = first; i < last; i++) {
      var blk = d.blocks[Math.floor(i / BLOCK)], row = blk && blk[i % BLOCK];
      html += "<tr><td class=\"rn\">" + (i + 1) + "</td>" + (row ? d.cols.map(function (c) { return cellHtml(c, row[c], row); }).join("") : d.cols.map(function () { return "<td></td>"; }).join("")) + "</tr>";
    }
    html += '<tr class="sp"><td colspan="' + span + '" style="height:' + Math.max(0, h - topH - (last - first) * ROWH) + 'px"></td></tr>';
    if (!d.total) html = '<tr><td colspan="' + span + '" style="padding:30px;text-align:center;color:var(--muted)">No rows match the filters.</td></tr>';
    tb.innerHTML = html;
  }

  // grouped: one level at a time; a group row opens the next level (or the rows themselves at the last level)
  var open = {};
  function drawGroups() {
    detail = null; grid.onscroll = null;
    var gs = groups(), aggCols = Object.keys(S.a).filter(function (c) { return allCols().indexOf(c) >= 0 && !gs.some(function (g) { return g.c === c; }); });
    var w = 280 + 110 + aggCols.length * 140;
    var head = '<tr><th style="width:280px"><div class="wbh"><span>' + gs.map(function (g) { return esc(label(g.c)) + (g.b ? " (" + g.b + ")" : ""); }).join(" › ") + "</span></div></th>" +
      '<th data-c="__n" style="width:110px"><div class="wbh"><span>Rows</span><em>' + (S.s && S.s.c === "__n" ? (S.s.d ? "↓" : "↑") : "") + "</em></div></th>" +
      aggCols.map(function (c) { return colHead(c, {sum: "sum", avg: "avg", min: "min", max: "max", count_distinct: "distinct"}[S.a[c]]); }).join("") + "</tr>";
    grid.innerHTML = '<table style="width:' + w + 'px"><thead>' + head + "</thead><tbody></tbody></table>";
    var table = grid.querySelector("table"), tb = table.querySelector("tbody");
    wireHeads(table);
    var nth = table.querySelector('th[data-c="__n"]'); nth.onclick = function () { S.s = {c: "__n", d: !(S.s && S.s.c === "__n" && S.s.d)}; changed(); };
    var my = epoch;
    function aggSel() { return ["COUNT(*) AS __n"].concat(aggCols.map(function (c) { return aggOut(c, S.a[c]) + " AS " + qi(c); })).join(", "); }
    function aggCells(r) {
      return '<td class="n">' + Number(num(r.__n)).toLocaleString() + "</td>" + aggCols.map(function (c) {
        var a = S.a[c], k = (a === "min" || a === "max") ? K(c) : "num", rules = S.cf && S.cf[c] ? S.cf[c].filter(function (x) { return x.op; }) : null;
        var st = rules && rules.length ? cfStyle(rules, k === "num" ? num(r[c]) : r[c], null) : "";
        return '<td class="' + (k === "num" ? "n" : "") + '"' + (st ? ' style="' + st + '"' : "") + '>' + fmt(r[c], k) + "</td>";
      }).join("");
    }
    function order(level) {
      var g = gs[level];
      if (S.s && S.s.c === "__n") return " ORDER BY __n " + (S.s.d ? "DESC" : "ASC");
      if (S.s && aggCols.indexOf(S.s.c) >= 0) return " ORDER BY " + qi(S.s.c) + (S.s.d ? " DESC" : " ASC") + " NULLS LAST";
      return g.b ? " ORDER BY k DESC NULLS LAST" : " ORDER BY __n DESC";
    }
    query(src() + "SELECT " + aggSel() + " FROM d" + where()).then(function (t) {
      if (my !== epoch) return;
      var tr = el("tr", "tot"); tr.innerHTML = "<td>Total</td>" + aggCells(t[0]); tb.appendChild(tr);
      level(0, [], tr);
    }).catch(function (e) { showErr(cleanErr(e)); });
    function level(lv, path, after) {
      var g = gs[lv], conds = path.map(function (pv, j) { return groupKeyCond(gs[j], pv); });
      var keyOut = g.b ? "epoch_ms(" + g.expr + ")" : "CAST(" + g.expr + " AS VARCHAR)";
      return query(src() + "SELECT " + keyOut + " AS k, " + aggSel() + " FROM d" + where(null, conds) + " GROUP BY 1" + order(lv) + " LIMIT 1001").then(function (rows) {
        if (my !== epoch) return;
        var anchor = after, made = [];
        rows.slice(0, 1000).forEach(function (r) {
          var id = path.concat([r.k]).map(function (x) { return String(num(x)); }).join("\u0001"), isOpen = !!open[id];
          var tr = el("tr", "g l" + Math.min(lv, 1));
          var keyTxt = r.k == null ? '<span class="wbnull">(empty)</span>' : g.b ? esc(fmtTime(num(r.k), g.b)) : esc(r.k);
          tr.innerHTML = '<td style="padding-left:' + (8 + lv * 18) + 'px"><span class="tw">' + (isOpen ? "▾" : "▸") + "</span>" + keyTxt + "</td>" + aggCells(r);
          anchor.after(tr); anchor = tr; made.push(tr);
          tr.onclick = function () { open[id] = !open[id]; changedSoft(); };
          if (isOpen) {
            var holder = el("tr"); holder.style.display = "none"; tr.after(holder); anchor = holder;
            (lv + 1 < gs.length ? level(lv + 1, path.concat([r.k]), holder) : rowsUnder(path.concat([r.k]), holder, lv + 1));
          }
        });
        if (rows.length > 1000) { var more = el("tr", "more"); more.innerHTML = '<td colspan="' + (2 + aggCols.length) + '">Showing the first 1,000 groups; filter to narrow down.</td>'; anchor.after(more); }
      }).catch(function (e) { showErr(cleanErr(e)); });
    }
    function rowsUnder(path, holder, depth) {
      var cols = visible(), extra = linkCols(cols), conds = path.map(function (pv, j) { return groupKeyCond(gs[j], pv); });
      var sel = cols.concat(extra).map(function (c) { return out(c) + " AS " + qi(c); }).join(", ");
      return query(src() + "SELECT " + sel + " FROM d" + where(null, conds) + orderBy() + " LIMIT 101").then(function (rows) {
        if (my !== epoch) return;
        var tr = el("tr"), td = el("td"); td.colSpan = 2 + aggCols.length; td.style.padding = "4px 8px 8px " + (8 + depth * 18) + "px"; td.style.height = "auto";
        var inner = '<div style="overflow:auto;max-height:320px;border:1px solid var(--border);border-radius:8px"><table style="width:' + cols.reduce(function (a, c) { return a + width(c); }, 0) + 'px;table-layout:fixed"><thead><tr>' +
          cols.map(function (c) { return '<th style="width:' + width(c) + 'px;position:static"><div class="wbh"><span>' + esc(label(c)) + "</span></div></th>"; }).join("") + "</tr></thead><tbody>" +
          rows.slice(0, 100).map(function (r) { return "<tr>" + cols.map(function (c) { return cellHtml(c, r[c], r); }).join("") + "</tr>"; }).join("") + "</tbody></table></div>" +
          (rows.length > 100 ? '<div class="msg" style="margin-top:4px">First 100 rows; filter or ungroup to see all.</div>' : "");
        td.innerHTML = inner; tr.appendChild(td); holder.after(tr);
      }).catch(function (e) { showErr(cleanErr(e)); });
    }
  }

  // ------------------------------------------------------------------ pivot: rows x columns x values, as DuckDB SQL (ROLLUP + conditional aggregation)
  var AGG_NAME = {count: "Count", count_distinct: "Distinct", sum: "Sum", avg: "Average", min: "Min", max: "Max"};
  var lastPiv = null;
  function valLabel(v) { return v.a === "count" ? "Rows" : AGG_NAME[v.a] + " of " + label(v.c); }
  function dimLabel(dm) { return label(dm.c) + (dm.b ? " (" + dm.b + ")" : ""); }
  function keyLabel(dm, v) { return v === null || v === undefined ? '<span class="wbnull">(empty)</span>' : esc(keyPlain(dm, v)); }
  function keyPlain(dm, v) {
    if (v === null || v === undefined) return "(empty)";
    if (dm.time && dm.b === "quarter") { var d = new Date(v); return isNaN(d) ? "" : d.getUTCFullYear() + " Q" + (Math.floor(d.getUTCMonth() / 3) + 1); }
    return dm.time ? fmtTime(v, dm.b) : String(v);
  }
  function pivotSeed() {  // switching to an empty pivot: start from the first short text column, counting rows
    var P = S.p; if (P.r.length || P.c.length) return;
    var vis = visible(), c = vis.filter(function (x) { return K(x) === "text" && !/id$/i.test(x); })[0] || vis.filter(function (x) { return K(x) === "time"; })[0];
    if (c) P.r.push(K(c) === "time" ? c + ":month" : c);
  }
  function pivotSpec() {
    var P = S.p, all = allCols();
    var vals = P.v.filter(function (v) { return v.a === "count" || all.indexOf(v.c) >= 0; }).map(function (v) {
      return {c: v.c, a: v.a, kind: v.a === "min" || v.a === "max" ? (K(v.c) === "bool" ? "num" : K(v.c)) : "num"};
    });
    return {src: src(), where: where(), rows: P.r.map(dimOf).filter(Boolean), cols: P.c.map(dimOf).filter(Boolean),
            vals: vals.length ? vals : [{c: "", a: "count", kind: "num"}], maxCols: (CFG.pivot && CFG.pivot.max_columns) || 50, maxRows: 5000};
  }
  function drawPivot() {
    detail = null; grid.onscroll = null;
    var o = pivotSpec(), my = epoch;
    drawPivotBar(o, null);
    grid.innerHTML = '<div class="wbload">Pivoting…</div>';
    (o.cols.length ? query(pivotKeysSql(o)) : Promise.resolve([])).then(function (krows) {
      var keys = krows.map(function (r) { return o.cols.map(function (_, j) { var v = r["__k" + j]; return v === null || v === undefined ? null : num(v); }); });
      var total = krows.length ? Number(num(krows[0].__total)) : 0;
      return query(pivotSql(o, keys)).then(function (res) {
        if (my !== epoch) return;
        lastPiv = {o: o, keys: keys, total: total, res: res};
        renderPivot();
      });
    }).catch(function (e) { if (my === epoch) { grid.innerHTML = ""; showErr(cleanErr(e)); } });
  }
  // The ROLLUP rows as a tree: level = how many row levels a row has (0 = the grand total).
  function pivotTree(o, res) {
    var nodes = {}, root = null, rows = res.slice(0, o.rows.length ? o.maxRows : 1);
    rows.forEach(function (r) {
      var lv = 0; while (lv < o.rows.length && Number(num(r["__g" + lv])) === 0) lv++;
      var path = []; for (var i = 0; i < lv; i++) { var v = r["__r" + i]; path.push(v === null || v === undefined ? null : num(v)); }
      var n = {lv: lv, path: path, id: JSON.stringify(path), r: r, kids: []};
      nodes[n.id] = n;
      if (lv === 0) root = n; else { var par = nodes[JSON.stringify(path.slice(0, -1))]; if (par) par.kids.push(n); }
    });
    return {root: root, nodes: nodes, cut: o.rows.length && res.length > o.maxRows};
  }
  function renderPivot() {
    var L = lastPiv; if (!L) return;
    var o = L.o, keys = L.keys, P = S.p, nv = o.vals.length, nk = o.cols.length ? keys.length : 0;
    var showT = !o.cols.length || P.rt !== false, tree = pivotTree(o, L.res);
    drawPivotBar(o, L);
    var colIds = [];  // [{id, field, v}] in column order
    for (var ki = 0; ki < nk; ki++) for (var vi = 0; vi < nv; vi++) colIds.push({id: "x" + JSON.stringify(keys[ki]) + "|" + vi, f: "__x" + ki + "_" + vi, v: o.vals[vi], t: false});
    if (showT) o.vals.forEach(function (v, vi) { colIds.push({id: "t|" + vi, f: "__t" + vi, v: v, t: true}); });
    // sorting siblings: by a column's value, or by the row label (default, ascending)
    var srt = P.s, sf = null;
    if (srt && srt.k !== "__label") { var hit = colIds.filter(function (c) { return c.id === srt.k; })[0]; sf = hit ? hit.f : null; }
    function cmp(a, b) {
      var x, y;
      if (sf) { x = num(a.r[sf]); y = num(b.r[sf]); } else { x = a.path[a.path.length - 1]; y = b.path[b.path.length - 1]; }
      if (x === y) return 0; if (x === null || x === undefined) return 1; if (y === null || y === undefined) return -1;
      var d = typeof x === "number" && typeof y === "number" ? x - y : String(x).localeCompare(String(y), undefined, {numeric: true});
      return (sf ? srt.d !== false : srt && srt.d) ? -d : d;
    }
    var w = 260 + colIds.length * 120, head = "", hrows = o.cols.length + (nv > 1 || !o.cols.length ? 1 : 0);
    var sortMark = function (id) { return srt && srt.k === id ? (srt.d !== false ? " ↓" : " ↑") : ""; };
    var rowHead = '<th class="rl srt" data-s="__label" rowspan="' + Math.max(1, hrows) + '" style="width:260px"><div class="wbh"><span>' +
      (o.rows.length ? o.rows.map(function (dm) { return esc(dimLabel(dm)); }).join(" › ") : "&nbsp;") + "</span><em>" + (srt && srt.k === "__label" ? (srt.d ? "↓" : "↑") : "") + "</em></div></th>";
    o.cols.forEach(function (dm, j) {
      head += "<tr>" + (j === 0 ? rowHead : "");
      var leaf = j === o.cols.length - 1 && nv === 1;
      for (var a = 0; a < nk;) {
        var b = a + 1, pre = JSON.stringify(keys[a].slice(0, j + 1));
        while (b < nk && JSON.stringify(keys[b].slice(0, j + 1)) === pre) b++;
        var id = leaf ? "x" + JSON.stringify(keys[a]) + "|0" : null;
        head += '<th colspan="' + (b - a) * nv + '"' + (leaf ? ' class="srt" data-s="' + esc(id) + '"' : "") + ' title="' + esc(dimLabel(dm) + ": " + keyPlain(dm, keys[a][j])) + '"><div class="wbh"><span>' + keyLabel(dm, keys[a][j]) + "</span><em>" + (leaf ? sortMark(id) : "") + "</em></div></th>";
        a = b;
      }
      if (j === 0 && showT) head += '<th class="t' + (nv === 1 ? ' srt" data-s="t|0' : "") + '" colspan="' + nv + '" rowspan="' + o.cols.length + '"><div class="wbh"><span>Total</span><em>' + (nv === 1 ? sortMark("t|0") : "") + "</em></div></th>";
      head += "</tr>";
    });
    if (nv > 1 || !o.cols.length) {
      head += "<tr>" + (o.cols.length ? "" : rowHead) + colIds.map(function (c) {
        return '<th class="srt' + (c.t && o.cols.length ? " t" : "") + '" data-s="' + esc(c.id) + '"><div class="wbh"><span>' + esc(valLabel(c.v)) + "</span><em>" + sortMark(c.id) + "</em></div></th>";
      }).join("") + "</tr>";
    }
    var body = "", cl = P.cl || [], prng = {}, leaves = Object.keys(tree.nodes).map(function (id) { return tree.nodes[id]; }).filter(function (n) { return n.lv === o.rows.length; });
    o.vals.forEach(function (v, vi) {  // a value's cells (not totals) share one range, so a scale reads across the whole pivot
      if (!(S.cf && S.cf[v.c]) || v.kind !== "num") return;
      var xs = []; leaves.forEach(function (n) { colIds.forEach(function (c) { if (!c.t && c.v === v) { var x = num(n.r[c.f]); if (x != null) xs.push(x); } }); });
      if (!o.cols.length) leaves.forEach(function (n) { var x = num(n.r["__t" + vi]); if (x != null) xs.push(x); });
      if (xs.length) prng[vi] = {lo: Math.min.apply(null, xs), hi: Math.max.apply(null, xs)};
    });
    function cells(r, leaf) {
      return colIds.map(function (c) {
        var k = c.v.kind, vi = o.vals.indexOf(c.v), rules = S.cf && c.v.c && S.cf[c.v.c], x = num(r[c.f]);
        var st = rules && k === "num" ? cfStyle(leaf && (!c.t || !o.cols.length) ? rules : rules.filter(function (q) { return q.op; }), x, prng[vi]) : "";
        return '<td class="' + (k === "num" ? "n" : "") + (c.t && o.cols.length ? " t" : "") + '"' + (st ? ' style="' + st + '"' : "") + ">" + fmt(r[c.f], k) + "</td>";
      }).join("");
    }
    function emit(n) {
      var leaf = n.lv >= o.rows.length, closed = cl.indexOf(n.id) >= 0, dm = o.rows[n.lv - 1];
      body += '<tr class="' + (leaf ? "" : "sub l" + (n.lv - 1)) + '" data-id="' + esc(n.id) + '"><td class="lab" style="padding-left:' + (8 + (n.lv - 1) * 18) + 'px">' +
        (leaf ? (o.rows.length > 1 ? '<span class="tw"></span>' : "") : '<span class="tw">' + (closed ? "▸" : "▾") + "</span>") + keyLabel(dm, n.path[n.path.length - 1]) + "</td>" + cells(n.r, leaf) + "</tr>";
      if (!leaf && !closed) n.kids.slice().sort(cmp).forEach(emit);
    }
    if (tree.root && o.rows.length) tree.root.kids.slice().sort(cmp).forEach(emit);
    if (tree.root && (P.ct !== false || !o.rows.length)) body += '<tr class="tot"><td>' + (o.rows.length ? "Total" : "All rows") + "</td>" + cells(tree.root.r) + "</tr>";
    if (!tree.root) body = '<tr><td colspan="' + (1 + colIds.length) + '" style="padding:30px;text-align:center;color:var(--muted)">No rows match the filters.</td></tr>';
    grid.innerHTML = '<table class="pv" style="width:' + w + 'px"><thead>' + head + "</thead><tbody>" + body + "</tbody></table>";
    grid.querySelectorAll("th[data-s]").forEach(function (th) {
      th.onclick = function () {
        var k = th.getAttribute("data-s"), cur = S.p.s;
        // a value column sorts high to low, then low to high, then back to labels; the label column flips
        if (k === "__label") S.p.s = {k: k, d: !(cur && cur.k === k && cur.d)};
        else S.p.s = !cur || cur.k !== k ? {k: k, d: true} : cur.d ? {k: k, d: false} : null;
        save(); renderPivot();
      };
    });
    grid.querySelectorAll("tr.sub td.lab").forEach(function (td) {
      td.onclick = function () {
        var id = td.parentNode.getAttribute("data-id"), list = S.p.cl || (S.p.cl = []), i = list.indexOf(id);
        if (i >= 0) list.splice(i, 1); else list.push(id);
        save(); renderPivot();
      };
    });
  }
  function drawPivotBar(o, L) {
    var P = S.p;
    pivBox.innerHTML = "";
    function zone(title, list, kind) {
      var z = el("span", "zone"); z.appendChild(el("span", "zl", title)); pivBox.appendChild(z);
      list.forEach(function (x, i) {
        var txt = kind === "v" ? valLabel(x) : (function () { var dm = dimOf(x); return dm ? dimLabel(dm) : x; })();
        var ch = el("span", "wbchip", "<b>" + esc(txt) + '</b><i title="Remove">×</i>');
        ch.onclick = function () { pivotChipPop(ch, kind, i); };
        ch.querySelector("i").onclick = function (e) { e.stopPropagation(); list.splice(i, 1); changed(); };
        z.appendChild(ch);
      });
      var add = el("button", "add", "+ " + (kind === "v" ? "Value" : kind === "r" ? "Row" : "Column")); add.type = "button";
      add.onclick = function () { pivotAddPop(add, kind); };
      z.appendChild(add);
    }
    zone("Rows", P.r, "r"); zone("Columns", P.c, "c"); zone("Values", P.v, "v");
    [["rt", "Row totals"], ["ct", "Column totals"]].forEach(function (t) {
      var lab = el("label"), cb = el("input"); cb.type = "checkbox"; cb.checked = P[t[0]] !== false;
      cb.onchange = function () { P[t[0]] = cb.checked; save(); renderPivot(); };
      lab.appendChild(cb); lab.appendChild(document.createTextNode(t[1])); pivBox.appendChild(lab);
    });
    if (P.r.length > 1) {
      var ex = el("button", "add", "Expand all"), co = el("button", "add", "Collapse all"); ex.type = co.type = "button";
      ex.onclick = function () { P.cl = []; save(); renderPivot(); };
      co.onclick = function () { if (!lastPiv) return; var t = pivotTree(lastPiv.o, lastPiv.res); P.cl = Object.keys(t.nodes).filter(function (id) { return t.nodes[id].lv === 1; }); save(); renderPivot(); };
      pivBox.appendChild(ex); pivBox.appendChild(co);
    }
    var notes = [];
    if (L && L.o.cols.length && L.total > L.keys.length) notes.push("the " + L.keys.length + " most common of " + L.total.toLocaleString() + " column values");
    if (L && pivotTree(L.o, L.res).cut) notes.push("the first " + L.o.maxRows.toLocaleString() + " rows; filter to narrow down");
    if (notes.length) pivBox.appendChild(el("span", "note", "Showing " + esc(notes.join(" and "))));
  }
  function pivotAddPop(anchor, kind) {
    var P = S.p;
    openPop(anchor, function (p) {
      p.appendChild(el("div", "sub", kind === "v" ? "Add a value" : "Add a " + (kind === "r" ? "row" : "column") + " level"));
      if (kind === "v") item(p, "Count rows", function () { P.v.push({c: "", a: "count"}); changed(); });
      var box = el("div", "vals"); p.appendChild(box);
      allCols().forEach(function (c) {
        var k = K(c), b = el("button", "it", esc(label(c)) + ' <em style="font-style:normal;color:var(--muted);font-size:11.5px">' + kindLabel(k) + "</em>"); b.type = "button";
        b.onclick = function () {
          closePop();
          if (kind === "v") P.v.push({c: c, a: k === "num" ? "sum" : "count_distinct"});
          else (kind === "r" ? P.r : P.c).push(k === "time" ? c + ":month" : c);
          changed();
        };
        box.appendChild(b);
      });
    });
  }
  function pivotChipPop(anchor, kind, i) {
    var P = S.p, list = kind === "v" ? P.v : kind === "r" ? P.r : P.c;
    openPop(anchor, function (p) {
      if (kind === "v") {
        var v = list[i], k = v.c ? K(v.c) : null;
        p.appendChild(el("div", "sub", v.c ? esc(label(v.c)) : "Rows"));
        (v.c ? (k === "num" ? ["sum", "avg", "min", "max", "count_distinct", "count"] : ["count_distinct", "min", "max", "count"]) : ["count"]).forEach(function (a) {
          item(p, (v.a === a ? "✓ " : "") + (a === "count" ? "Count rows" : AGG_NAME[a] === "Distinct" ? "Count distinct" : AGG_NAME[a]), function () { v.a = a; changed(); });
        });
      } else {
        var parts = String(list[i]).split(":"), c = parts[0];
        p.appendChild(el("div", "sub", esc(label(c))));
        if (K(c) === "time") ["day", "week", "month", "quarter", "year"].forEach(function (b) { item(p, ((parts[1] || "day") === b ? "✓ " : "") + "By " + b, function () { list[i] = c + ":" + b; changed(); }); });
        item(p, "Move to " + (kind === "r" ? "columns" : "rows"), function () { var x = list.splice(i, 1)[0]; (kind === "r" ? P.c : P.r).push(x); changed(); });
        if (i > 0) item(p, "Move up a level", function () { var x = list.splice(i, 1)[0]; list.splice(i - 1, 0, x); changed(); });
      }
      p.appendChild(el("hr"));
      item(p, "Remove", function () { list.splice(i, 1); changed(); });
    });
  }
  function pivotCsv() {
    var o = lastPiv.o, keys = lastPiv.keys, tree = pivotTree(o, lastPiv.res), nv = o.vals.length, head = o.rows.map(dimLabel), fields = [];
    (o.cols.length ? keys : []).forEach(function (k, ki) {
      o.vals.forEach(function (v, vi) { head.push(o.cols.map(function (dm, j) { return keyPlain(dm, k[j]); }).join(" / ") + (nv > 1 ? " · " + valLabel(v) : "")); fields.push(["__x" + ki + "_" + vi, v]); });
    });
    if (!o.cols.length || S.p.rt !== false) o.vals.forEach(function (v, vi) { head.push(o.cols.length ? "Total" + (nv > 1 ? " · " + valLabel(v) : "") : valLabel(v)); fields.push(["__t" + vi, v]); });
    if (!head.length) head.push("");
    var rows = [];
    function walk(n) {
      var lab = o.rows.map(function (dm, i) { return i < n.lv ? keyPlain(dm, n.path[i]) : i === n.lv ? "Total" : ""; });
      rows.push(lab.concat(fields.map(function (f) { var x = num(n.r[f[0]]); return f[1].kind === "time" && x != null ? fmtTime(x) : x; })));
      n.kids.forEach(walk);
    }
    if (tree.root) { tree.root.kids.forEach(walk); var t = tree.root; rows.push((o.rows.length ? ["Total"].concat(o.rows.slice(1).map(function () { return ""; })) : []).concat(fields.map(function (f) { return num(t.r[f[0]]); }))); }
    saveCsv(head, rows);
  }

  // ------------------------------------------------------------------ joins: more tables (workbook.tables), each its own Parquet file, loaded when used
  var TBL = {}, srcSig = null;
  function tableCfg(n) { return (CFG.tables || []).filter(function (t) { return t.name === n; })[0]; }
  function loadTable(n) {  // register table_<n>.parquet and a view named <n>; resolves with its columns [{name, type}]
    var t = tableCfg(n);
    if (!t) return Promise.reject(new Error("no table " + n));
    if (!TBL[n]) TBL[n] = fetch(new URL(t.data, location.href).href).then(function (r) { if (!r.ok) throw new Error(t.data + ": HTTP " + r.status); return r.arrayBuffer(); })
      .then(function (buf) { return DB.registerFileBuffer(t.data, new Uint8Array(buf)); })
      .then(function () { return query("CREATE OR REPLACE VIEW " + qi(n) + " AS SELECT * FROM read_parquet(" + ql(t.data) + ")"); })
      .then(function () { return query("DESCRIBE " + qi(n)); })
      .then(function (rows) { return rows.map(function (r) { return {name: r.column_name, type: r.column_type}; }); })
      .catch(function (e) { delete TBL[n]; throw e; });
    return TBL[n];
  }
  function joins() { return CFG.tables && S.j ? S.j.filter(function (j) { return tableCfg(j.t) && j.on && j.on.length; }) : []; }
  function joinSource() {  // the rows with their joins, kept as the temp table wbsrc; the grid's source unless SQL mode is on
    var js = joins();
    if (!js.length) { if (SRC !== "base") { SRC = "base"; BASE = BASE0; } srcSig = null; return Promise.resolve(); }
    var sig = JSON.stringify(js);
    if (SRC === "wbsrc" && srcSig === sig) return Promise.resolve();
    return Promise.all(js.map(function (j) { return loadTable(j.t); })).then(function (list) {
      var cols = {base: BASE0}; js.forEach(function (j, i) { cols[j.t] = list[i]; });
      return query("CREATE OR REPLACE TEMP TABLE wbsrc AS " + joinSql(js, cols));
    }).then(function () { return query("DESCRIBE wbsrc"); }).then(function (rows) {
      BASE = rows.map(function (r) { return {name: r.column_name, type: r.column_type}; }); SRC = "wbsrc"; srcSig = sig;
    }).catch(function (e) {
      SRC = "base"; BASE = BASE0; srcSig = null;
      setTimeout(function () { showErr("Join: " + cleanErr(e)); }, 0);
    });
  }
  function joinPop(anchor, idx) {
    var cur = idx != null ? S.j[idx] : null, used = (S.j || []).map(function (j) { return j.t; });
    var avail = (CFG.tables || []).filter(function (t) { return !cur ? used.indexOf(t.name) < 0 : t.name === cur.t || used.indexOf(t.name) < 0; });
    openPop(anchor, function (p) {
      p.style.width = "400px";
      p.appendChild(el("div", "sub", cur ? "Edit join" : "Join a table to the rows"));
      if (!avail.length) { p.appendChild(el("div", "msg", "Every table is joined already.")); return; }
      var tsel = el("select"), how = el("select"), keys = el("div"), more = el("button", "add", "+ another key"), msg = el("div", "msg");
      tsel.innerHTML = avail.map(function (t) { return '<option value="' + esc(t.name) + '">' + esc(t.label || t.name) + " · " + Number(t.rows || 0).toLocaleString() + " rows</option>"; }).join("");
      how.innerHTML = '<option value="left">Left join: keep every row</option><option value="inner">Inner join: only rows with a match</option>';
      if (cur) { tsel.value = cur.t; how.value = cur.h || "left"; }
      more.type = "button"; more.style.cssText = "border:1px dashed var(--border);background:none;color:var(--muted);border-radius:999px;padding:3px 9px;font:inherit;font-size:12.5px;cursor:pointer;margin:4px 0";
      p.appendChild(tsel); p.appendChild(how); p.appendChild(el("div", "msg", "Match rows where")); p.appendChild(keys); p.appendChild(more); p.appendChild(msg);
      var before = (S.j || []).slice(0, idx != null ? idx : (S.j || []).length);
      var leftCols = BASE0.map(function (b) { return b.name; });
      before.forEach(function (j) { var t = tableCfg(j.t); if (t) leftCols = leftCols.concat(t.columns.map(function (c) { return j.t + "." + c; })); });
      function opts(list, v) { return list.map(function (c) { return '<option value="' + esc(c) + '"' + (c === v ? " selected" : "") + ">" + esc(c) + "</option>"; }).join(""); }
      function keyRow(l, r) {
        var row = el("div"), a = el("select"), b = el("select"), x = el("button", "add", "×");
        row.style.cssText = "display:flex;gap:6px;align-items:center"; a.innerHTML = opts(leftCols, l); b.innerHTML = opts(tableCfg(tsel.value).columns, r); x.type = "button";
        x.onclick = function () { if (keys.children.length > 1) row.remove(); };
        row.appendChild(a); row.appendChild(el("span", null, "=")); row.appendChild(b); row.appendChild(x); keys.appendChild(row);
      }
      function guess() {  // same name, or <table>_id = id
        var t = tableCfg(tsel.value), stem = t.name.replace(/s$/, ""), pairs = [];
        t.columns.forEach(function (rc) {
          var l = leftCols.filter(function (c) { return c === rc || c.split(".").pop() === rc && rc !== "id"; })[0] || (rc === "id" ? leftCols.filter(function (c) { return c === stem + "_id" || c === stem + "Id" || c === t.name + "_id"; })[0] : null);
          if (l) pairs.push([l, rc]);
        });
        return pairs.length ? pairs.slice(0, 1) : [[leftCols[0], t.columns[0]]];
      }
      function drawKeys(pairs) { keys.innerHTML = ""; pairs.forEach(function (pr) { keyRow(pr[0], pr[1]); }); }
      drawKeys(cur && cur.t === tsel.value ? cur.on : guess());
      tsel.onchange = function () { drawKeys(guess()); };
      more.onclick = function () { keyRow(leftCols[0], tableCfg(tsel.value).columns[0]); };
      var row = el("div", "row"), cancel = el("button", "wbbtn", cur ? "Remove join" : "Cancel"), apply = el("button", "wbbtn", "Apply");
      row.appendChild(cancel); row.appendChild(apply); p.appendChild(row);
      cancel.onclick = function () { if (cur) { S.j.splice(idx, 1); changed(); } else closePop(); };
      apply.onclick = function () {
        var on = Array.prototype.map.call(keys.children, function (r) { var s = r.querySelectorAll("select"); return [s[0].value, s[1].value]; });
        var j = {t: tsel.value, on: on, h: how.value};
        S.j = S.j || [];
        if (cur) { S.j[idx] = j; S.j = S.j.slice(0, idx + 1).concat(S.j.slice(idx + 1).filter(function (x) { return x.t !== j.t; })); } else S.j.push(j);
        changed();
      };
    });
  }

  // ------------------------------------------------------------------ SQL mode: a DuckDB query over the workbook's tables fills the grid
  // The result is kept as the temp table wbsql and becomes the grid's source, so filters, formula columns, grouping, the chart and
  // CSV work on it as on the rows. Only a successful run is saved into the view (S.sq).
  var ranSql = null, sqlMsg = null;
  function sqlMax() { return (CFG.sql && CFG.sql.max_rows) || 100000; }
  function sqlTables() {
    return [{name: "data", cols: BASE0}].concat((CFG.tables || []).map(function (t) { return {name: t.name, cols: t.columns.map(function (c) { return {name: c, type: ""}; })}; }));
  }
  function emptySource() {
    return query('CREATE OR REPLACE TEMP TABLE wbsql AS SELECT NULL::VARCHAR AS "result" WHERE false').then(function () {
      BASE = [{name: "result", type: "VARCHAR"}]; SRC = "wbsql"; ranSql = null;
    });
  }
  function runSqlText(text) {  // materialize the query; resolves with ms, rejects with a message
    var err = sqlCheck(text), t0 = performance.now();
    if (err) return Promise.reject(new Error(err));
    var need = (CFG.tables || []).filter(function (t) { return new RegExp("\\b" + t.name + "\\b", "i").test(text); });  // load the tables it names
    return Promise.all(need.map(function (t) { return loadTable(t.name); })).then(function () { return query(sqlWrap(text, sqlMax())); }).then(function () { return query("DESCRIBE wbsql"); }).then(function (rows) {
      BASE = rows.map(function (r) { return {name: r.column_name, type: r.column_type}; }); SRC = "wbsql"; ranSql = text;
      return Math.round(performance.now() - t0);
    });
  }
  function source() {
    if (!isSql()) return joinSource();
    if (SRC === "wbsql" && ranSql !== null && ranSql === S.sq) return Promise.resolve();
    if (!String(S.sq || "").trim()) { sqlMsg = {t: "Write a query, then Run (Ctrl+Enter). Tables: " + sqlTables().map(function (t) { return t.name; }).join(", ") + "."}; drawSqlStatus(); return emptySource(); }
    return runSqlText(S.sq).then(function (ms) { sqlMsg = {t: "Ran in " + ms + " ms"}; drawSqlStatus(); }, function (e) {
      sqlMsg = {t: cleanErr(e), bad: true}; drawSqlStatus(); return emptySource();
    });
  }
  function sqlStarter() {
    var c = BASE0.filter(function (b) { return kindOf(b.type) === "text"; })[0] || BASE0[0];
    return c ? "SELECT " + qi(c.name) + ", COUNT(*) AS rows\nFROM data\nGROUP BY 1\nORDER BY rows DESC" : "SELECT * FROM data LIMIT 100";
  }
  var sqlEd = null, sqlSt = null;
  function drawSqlStatus() { if (sqlSt) { sqlSt.className = "st" + (sqlMsg && sqlMsg.bad ? " bad" : ""); sqlSt.textContent = sqlMsg ? sqlMsg.t : ""; } }
  function drawSqlBox() {
    if (!sqlEd) {
      sqlBox.innerHTML = "";
      var ed = el("div", "ed"), sch = el("div", "sch"); sqlBox.appendChild(ed); sqlBox.appendChild(sch);
      sqlEd = el("textarea"); sqlEd.spellcheck = false; sqlEd.value = S.sq || sqlStarter(); ed.appendChild(sqlEd);
      var row = el("div", "row"), run = el("button", "wbbtn on", "▶ Run"); run.type = "button"; run.title = "Ctrl+Enter";
      sqlSt = el("span", "st"); row.appendChild(run); row.appendChild(sqlSt);
      row.appendChild(el("span", "hint", "DuckDB SQL, read-only, in your browser · results fill the grid (" + sqlMax().toLocaleString() + " rows at most): group, chart or download them · Run saves the query into the view"));
      ed.appendChild(row);
      run.onclick = function () {
        var text = sqlEd.value; sqlMsg = {t: "Running…"}; drawSqlStatus();
        runSqlText(text).then(function (ms) { S.sq = text; sqlMsg = {t: "Ran in " + ms + " ms"}; changed(); },
                              function (e) { sqlMsg = {t: cleanErr(e), bad: true}; drawSqlStatus(); });
      };
      sqlEd.addEventListener("keydown", function (e) {
        if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); run.click(); }
        else if (e.key === "Tab") { e.preventDefault(); var a = sqlEd.selectionStart; sqlEd.value = sqlEd.value.slice(0, a) + "  " + sqlEd.value.slice(sqlEd.selectionEnd); sqlEd.setSelectionRange(a + 2, a + 2); }
      });
      var html = '<div class="sub">Tables · click to insert</div>';
      sqlTables().forEach(function (t) {
        html += '<details open><summary data-ins="' + esc(t.name) + '">' + esc(t.name) + ' <em>' + t.cols.length + ' columns</em></summary>' +
          t.cols.map(function (c) { return '<button type="button" data-ins="' + esc(/^[a-z_][a-z0-9_]*$/.test(c.name) ? c.name : qi(c.name)) + '"><span>' + esc(c.name) + "</span><em>" + (c.type ? kindLabel(kindOf(c.type)) : "") + "</em></button>"; }).join("") + "</details>";
      });
      sch.innerHTML = html;
      sch.querySelectorAll("[data-ins]").forEach(function (b) {
        b.addEventListener("click", function (e) {
          if (b.tagName === "SUMMARY" && e.offsetX > 120) return;
          var t = b.getAttribute("data-ins"), a = sqlEd.selectionStart, z = sqlEd.selectionEnd;
          sqlEd.value = sqlEd.value.slice(0, a) + t + sqlEd.value.slice(z); sqlEd.focus(); sqlEd.setSelectionRange(a + t.length, a + t.length);
        });
      });
    }
    drawSqlStatus();
  }

  // ------------------------------------------------------------------ chart
  function chartLib() {
    if (window.Chart) return Promise.resolve(window.Chart);
    return new Promise(function (ok, bad) { var sc = document.createElement("script"); sc.src = CHARTJS; sc.onload = function () { ok(window.Chart); }; sc.onerror = bad; document.head.appendChild(sc); });
  }
  function drawChart() {
    if (!S.c || S.x.chartOff) { chartBox.hidden = true; if (chart) { chart.destroy(); chart = null; } return; }
    var c = S.c, cols = allCols();
    if (cols.indexOf(c.x) < 0) c.x = cols[0];
    chartBox.hidden = false;
    var opt = function (list, cur, blank) { return (blank ? '<option value="">' + blank + "</option>" : "") + list.map(function (x) { return '<option value="' + esc(x) + '"' + (x === cur ? " selected" : "") + ">" + esc(label(x)) + "</option>"; }).join(""); };
    var lst = function (arr, cur) { return arr.map(function (x) { return '<option value="' + x[0] + '"' + (x[0] === cur ? " selected" : "") + ">" + x[1] + "</option>"; }).join(""); };
    var nums = cols.filter(function (x) { return K(x) === "num"; }), cats = cols.filter(function (x) { return K(x) !== "num" || x === c.g; });
    chartBox.innerHTML = '<div class="ctl">' +
      '<select data-k="k">' + lst([["bar", "Bar"], ["line", "Line"], ["area", "Area"], ["pie", "Pie"]], c.k) + "</select> of " +
      '<select data-k="a">' + lst([["count", "Count"], ["sum", "Sum"], ["avg", "Average"], ["min", "Min"], ["max", "Max"], ["count_distinct", "Count distinct"]], c.a) + "</select>" +
      (c.a === "count" ? "" : ' <select data-k="y">' + opt(c.a === "count_distinct" ? cols : nums, c.y) + "</select>") + " by " +
      '<select data-k="x">' + opt(cols, c.x) + "</select>" +
      (K(c.x) === "time" ? ' per <select data-k="b">' + lst([["hour", "hour"], ["day", "day"], ["week", "week"], ["month", "month"], ["quarter", "quarter"], ["year", "year"]], c.b) + "</select>" : "") +
      (c.k === "pie" ? "" : ' split by <select data-k="g">' + opt(cats.filter(function (x) { return K(x) !== "time"; }), c.g, "nothing") + "</select>") +
      '</div><div class="cv"><canvas></canvas></div>';
    chartBox.querySelectorAll("select").forEach(function (s) { s.onchange = function () { c[s.getAttribute("data-k")] = s.value; if (c.a !== "count" && !c.y) c.y = (c.a === "count_distinct" ? cols : nums)[0] || ""; changed(); }; });
    var time = K(c.x) === "time", xExpr = time ? "DATE_TRUNC(" + ql(c.b) + ", CAST(" + qi(c.x) + " AS TIMESTAMP))" : qi(c.x);
    var yExpr = c.a === "count" ? "COUNT(*)" : aggSql(c.y || nums[0], c.a);
    if (!yExpr) return;
    var gExpr = c.g && c.k !== "pie" && cols.indexOf(c.g) >= 0 ? "CAST(" + qi(c.g) + " AS VARCHAR)" : null;
    var xOut = time ? "epoch_ms(" + xExpr + ")" : "CAST(" + xExpr + " AS VARCHAR)";
    var sql;
    if (gExpr) {
      sql = src() + ", top AS (SELECT " + gExpr + " AS g FROM d" + where() + " GROUP BY 1 ORDER BY COUNT(*) DESC LIMIT 10)" +
        (time ? "" : ", topx AS (SELECT " + xOut + " AS x FROM d" + where() + " GROUP BY 1 ORDER BY COUNT(*) DESC LIMIT 30)") +
        " SELECT " + xOut + " AS x, " + gExpr + " AS g, CAST(" + yExpr + " AS DOUBLE) AS y FROM d" + where(null, [gExpr + " IN (SELECT g FROM top)"].concat(time ? [] : [xOut + " IN (SELECT x FROM topx)"])) + " GROUP BY 1, 2 ORDER BY 1";
    } else {
      sql = src() + "SELECT " + xOut + " AS x, CAST(" + yExpr + " AS DOUBLE) AS y FROM d" + where() + " GROUP BY 1 ORDER BY " + (time ? "1" : "2 DESC") + " LIMIT " + (time ? 2000 : 30);
    }
    var my = epoch;
    Promise.all([query(sql), chartLib()]).then(function (res) {
      if (my !== epoch) return;
      var rows = res[0], Chart = res[1], xs = [], series = {}, order = [];
      rows.forEach(function (r) {
        var x = r.x == null ? null : num(r.x), key = String(x);
        if (xs.indexOf(key) < 0) xs.push(key);
        var g = gExpr ? (r.g == null ? "(empty)" : r.g) : (c.a === "count" ? "Rows" : label(c.y));
        if (!series[g]) { series[g] = {}; order.push(g); }
        series[g][key] = num(r.y);
      });
      if (time) xs.sort(function (a, b) { return Number(a) - Number(b); });
      var labels = xs.map(function (k) { return k === "null" ? "(empty)" : time ? fmtTime(Number(k), c.b) : k; });
      var pie = c.k === "pie", ds = order.map(function (g, n) {
        var col = PALETTE[n % PALETTE.length];
        return {label: g, data: xs.map(function (k) { return series[g][k] == null ? (c.a === "count" || c.a === "sum" ? 0 : null) : series[g][k]; }),
                backgroundColor: pie ? xs.map(function (_, j) { return PALETTE[j % PALETTE.length]; }) : c.k === "area" ? col + "55" : col,
                borderColor: pie ? "transparent" : col, fill: c.k === "area", tension: 0.25, pointRadius: xs.length > 60 ? 0 : 2, stack: gExpr && c.k === "bar" ? "s" : undefined};
      });
      if (chart) chart.destroy();
      Chart.defaults.color = getComputedStyle(document.body).color;
      chart = new Chart(chartBox.querySelector("canvas"), {type: pie ? "pie" : c.k === "area" ? "line" : c.k, data: {labels: labels, datasets: ds},
        options: {responsive: true, maintainAspectRatio: false, animation: false,
          interaction: pie ? {mode: "nearest", intersect: true} : {mode: "index", intersect: false},
          plugins: {legend: {display: pie || ds.length > 1, position: "bottom", labels: {boxWidth: 12}}},
          scales: pie ? {} : {x: {stacked: !!gExpr && c.k === "bar", ticks: {maxRotation: time ? 0 : 45, autoSkip: true}}, y: {stacked: !!gExpr && c.k === "bar", beginAtZero: true}},
          onClick: function (evt, els) {  // a category bar or slice filters the table to it; a time bar narrows the dates
            if (!els.length) return;
            var k = xs[els[0].index];
            if (time) {
              var start = new Date(Number(k)), end = new Date(Number(k)); var b = c.b;
              if (b === "week") end.setUTCDate(end.getUTCDate() + 6); else if (b === "month") { end.setUTCMonth(end.getUTCMonth() + 1); end.setUTCDate(0); }
              else if (b === "quarter") { end.setUTCMonth(end.getUTCMonth() + 3); end.setUTCDate(0); } else if (b === "year") { end.setUTCFullYear(end.getUTCFullYear() + 1); end.setUTCDate(0); }
              S.q[c.x] = {from: start.toISOString().slice(0, 10), to: end.toISOString().slice(0, 10)};
            } else S.q[c.x] = {v: [k === "null" ? null : k]};
            changed();
          }}});
    }).catch(function (e) { showErr(cleanErr(e)); });
  }

  // ------------------------------------------------------------------ CSV
  function saveCsv(head, rows) {
    var q = function (v) { v = num(v); v = v == null ? "" : String(v); return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; };
    var text = [head.map(q).join(",")].concat(rows.map(function (r) { return r.map(q).join(","); })).join("\n") + "\n";
    var a = document.createElement("a"); a.href = URL.createObjectURL(new Blob([text], {type: "text/csv"})); a.download = (document.title || "workbook").replace(/[^\w-]+/g, "_") + ".csv";
    document.body.appendChild(a); a.click(); a.remove();
  }
  function downloadCsv() {
    if (isPivot()) { if (lastPiv) pivotCsv(); return; }
    var gs = groups(), sql, cols;
    if (gs.length) {
      var aggCols = Object.keys(S.a).filter(function (c) { return allCols().indexOf(c) >= 0; });
      sql = src() + "SELECT " + gs.map(function (g) { return (g.b ? "CAST(" + g.expr + " AS VARCHAR)" : g.expr) + " AS " + qi(g.c); }).join(", ") + ", COUNT(*) AS rows" +
        aggCols.map(function (c) { return ", " + aggSql(c, S.a[c]) + " AS " + qi(S.a[c] + "_" + c); }).join("") + " FROM d" + where() + " GROUP BY ALL ORDER BY ALL LIMIT 1000000";
    } else {
      cols = visible();
      sql = src() + "SELECT " + cols.map(function (c) { return (K(c) === "time" ? "strftime(CAST(" + qi(c) + " AS TIMESTAMP), '%Y-%m-%d %H:%M:%S')" : out(c)) + " AS " + qi(label(c)); }).join(", ") + " FROM d" + where() + orderBy() + " LIMIT 1000000";
    }
    query(sql).then(function (rows) {
      if (!rows.length) return;
      var head = Object.keys(rows[0]);
      saveCsv(head, rows.map(function (r) { return head.map(function (h) { return r[h]; }); }));
    }).catch(function (e) { showErr(cleanErr(e)); });
  }

  // ------------------------------------------------------------------ refresh
  function changed() { open = {}; changedSoft(); }
  function changedSoft() {
    epoch++; closePop(); save(); showErr(null);
    var my = epoch, t0 = performance.now();
    sqlBox.hidden = !isSql(); if (isSql()) drawSqlBox();
    source().then(describe).then(function () {
      if (my !== epoch) return;
      var bad = S.f.filter(function (f) { return ERR[f.n]; }).map(function (f) { return "[" + f.n + "]: " + ERR[f.n]; });
      if (bad.length) showErr("Formula error — " + bad.join("; "));
      var rc = Object.keys(S.cf || {}).filter(function (c) { return allCols().indexOf(c) >= 0 && K(c) === "num" && (S.cf[c] || []).some(function (x) { return x.scale || x.bar; }); });
      var ranges = rc.length ? query(src() + "SELECT " + rc.map(function (c, i) { return "CAST(MIN(" + qi(c) + ") AS DOUBLE) AS lo" + i + ", CAST(MAX(" + qi(c) + ") AS DOUBLE) AS hi" + i; }).join(", ") + " FROM d" + where()) : Promise.resolve(null);
      return Promise.all([query(src() + "SELECT COUNT(*) AS n FROM d" + where()), ranges]).then(function (res) {
        if (my !== epoch) return;
        var r = res[0], total = Number(num(r[0].n));
        RNG = {}; rc.forEach(function (c, i) { RNG[c] = {lo: num(res[1][0]["lo" + i]), hi: num(res[1][0]["hi" + i])}; });
        drawBar(total, Math.round(performance.now() - t0));
        pivBox.hidden = !isPivot();
        if (isPivot()) drawPivot(); else if (groups().length) drawGroups(); else drawDetail(total);
        drawChart();
      });
    }).catch(function (e) { showErr(cleanErr(e)); });
  }

  // ------------------------------------------------------------------ boot: DuckDB-WASM in a worker, data.parquet registered as table base
  function boot() {
    var dataUrl = new URL(CFG.data || "data.parquet", location.href).href;
    import(DUCKDB).then(function (duckdb) {
      var bundle;
      return duckdb.selectBundle(duckdb.getJsDelivrBundles()).then(function (b) {
        bundle = b;
        var workerUrl = URL.createObjectURL(new Blob(['importScripts("' + bundle.mainWorker + '");'], {type: "text/javascript"}));
        var db = DB = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), new Worker(workerUrl));
        return db.instantiate(bundle.mainModule, bundle.pthreadWorker).then(function () {
          URL.revokeObjectURL(workerUrl);
          grid.innerHTML = '<div class="wbload">Downloading the data…</div>';
          return fetch(dataUrl).then(function (r) { if (!r.ok) throw new Error("data.parquet: HTTP " + r.status); return r.arrayBuffer(); });
        }).then(function (buf) {
          return db.registerFileBuffer("data.parquet", new Uint8Array(buf)).then(function () { return db.connect(); });
        });
      });
    }).then(function (c) {
      conn = c;
      return query("CREATE VIEW base AS SELECT * FROM read_parquet('data.parquet')").then(function () {
        return CFG.sql ? query("CREATE VIEW data AS SELECT * FROM base") : null;  // SQL mode's name for the rows
      }).then(function () { return query("DESCRIBE base"); });
    }).then(function (rows) {
      BASE = BASE0 = rows.map(function (r) { return {name: r.column_name, type: r.column_type}; });
      changedSoft();
    }).catch(function (e) {
      grid.innerHTML = '<div class="wbload">Couldn\'t open the data: ' + esc(cleanErr(e)) + "</div>";
    });
  }
  boot();
})();
"""
