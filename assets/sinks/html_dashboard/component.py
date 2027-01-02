"""HtmlDashboardComponent -- render a sleek, self-contained HTML dashboard from structured data, with the SAME
layout every run.

The look comes from a fixed template (built in, or your own Jinja2 file), never from an LLM, so a daily page keeps
the same look day after day; only the content changes. Three kinds of input, all optional but at least one:

  * `content_asset_key` -- a dashboard document: a dict, a JSON string, or an agentic_pipeline step output whose
    text is JSON (use op `extract` with DOCUMENT_SCHEMA as output_schema). Title, summary, headline metrics, one
    card per item (badge, sections, bullets, sources) and page-level sections.
  * `item_data` -- a DataFrame with one row per item (e.g. technical_indicators output=latest). Its columns become
    each card's metrics and its chart PNG is embedded, joined to the document's items on `key_column`. Numbers come
    from data, not from the model.
  * `tables` -- DataFrames rendered as tables below the cards.

Writes <output_dir>/index.html (images embedded, so the single file works anywhere), optional data.json, and with
keep_history archive/<date>.html plus links to the last days. The asset value is a dict with output_dir and files,
which static_site_publish uploads to S3, GCS, Azure, GitHub Pages or Netlify.
"""
import base64
import datetime as _dt
import html as _html
import json
import math
import mimetypes
import os
import re
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator

DOCUMENT_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "properties": {
        "title": {"type": "string", "description": "Page title (overrides the component's title)."},
        "subtitle": {"type": "string"},
        "summary": {"type": "string", "description": "2-4 sentence overview at the top of the page."},
        "headline_metrics": {
            "type": "array", "description": "Small KPI tiles under the summary.",
            "items": {"type": "object", "properties": {
                "label": {"type": "string"}, "value": {"type": "string"}, "delta": {"type": "string"},
                "tone": {"type": "string", "enum": ["positive", "negative", "neutral", "warning"]}},
                "required": ["label", "value"]}},
        "items": {
            "type": "array", "description": "One card per entity (stock, region, product, ...).",
            "items": {"type": "object", "properties": {
                "key": {"type": "string", "description": "Join key to item_data rows, e.g. the ticker symbol."},
                "title": {"type": "string"},
                "subtitle": {"type": "string"},
                "badge": {"type": "string", "description": "Short verdict shown as a pill, e.g. BUY / HOLD / TRIM."},
                "tone": {"type": "string", "enum": ["positive", "negative", "neutral", "warning"]},
                "summary": {"type": "string", "description": "One or two sentences: the takeaway for this item."},
                "sections": {"type": "array", "items": {"type": "object", "properties": {
                    "heading": {"type": "string"}, "body": {"type": "string"},
                    "bullets": {"type": "array", "items": {"type": "string"}},
                    "tone": {"type": "string", "enum": ["positive", "negative", "neutral", "warning"]}},
                    "required": ["heading"]}},
                "sources": {"type": "array", "items": {"type": "object", "properties": {
                    "title": {"type": "string"}, "url": {"type": "string"}}, "required": ["url"]}}},
                "required": ["key", "title"]}},
        "sections": {"type": "array", "description": "Page-level sections below the cards.",
                     "items": {"type": "object", "properties": {
                         "heading": {"type": "string"}, "body": {"type": "string"},
                         "bullets": {"type": "array", "items": {"type": "string"}}}, "required": ["heading"]}},
        "footer": {"type": "string"},
    },
    "required": ["items"],
}

TONES = ("positive", "negative", "neutral", "warning")
COLOR_KEYS = ("bg", "panel", "panel2", "border", "text", "muted", "accent", "positive", "negative", "warning", "neutral", "chart_bg")
_BADGE_TONES = {"buy": "positive", "strong buy": "positive", "bullish": "positive", "outperform": "positive",
                "overweight": "positive", "accumulate": "positive", "sell": "negative", "strong sell": "negative",
                "bearish": "negative", "underperform": "negative", "underweight": "negative", "trim": "warning",
                "reduce": "warning", "hold": "neutral", "neutral": "neutral", "watch": "warning"}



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


class ItemData(dg.Model):
    upstream_asset_key: Union[str, List[str]] = Field(description="DataFrame asset with one row per item (e.g. technical_indicators with output=latest).")
    key_column: str = Field(default="symbol", description="Column matched (case-insensitive) to each item's key.")
    metrics_columns: Optional[List[str]] = Field(
        default=None, description="Columns shown as card metrics, in order. Default: every numeric column plus short text columns.")
    metric_labels: Optional[Dict[str, str]] = Field(default=None, description="Display names, e.g. {change_pct: 'Change'}.")
    chart_column: Optional[str] = Field(default="chart_path", description="Column with a PNG/SVG path to embed in the card (skipped if absent).")
    title_column: Optional[str] = Field(default=None, description="Card title when there is no document item for a row (default: the key).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)


class ItemSeries(dg.Model):
    upstream_asset_key: Union[str, List[str]] = Field(description="Long DataFrame of points per item, e.g. market_data_ingestion bars or technical_indicators output=all.")
    key_column: str = Field(default="symbol", description="Column matched (case-insensitive) to each item's key.")
    x_column: str = Field(default="timestamp", description="X axis column (dates are shown as YYYY-MM-DD).")
    y_columns: List[str] = Field(default_factory=lambda: ["close"], description="One line per column, e.g. [close, sma_20, sma_50].")
    labels: Optional[Dict[str, str]] = Field(default=None, description="Legend names, e.g. {sma_20: SMA 20}.")
    last_n: int = Field(default=120, description="Most recent points to plot per item.")
    chart_type: Literal["line", "bar"] = Field(default="line", description="Chart.js chart type.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)


class TableSpec(dg.Model):
    upstream_asset_key: Union[str, List[str]] = Field(description="DataFrame asset to render as a table.")
    title: Optional[str] = Field(default=None, description="Heading above the table (default: the asset name).")
    columns: Optional[List[str]] = Field(default=None, description="Columns to show, in order (default: all).")
    max_rows: int = Field(default=50, description="Most rows to show.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)


# ---------------------------------------------------------------------------- data shaping (pure functions)

def _strip_fences(text: str) -> str:
    m = re.search(r"```(?:json)?\s*(.*?)```", text, re.S)
    return m.group(1) if m else text


def parse_document(value: Any) -> Dict[str, Any]:
    """A dashboard document from a dict, a JSON string, or an agentic_pipeline step output ({"text": ..., "extracted": ...})."""
    if value is None:
        return {}
    if hasattr(value, "to_dict") and hasattr(value, "columns"):
        raise ValueError("content_asset_key points at a DataFrame; use item_data or tables for DataFrames")
    if isinstance(value, dict):
        if isinstance(value.get("extracted"), dict):
            return value["extracted"]
        if any(k in value for k in ("items", "summary", "headline_metrics", "sections")):
            return value
        for k in ("text", "output", "content"):
            if isinstance(value.get(k), str):
                return parse_document(value[k])
        raise ValueError(f"content dict has no document keys (items/summary/...) or text; keys: {sorted(value)}")
    if isinstance(value, str):
        text = _strip_fences(value).strip()
        start, end = text.find("{"), text.rfind("}")
        if start == -1 or end <= start:
            raise ValueError("content text is not a JSON object; have the agent step use op: extract with DOCUMENT_SCHEMA")
        doc = json.loads(text[start:end + 1])
        if not isinstance(doc, dict):
            raise ValueError("content JSON must be an object")
        return doc
    raise ValueError(f"unsupported content type {type(value).__name__}")


def tone_for(text: Optional[str], explicit: Optional[str] = None) -> str:
    if explicit in TONES:
        return explicit
    if not text:
        return "neutral"
    t = str(text).strip().lower()
    for word, tone in _BADGE_TONES.items():
        if t == word or t.startswith(word + " ") or t.startswith(word + ":"):
            return tone
    return "neutral"


def _is_number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and not (isinstance(v, float) and math.isnan(v))


def format_value(column: str, v: Any) -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "-"
    if hasattr(v, "isoformat"):
        return v.isoformat()[:10]
    if isinstance(v, (list, tuple)):
        return ", ".join(str(x) for x in v) or "-"
    if _is_number(v):
        c = column.lower()
        if c.endswith("_pct") or c.endswith("pct") or "percent" in c:
            return f"{v:+.2f}%"
        if abs(v) >= 1e9:
            return f"{v / 1e9:.2f}B"
        if abs(v) >= 1e6:
            return f"{v / 1e6:.2f}M"
        if float(v).is_integer() and abs(v) >= 1000:
            return f"{int(v):,}"
        return f"{v:,.2f}"
    return str(v)


def metric_tone(column: str, v: Any) -> str:
    c = column.lower()
    if _is_number(v) and ("change" in c or c.endswith("_pct") or "return" in c):
        return "positive" if v > 0 else ("negative" if v < 0 else "neutral")
    if isinstance(v, str):
        return tone_for(v)
    return "neutral"


def _image_data_uri(path: Optional[str]) -> Optional[str]:
    if not path or not isinstance(path, str) or not os.path.exists(path):
        return None
    mime = mimetypes.guess_type(path)[0] or "image/png"
    with open(path, "rb") as f:
        return f"data:{mime};base64,{base64.b64encode(f.read()).decode('ascii')}"


def _records(df: Any) -> List[Dict[str, Any]]:
    if df is None:
        return []
    if hasattr(df, "to_dicts"):  # polars: its to_dict() has no orient= and returns columns
        return df.to_dicts()
    if hasattr(df, "to_dict"):
        return df.to_dict(orient="records")
    if isinstance(df, list):
        return [r for r in df if isinstance(r, dict)]
    raise ValueError(f"expected a DataFrame or list of dicts, got {type(df).__name__}")


def _chart_round(v: float) -> float:
    """2 decimals for prices and other values >= 1 (what the hover tooltip shows); 4 for small ratios."""
    return round(v, 2 if abs(v) >= 1 else 4)


def build_series(points: List[Dict[str, Any]], spec: "ItemSeries") -> Dict[str, Dict[str, Any]]:
    """{item key (lowercase): Chart.js-ready {type, labels, datasets}} from a long DataFrame of points."""
    by_key: Dict[str, List[Dict[str, Any]]] = {}
    for r in points:
        by_key.setdefault(str(r.get(spec.key_column, "")).lower(), []).append(r)
    out = {}
    for key, rs in by_key.items():
        rs = sorted(rs, key=lambda r: str(r.get(spec.x_column)))[-spec.last_n:]
        labels = [(r.get(spec.x_column).isoformat()[:10] if hasattr(r.get(spec.x_column), "isoformat") else str(r.get(spec.x_column)))
                  for r in rs]
        datasets = [{"label": (spec.labels or {}).get(col, col.replace("_", " ").upper() if col.startswith(("sma", "ema", "rsi")) else col.title()),
                     "data": [_chart_round(float(r[col])) if _is_number(r.get(col)) else None for r in rs]}
                    for col in spec.y_columns if any(col in r for r in rs)]
        out[key] = {"type": spec.chart_type, "labels": labels, "datasets": datasets}
    return out


def build_context(doc: Dict[str, Any], rows: List[Dict[str, Any]], spec: Optional[ItemData], tables: List[Dict[str, Any]],
                  *, title: str, subtitle: Optional[str], footer: Optional[str], generated_at: str,
                  series: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Merge the document, the per-item rows and the tables into the template context."""
    items = [dict(i) for i in (doc.get("items") or []) if isinstance(i, dict)]
    by_key = {str(i.get("key", "")).lower(): i for i in items}
    if spec and rows:
        if rows and spec.key_column not in rows[0]:
            raise ValueError(f"item_data key_column {spec.key_column!r} not in columns {sorted(rows[0])}")
        skip = {spec.key_column, spec.chart_column, spec.title_column}
        for row in rows:
            key = str(row.get(spec.key_column, ""))
            item = by_key.get(key.lower())
            if item is None:
                item = {"key": key, "title": str(row.get(spec.title_column) or key) if spec.title_column else key}
                items.append(item)
                by_key[key.lower()] = item
            cols = spec.metrics_columns or [c for c, v in row.items() if c not in skip and (
                _is_number(v) or (isinstance(v, str) and len(v) <= 40))]
            labels = spec.metric_labels or {}
            item["data_metrics"] = [{"label": labels.get(c, c.replace("_", " ").title()), "value": format_value(c, row.get(c)),
                                     "tone": metric_tone(c, row.get(c))} for c in cols if c in row]
            if spec.chart_column:
                item["chart"] = _image_data_uri(row.get(spec.chart_column))
    for key, s in (series or {}).items():
        item = by_key.get(key)
        if item is None:
            item = {"key": key.upper(), "title": key.upper()}
            items.append(item)
            by_key[key] = item
        item["series"] = s
    for item in items:
        item["tone"] = tone_for(item.get("badge"), item.get("tone"))
        item.setdefault("title", item.get("key", ""))
        for s in item.get("sections") or []:
            s["tone"] = s.get("tone") if s.get("tone") in TONES else None
    metrics = [dict(m, tone=tone_for(m.get("delta") or m.get("value"), m.get("tone")))
               for m in (doc.get("headline_metrics") or []) if isinstance(m, dict)]
    return {"title": doc.get("title") or title, "subtitle": doc.get("subtitle") or subtitle,
            "summary": doc.get("summary"), "headline_metrics": metrics, "items": items,
            "sections": [s for s in (doc.get("sections") or []) if isinstance(s, dict)],
            "tables": tables, "footer": doc.get("footer") or footer, "generated_at": generated_at, "history": []}


def rich(text: Any) -> str:
    """Escape, then allow **bold**, [text](https://...) links and line breaks."""
    if text is None:
        return ""
    out = _html.escape(str(text))
    out = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", out)
    out = re.sub(r"\[([^\]]+)\]\((https?://[^)\s]+)\)", r'<a href="\2" target="_blank" rel="noopener">\1</a>', out)
    return out.replace("\n", "<br>")


# ---------------------------------------------------------------------------- template

BUILTIN_TEMPLATE = r"""<!DOCTYPE html>
{#- html_dashboard built-in template. Renders unchanged in Jinja2 (the Dagster asset) and Nunjucks (the DCC agent's
    live preview): keep to the shared syntax (no slices, no Python methods). Filters provided by both: rich, host, json.
    Context: title subtitle summary headline_metrics items sections tables footer generated_at history has_series
    theme theme_toggle colors alt_colors layout accent font_family custom_css max_width card_min_width max_sources preview_banner. -#}
{%- set themes = {
  "dark": {"bg": "#0b0d12", "panel": "#12151c", "panel2": "#181c25", "border": "#252a36", "text": "#e7e9ee", "muted": "#8b93a7",
           "positive": "#22c55e", "negative": "#ef4444", "warning": "#f59e0b", "neutral": "#94a3b8", "chart_bg": "#ffffff"},
  "light": {"bg": "#f6f7fb", "panel": "#ffffff", "panel2": "#f1f3f8", "border": "#e2e6ef", "text": "#141824", "muted": "#5b6478",
            "positive": "#15803d", "negative": "#dc2626", "warning": "#b45309", "neutral": "#64748b", "chart_bg": "#ffffff"}
} -%}
{%- set base = "light" if theme == "light" else "dark" -%}
{%- set other = "dark" if base == "light" else "light" -%}
{%- set c = colors or {} -%}
{%- set ac = alt_colors or {} -%}
{%- set words = accent_text or {} -%}
{%- set lay = layout if layout in ["grid", "columns", "stack"] else "grid" -%}
{%- macro palette(p, o) -%}
--bg:{{ o.bg or p.bg }};--panel:{{ o.panel or p.panel }};--panel2:{{ o.panel2 or p.panel2 }};--border:{{ o.border or p.border }};
--text:{{ o.text or p.text }};--muted:{{ o.muted or p.muted }};--positive:{{ o.positive or p.positive }};--negative:{{ o.negative or p.negative }};
--warning:{{ o.warning or p.warning }};--neutral:{{ o.neutral or p.neutral }};--chart-bg:{{ o.chart_bg or p.chart_bg }};
{%- if o.accent %}--accent:{{ o.accent }};{% endif -%}
{%- endmacro -%}
{%- set tones = ["positive", "negative", "neutral", "warning"] -%}
{%- set badge_tones = {"buy": "positive", "strong buy": "positive", "bullish": "positive", "outperform": "positive",
  "overweight": "positive", "accumulate": "positive", "sell": "negative", "strong sell": "negative", "bearish": "negative",
  "underperform": "negative", "underweight": "negative", "trim": "warning", "reduce": "warning", "watch": "warning",
  "hold": "neutral", "neutral": "neutral"} -%}
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{ title }}</title>
{%- if theme_toggle %}
<script>try{var s=localStorage.getItem("dashboard-theme");if(s==="light"||s==="dark")document.documentElement.setAttribute("data-theme",s)}catch(e){}</script>
{%- endif %}
<style>
{{ (font_css or "")|safe }}
:root{--accent:{{ accent or "#7c5cff" }};--accent-text:{{ words[base] or "var(--accent)" }};--plate:{{ "#fff" if logo_plate and base == "dark" else "transparent" }};--font:{{ (font_family or '-apple-system,BlinkMacSystemFont,"Segoe UI",Inter,Roboto,sans-serif')|safe }};
{{ palette(themes[base], c) }}}
html[data-theme="{{ base }}"]{ {{- palette(themes[base], c) -}}--accent-text:{{ words[base] or "var(--accent)" }};--plate:{{ "#fff" if logo_plate and base == "dark" else "transparent" }}; }
html[data-theme="{{ other }}"]{ {{- palette(themes[other], ac) -}}--accent-text:{{ words[other] or "var(--accent)" }};--plate:{{ "#fff" if logo_plate and other == "dark" else "transparent" }}; }
{% if theme == "auto" %}@media (prefers-color-scheme: light){html:not([data-theme]){ {{- palette(themes["light"], ac) -}}--accent-text:{{ words["light"] or "var(--accent)" }};--plate:transparent; }}
{% endif -%}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.55 var(--font)}
a{color:var(--accent-text);text-decoration:none}a:hover{text-decoration:underline}
.wrap{max-width:{{ max_width or 1200 }}px;margin:0 auto;padding:28px 20px 40px}
.preview-banner{background:var(--warning);color:#111;text-align:center;font-size:12px;font-weight:600;padding:6px 10px}
header{display:flex;justify-content:space-between;align-items:flex-end;gap:16px;border-bottom:1px solid var(--border);padding-bottom:16px;margin-bottom:20px}
h1{margin:0;font-size:24px;letter-spacing:-.01em}.sub{color:var(--muted);margin-top:2px}
.stamp{color:var(--muted);font-size:12px;text-align:right;white-space:nowrap}
.logo{background:var(--plate);box-shadow:0 0 0 4px var(--plate);border-radius:2px;display:block;max-height:30px;max-width:min(260px,70vw);margin:0 0 10px}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--accent);margin-right:6px}
.summary{background:var(--panel);border:1px solid var(--border);border-left:3px solid var(--accent);border-radius:10px;padding:14px 16px;margin-bottom:16px;font-size:15px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-bottom:20px}
.kpi{background:var(--panel);border:1px solid var(--border);border-radius:10px;padding:10px 12px}
.kpi .l{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.06em}.kpi .v{font-size:20px;font-weight:650}
.kpi .d{font-size:12px}
.grid{display:grid;gap:16px;
{%- if lay == "columns" %}grid-template-columns:repeat({{ (items or [])|length or 1 }},minmax(0,1fr))}
@media (max-width:820px){.grid{grid-template-columns:1fr}}
{%- elif lay == "stack" %}grid-template-columns:1fr}
.grid .card-body{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:12px 20px;align-items:start}
{%- else %}grid-template-columns:repeat(auto-fit,minmax({{ card_min_width or 380 }}px,1fr))}{% endif %}
.theme-btn{margin-left:10px;background:var(--panel2);color:var(--text);border:1px solid var(--border);border-radius:999px;padding:3px 10px;font:inherit;font-size:12px;cursor:pointer}
.card{background:var(--panel);border:1px solid var(--border);border-radius:12px;padding:16px;display:flex;flex-direction:column;gap:12px;min-width:0}
.card-h{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}
.card-h h2{margin:0;font-size:19px}.card-h .s{color:var(--muted);font-size:12px}
.badge{padding:4px 10px;border-radius:999px;font-weight:700;font-size:12px;letter-spacing:.04em;white-space:nowrap;border:1px solid currentColor}
.tone-positive{color:var(--positive)}.tone-negative{color:var(--negative)}.tone-warning{color:var(--warning)}.tone-neutral{color:var(--neutral)}
.take{font-weight:550}
.metrics{display:grid;grid-template-columns:repeat(auto-fill,minmax(105px,1fr));gap:6px}
.m{background:var(--panel2);border-radius:8px;padding:6px 8px}.m .l{color:var(--muted);font-size:10.5px;text-transform:uppercase;letter-spacing:.05em}
.m .v{font-weight:600;font-variant-numeric:tabular-nums}
.chart{width:100%;border-radius:8px;border:1px solid var(--border);background:var(--chart-bg)}
.chart-box{position:relative;height:240px;background:var(--panel2);border-radius:8px;padding:8px}
.sec{border-top:1px solid var(--border);padding-top:10px}.sec h3{margin:0 0 4px;font-size:12px;text-transform:uppercase;letter-spacing:.07em;color:var(--muted)}
.sec p{margin:0}.sec ul{margin:4px 0 0 18px;padding:0}.sec li{margin:2px 0}
.src{font-size:12px;color:var(--muted)}.src a{display:inline-block;margin-right:10px}
.page-sec{background:var(--panel);border:1px solid var(--border);border-radius:12px;padding:14px 16px;margin-top:16px}
.page-sec h2{margin:0 0 6px;font-size:16px}
table{width:100%;border-collapse:collapse;font-size:12.5px;font-variant-numeric:tabular-nums}
th,td{padding:6px 8px;border-bottom:1px solid var(--border);text-align:left}th{color:var(--muted);font-weight:600;font-size:11px;text-transform:uppercase;letter-spacing:.05em}
.tablewrap{overflow-x:auto}
footer{margin-top:24px;color:var(--muted);font-size:12px;border-top:1px solid var(--border);padding-top:12px}
footer .hist a{margin-right:10px}
{{ (custom_css or "")|safe }}
</style>
</head>
<body>
{% if preview_banner %}<div class="preview-banner">{{ preview_banner }}</div>{% endif %}
<div class="wrap">
<header>
  <div>{% if logo_url %}<img class="logo" src="{{ logo_url }}" alt="">{% endif %}<h1>{{ title }}</h1>{% if subtitle %}<div class="sub">{{ subtitle }}</div>{% endif %}</div>
  <div class="stamp"><span class="dot"></span>Updated {{ generated_at }}{% if theme_toggle %}<button class="theme-btn" type="button" id="theme-btn" aria-label="Switch light or dark mode">&#9680; Theme</button>{% endif %}</div>
</header>
{% if summary %}<div class="summary">{{ summary|rich }}</div>{% endif %}
{% if headline_metrics %}<div class="kpis">{% for m in headline_metrics %}
  {%- set mt = m.tone if m.tone in tones else "neutral" %}
  <div class="kpi"><div class="l">{{ m.label }}</div><div class="v">{{ m.value }}</div>{% if m.delta %}<div class="d tone-{{ mt }}">{{ m.delta }}</div>{% endif %}</div>
{% endfor %}</div>{% endif %}
<div class="grid">
{% for it in items %}
  {%- set tone = it.tone if it.tone in tones else (badge_tones[(it.badge or "")|lower] or "neutral") %}
  <section class="card">
    <div class="card-h">
      <div><h2>{{ it.title or it.key }}</h2>{% if it.subtitle %}<div class="s">{{ it.subtitle }}</div>{% endif %}</div>
      {% if it.badge %}<span class="badge tone-{{ tone }}">{{ it.badge }}</span>{% endif %}
    </div>
    {% if it.summary %}<div class="take">{{ it.summary|rich }}</div>{% endif %}
    <div class="card-body"><div class="card-main">
    {% if it.data_metrics %}<div class="metrics">{% for m in it.data_metrics %}
      <div class="m"><div class="l">{{ m.label }}</div><div class="v{% if m.tone in tones and m.tone != 'neutral' %} tone-{{ m.tone }}{% endif %}">{{ m.value }}</div></div>
    {% endfor %}</div>{% endif %}
    {% if it.series %}<div class="chart-box"><canvas data-series-id="series-{{ loop.index }}" aria-label="{{ it.title }} chart"></canvas></div>
    <script type="application/json" id="series-{{ loop.index }}">{{ it.series|json }}</script>
    {% elif it.chart %}<img class="chart" src="{{ it.chart }}" alt="{{ it.title }} chart">{% endif %}
    </div><div class="card-side">
    {% for s in it.sections or [] %}
    <div class="sec"><h3{% if s.tone in tones %} class="tone-{{ s.tone }}"{% endif %}>{{ s.heading }}</h3>
      {% if s.body %}<p>{{ s.body|rich }}</p>{% endif %}
      {% if s.bullets %}<ul>{% for b in s.bullets %}<li>{{ b|rich }}</li>{% endfor %}</ul>{% endif %}
    </div>
    {% endfor %}
    {% if it.sources %}<div class="sec src"><h3>Sources</h3>{% for s in it.sources %}{% if loop.index <= (max_sources or 6) %}<a href="{{ s.url }}" target="_blank" rel="noopener">{{ s.title or (s.url|host) }}</a>{% endif %}{% endfor %}</div>{% endif %}
    </div></div>
  </section>
{% endfor %}
</div>
{% for s in sections or [] %}
<section class="page-sec"><h2>{{ s.heading }}</h2>{% if s.body %}<p>{{ s.body|rich }}</p>{% endif %}
  {% if s.bullets %}<ul>{% for b in s.bullets %}<li>{{ b|rich }}</li>{% endfor %}</ul>{% endif %}</section>
{% endfor %}
{% for tb in tables or [] %}
<section class="page-sec"><h2>{{ tb.title }}</h2><div class="tablewrap"><table>
  <thead><tr>{% for col in tb.columns %}<th>{{ col }}</th>{% endfor %}</tr></thead>
  <tbody>{% for r in tb.rows %}<tr>{% for v in r %}<td>{{ v }}</td>{% endfor %}</tr>{% endfor %}</tbody>
</table></div></section>
{% endfor %}
<footer>
  {% if footer %}<div>{{ footer|rich }}</div>{% endif %}
  {% if history %}<div class="hist">Previous: {% for h in history %}<a href="{{ h.href }}">{{ h.label }}</a>{% endfor %}</div>{% endif %}
</footer>
</div>
{% if has_series %}
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"></script>
{% endif %}
{% if has_series or theme_toggle %}
<script>
(function () {
  var charts = [];
  function paint() {
  if (!window.Chart) return;
  charts.forEach(function (ch) { ch.destroy(); });
  charts = [];
  var css = getComputedStyle(document.documentElement);
  var v = function (n) { return css.getPropertyValue(n).trim(); };
  var palette = {% if chart_colors %}[{% for c in chart_colors %}"{{ c }}"{% if not loop.last %}, {% endif %}{% endfor %}]{% else %}[v("--accent"), "#38bdf8", "#f59e0b", "#22c55e", "#f472b6", "#a3e635"]{% endif %};
  Chart.defaults.color = v("--muted");
  Chart.defaults.font.family = v("--font");
  document.querySelectorAll("canvas[data-series-id]").forEach(function (canvas) {
    var s = JSON.parse(document.getElementById(canvas.getAttribute("data-series-id")).textContent);
    charts.push(new Chart(canvas, {
      type: s.type || "line",
      data: {labels: s.labels, datasets: s.datasets.map(function (d, i) {
        var col = d.color || palette[i % palette.length];
        return {label: d.label, data: d.data, borderColor: col, backgroundColor: col + "33", borderWidth: i === 0 ? 2 : 1.3,
                pointRadius: 0, tension: 0.2, fill: i === 0 && (s.type || "line") === "line" ? "origin" : false, spanGaps: true};
      })},
      options: {responsive: true, maintainAspectRatio: false, interaction: {mode: "index", intersect: false},
                plugins: {legend: {labels: {boxWidth: 10}}},
                scales: {x: {ticks: {maxTicksLimit: 6}, grid: {color: v("--border")}}, y: {grid: {color: v("--border")}}}}
    }));
  });
  }
  paint();
  var btn = document.getElementById("theme-btn");
  if (btn) btn.addEventListener("click", function () {
    var root = document.documentElement;
    var cur = root.getAttribute("data-theme") ||
      ({{ "true" if theme == "auto" else "false" }} && window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "{{ base }}");
    var next = cur === "light" ? "dark" : "light";
    root.setAttribute("data-theme", next);
    try { localStorage.setItem("dashboard-theme", next); } catch (e) {}
    paint();
  });
})();
</script>
{% endif %}
</body>
</html>"""


def _json_for_script(value: Any) -> str:
    return json.dumps(value, default=str).replace("</", "<\\/")


def fetch_template(url: str, token_env_var: Optional[str] = None) -> str:
    """Download a template (e.g. a raw.githubusercontent.com URL to a file in your repo). A token in token_env_var is
    sent as a Bearer header, for private repos."""
    import urllib.request
    if not url.startswith("https://"):
        raise ValueError("template_url must be an https:// URL")
    req = urllib.request.Request(url, headers={"User-Agent": "dagster-html-dashboard"})
    token = os.environ.get(token_env_var) if token_env_var else None
    if token_env_var and not token:
        raise RuntimeError(f"template_url needs a token in env var {token_env_var}")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310 -- https only, checked above
        return r.read().decode("utf-8")


def render(context: Dict[str, Any], *, template_path: Optional[str] = None, template_source: Optional[str] = None,
           **style: Any) -> str:
    """Render the built-in template (or template_path) with the content context plus style settings: theme, colors,
    theme_toggle, alt_colors, layout, accent, font_family, custom_css, max_width, card_min_width, max_sources, preview_banner."""
    try:
        import jinja2
    except ImportError as exc:
        raise ImportError("html_dashboard needs jinja2: pip install jinja2") from exc
    from markupsafe import Markup
    env = jinja2.Environment(autoescape=True, undefined=jinja2.ChainableUndefined)
    env.filters["rich"] = lambda v: Markup(rich(v))
    env.filters["host"] = lambda u: re.sub(r"^https?://(www\.)?", "", str(u)).split("/")[0]
    env.filters["json"] = lambda v: Markup(_json_for_script(v))
    if template_source is not None:
        source = template_source
    elif template_path:
        with open(template_path, encoding="utf-8") as f:
            source = f.read()
    else:
        source = BUILTIN_TEMPLATE
    has_series = any(isinstance(i, dict) and i.get("series") for i in context.get("items") or [])
    return env.from_string(source).render(**{**context, "has_series": has_series, **style})


# ---------------------------------------------------------------------------- component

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


class HtmlDashboardComponent(dg.Component, dg.Model, dg.Resolvable):
    """Render a sleek, self-contained HTML dashboard (same layout every run) from an agent's structured document,
    per-item DataFrame rows (metrics + charts) and tables; write index.html (+ dated archive) for static_site_publish."""

    asset_name: str = Field(description="Name of the asset this component creates (value: {output_dir, index_path, files}).")
    output_dir: str = Field(description="Directory to write index.html (and archive/, data.json) into.")
    content_asset_key: Optional[str] = Field(
        default=None, description="Asset holding the dashboard document: a dict, JSON text, or an agentic_pipeline step "
                                  "(op: extract with this component's DOCUMENT_SCHEMA as output_schema).")
    item_data: Optional[ItemData] = Field(
        default=None, description="DataFrame with one row per card (e.g. technical_indicators output=latest): metrics and chart per item, joined on key_column.")
    item_series: Optional[ItemSeries] = Field(
        default=None, description="Interactive Chart.js chart per card from a long DataFrame (e.g. price + moving averages); replaces the static chart image.")
    tables: Optional[List[TableSpec]] = Field(default=None, description="DataFrames rendered as tables below the cards.")
    title: str = Field(default="Dashboard", description="Page title (the document's title wins if it has one).")
    subtitle: Optional[str] = Field(default=None, description="Line under the title.")
    footer: Optional[str] = Field(default=None, description="Footer text, e.g. a 'not financial advice' disclaimer (the document's footer wins).")
    theme: Literal["dark", "light", "auto"] = Field(
        default="dark", description="Built-in color theme: dark, light, or auto (follows each visitor's system setting; dark otherwise).")
    theme_toggle: bool = Field(default=False, description="Add a light/dark switch to the page header; the visitor's choice is remembered in their browser.")
    alt_colors: Optional[Dict[str, str]] = Field(
        default=None, description="Color overrides for the OTHER mode (light when theme is dark/auto, dark when theme is light), "
                                  "used by theme: auto and theme_toggle. Same keys as colors.")
    layout: Literal["grid", "columns", "stack"] = Field(
        default="grid", description="Card layout: grid (wraps by card_min_width), columns (all items side by side in one row), "
                                    "or stack (one full-width card per item, its sections in two columns).")
    accent: str = Field(default="#7c5cff", description="Accent color (CSS hex, e.g. #7c5cff).")
    chart_colors: Optional[List[str]] = Field(default=None, description="Colors for charts, in order, such as ['#4136d1', '#f2a600']. Empty: the built-in ones, or the branding's.")
    logo_url: Optional[str] = Field(default=None, description="Web address of a logo, shown before the title.")
    logo_path: Optional[str] = Field(default=None, description="Picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the page. logo_url goes first.")
    branding_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent, chart_colors, logo_url, logo_path, font_family, font_files, footer.",
    )
    colors: Optional[Dict[str, str]] = Field(
        default=None, description="Override any theme color: bg, panel, panel2, border, text, muted, accent, positive, negative, warning, neutral, chart_bg.")
    font_family: Optional[str] = Field(default=None, description="CSS font-family, e.g. 'Georgia, serif'.")
    font_files: Optional[List[str]] = Field(default=None, description="The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so visitors see it without having it.")
    custom_css: Optional[str] = Field(default=None, description="Extra CSS appended to the built-in styles (e.g. '.card{border-radius:4px}').")
    max_width: int = Field(default=1200, description="Page max width in px.")
    card_min_width: int = Field(default=380, description="Minimum card width in px; cards wrap into a responsive grid.")
    max_sources: int = Field(default=6, description="Most source links per card.")
    template_path: Optional[str] = Field(default=None, description="Your own Jinja2 template file, rendered with the same context as the built-in one.")
    template_url: Optional[str] = Field(
        default=None, description="Fetch the template from this https URL on every run, e.g. a raw.githubusercontent.com link to template.html.j2 "
                                  "in your own repo: edit it on GitHub and the next run uses it.")
    template_token_env_var: Optional[str] = Field(
        default=None, description="template_url in a private repo: env var with a token sent as a Bearer header (e.g. GITHUB_TOKEN).",
        json_schema_extra={"ui:widget": "env_var"})
    timezone: str = Field(default="UTC", description="IANA timezone for the 'Updated' stamp and archive file names, e.g. America/Los_Angeles.")
    keep_history: bool = Field(default=True, description="Also write archive/<YYYY-MM-DD>.html and link the last history_links days in the footer.")
    history_links: int = Field(default=7, description="How many previous days to link in the footer.")
    write_json: bool = Field(default=True, description="Also write data.json with the merged content.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="after")
    def _check(self):
        if not (self.content_asset_key or self.item_data or self.item_series or self.tables):
            raise ValueError("set at least one of content_asset_key, item_data, item_series or tables")
        if self.template_path and self.template_url:
            raise ValueError("set template_path or template_url, not both")
        if self.template_url and not self.template_url.startswith("https://"):
            raise ValueError("template_url must be an https:// URL")
        bad = sorted((set(self.colors or {}) | set(self.alt_colors or {})) - set(COLOR_KEYS))
        if bad:
            raise ValueError(f"unknown colors {bad}; use {list(COLOR_KEYS)}")
        for name in ("font_family", "custom_css"):
            if "<" in (getattr(self, name) or ""):
                raise ValueError(f"{name} can't contain '<'")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="HTML Dashboard", editable=True)

    def _now(self) -> _dt.datetime:
        try:
            from zoneinfo import ZoneInfo
            return _dt.datetime.now(ZoneInfo(self.timezone))
        except Exception:  # unknown tz name or no tzdata: fall back to UTC
            return _dt.datetime.now(_dt.timezone.utc)

    def style(self) -> Dict[str, Any]:
        base, colors, other = "light" if self.theme == "light" else "dark", self.colors or {}, self.alt_colors or {}
        words = {}
        for name, ground in (("dark", "#12151c"), ("light", "#ffffff")):
            mine = colors if name == base else other
            words[name] = _accent_words(mine.get("accent") or self.accent, _hex6(mine.get("panel")) or ground)
        return {"theme": self.theme, "theme_toggle": self.theme_toggle, "alt_colors": other, "layout": self.layout,
                "accent": self.accent, "colors": colors, "font_family": _font_stack(self.font_family), "accent_text": words,
                "chart_colors": _brand_palette(self.accent, self.chart_colors) if self.chart_colors else None,
                "logo_plate": bool(self.branding_key),  # a brand's logo is made for white, so on a dark page it gets a white plate
                "logo_url": self.logo_url or _logo_data_url(self.logo_path), "font_css": _font_face(self.font_family, self.font_files),
                "custom_css": self.custom_css, "max_width": self.max_width, "card_min_width": self.card_min_width,
                "max_sources": self.max_sources}

    def write(self, content: Any = None, item_rows: Any = None, table_values: Optional[List[Any]] = None,
              now: Optional[_dt.datetime] = None, series_rows: Any = None) -> Dict[str, Any]:
        """Render and write the files; returns {output_dir, index_path, files, items}. Usable without Dagster."""
        now = now or self._now()
        doc = parse_document(content) if content is not None else {}
        tables = []
        for spec, value in zip(self.tables or [], table_values or []):
            recs = _records(value)[: spec.max_rows]
            cols = spec.columns or (list(recs[0].keys()) if recs else [])
            tables.append({"title": spec.title or spec.upstream_asset_key.split("/")[-1].replace("_", " ").title(),
                           "columns": [c.replace("_", " ") for c in cols],
                           "rows": [[format_value(c, r.get(c)) for c in cols] for r in recs]})
        ctx = build_context(doc, _records(item_rows), self.item_data, tables, title=self.title, subtitle=self.subtitle,
                            footer=self.footer, generated_at=now.strftime("%b %d, %Y %I:%M %p %Z").replace(" 0", " "),
                            series=build_series(_records(series_rows), self.item_series) if self.item_series else None)
        os.makedirs(self.output_dir, exist_ok=True)
        files: List[str] = []
        day = now.strftime("%Y-%m-%d")
        if self.keep_history:
            archive = os.path.join(self.output_dir, "archive")
            os.makedirs(archive, exist_ok=True)
            older = sorted((f[:-5] for f in os.listdir(archive) if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.html", f) and f[:-5] != day),
                           reverse=True)[: self.history_links]
            ctx["history"] = [{"label": d, "href": f"archive/{d}.html"} for d in older]
        source = fetch_template(self.template_url, self.template_token_env_var) if self.template_url else None
        page = render(ctx, template_path=self.template_path, template_source=source, **self.style())
        index = os.path.join(self.output_dir, "index.html")
        with open(index, "w", encoding="utf-8") as f:
            f.write(page)
        files.append("index.html")
        if self.keep_history:
            archived = dict(ctx, history=[{"label": h["label"], "href": f"{h['label']}.html"} for h in ctx["history"]])
            with open(os.path.join(self.output_dir, "archive", f"{day}.html"), "w", encoding="utf-8") as f:
                f.write(render(archived, template_path=self.template_path, template_source=source, **self.style()))
            files.append(f"archive/{day}.html")
        if self.write_json:
            slim = {k: v for k, v in ctx.items() if k != "history"}
            slim["items"] = [{k: v for k, v in i.items() if k not in ("chart", "series")} for i in ctx["items"]]
            with open(os.path.join(self.output_dir, "data.json"), "w", encoding="utf-8") as f:
                json.dump(slim, f, indent=2, default=str)
            files.append("data.json")
        return {"output_dir": os.path.abspath(self.output_dir), "index_path": os.path.abspath(index), "files": files,
                "items": len(ctx["items"]), "bytes": len(page.encode("utf-8")), "snapshot": folder_snapshot(self.output_dir)}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = _use_connection(self, _brand_context(self, context), {"accent": "accent_color", "logo_url": "logo_url", "logo_path": "logo_path", "font_family": "font_family", "font_files": "font_files", "chart_colors": "chart_colors", "footer": "footer"}, key="branding_key")
        look = _brand_context(self, context)
        component = _settle_brand(self, component, look)
        ins: Dict[str, dg.AssetIn] = {}
        if self.content_asset_key:
            ins["content"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.content_asset_key))
        if self.item_data:
            ins["item_rows"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.item_data.upstream_asset_key))
        if self.item_series:
            series_key = dg.AssetKey.from_user_string(self.item_series.upstream_asset_key)
            if self.item_data and series_key == ins["item_rows"].key:
                pass  # same asset feeds both; reuse the input
            else:
                ins["series_rows"] = dg.AssetIn(key=series_key)
        for i, t in enumerate(self.tables or []):
            ins[f"table_{i}"] = dg.AssetIn(key=dg.AssetKey.from_user_string(t.upstream_asset_key))

        @dg.asset(name=self.asset_name, ins=ins, group_name=self.group_name, kinds={"html"},
                  description=self.description or "HTML dashboard (index.html) rendered from upstream content and data.")
        def _dashboard(context: dg.AssetExecutionContext, **kwargs):
            tables = [kwargs[f"table_{i}"] for i in range(len(component.tables or []))]
            series_rows = kwargs.get("series_rows", kwargs.get("item_rows") if component.item_series else None)
            result = component.write(kwargs.get("content"), kwargs.get("item_rows"), tables, series_rows=series_rows)
            context.add_output_metadata({"index_path": dg.MetadataValue.path(result["index_path"]),
                                         "items": result["items"], "files": dg.MetadataValue.json(result["files"]),
                                         "bytes": result["bytes"]})
            return result

        return dg.Definitions(assets=[_dashboard])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
