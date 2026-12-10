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
_BADGE_TONES = {"buy": "positive", "strong buy": "positive", "bullish": "positive", "outperform": "positive",
                "overweight": "positive", "accumulate": "positive", "sell": "negative", "strong sell": "negative",
                "bearish": "negative", "underperform": "negative", "underweight": "negative", "trim": "warning",
                "reduce": "warning", "hold": "neutral", "neutral": "neutral", "watch": "warning"}


class ItemData(dg.Model):
    upstream_asset_key: str = Field(description="DataFrame asset with one row per item (e.g. technical_indicators with output=latest).")
    key_column: str = Field(default="symbol", description="Column matched (case-insensitive) to each item's key.")
    metrics_columns: Optional[List[str]] = Field(
        default=None, description="Columns shown as card metrics, in order. Default: every numeric column plus short text columns.")
    metric_labels: Optional[Dict[str, str]] = Field(default=None, description="Display names, e.g. {change_pct: 'Change'}.")
    chart_column: Optional[str] = Field(default="chart_path", description="Column with a PNG/SVG path to embed in the card (skipped if absent).")
    title_column: Optional[str] = Field(default=None, description="Card title when there is no document item for a row (default: the key).")


class TableSpec(dg.Model):
    upstream_asset_key: str = Field(description="DataFrame asset to render as a table.")
    title: Optional[str] = Field(default=None, description="Heading above the table (default: the asset name).")
    columns: Optional[List[str]] = Field(default=None, description="Columns to show, in order (default: all).")
    max_rows: int = Field(default=50, description="Most rows to show.")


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
    if hasattr(df, "to_dict"):
        return df.to_dict(orient="records")
    if isinstance(df, list):
        return [r for r in df if isinstance(r, dict)]
    raise ValueError(f"expected a DataFrame or list of dicts, got {type(df).__name__}")


def build_context(doc: Dict[str, Any], rows: List[Dict[str, Any]], spec: Optional[ItemData], tables: List[Dict[str, Any]],
                  *, title: str, subtitle: Optional[str], footer: Optional[str], generated_at: str) -> Dict[str, Any]:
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

THEMES = {
    "dark": {"bg": "#0b0d12", "panel": "#12151c", "panel2": "#181c25", "border": "#252a36", "text": "#e7e9ee",
             "muted": "#8b93a7", "positive": "#22c55e", "negative": "#ef4444", "warning": "#f59e0b", "neutral": "#94a3b8"},
    "light": {"bg": "#f6f7fb", "panel": "#ffffff", "panel2": "#f1f3f8", "border": "#e2e6ef", "text": "#141824",
              "muted": "#5b6478", "positive": "#15803d", "negative": "#dc2626", "warning": "#b45309", "neutral": "#64748b"},
}

BUILTIN_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{ title }}</title>
<style>
:root{--bg:{{t.bg}};--panel:{{t.panel}};--panel2:{{t.panel2}};--border:{{t.border}};--text:{{t.text}};--muted:{{t.muted}};
--accent:{{accent}};--positive:{{t.positive}};--negative:{{t.negative}};--warning:{{t.warning}};--neutral:{{t.neutral}}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Inter,Roboto,sans-serif}
a{color:var(--accent);text-decoration:none}a:hover{text-decoration:underline}
.wrap{max-width:{{max_width}}px;margin:0 auto;padding:28px 20px 40px}
header{display:flex;justify-content:space-between;align-items:flex-end;gap:16px;border-bottom:1px solid var(--border);padding-bottom:16px;margin-bottom:20px}
h1{margin:0;font-size:24px;letter-spacing:-.01em}.sub{color:var(--muted);margin-top:2px}
.stamp{color:var(--muted);font-size:12px;text-align:right;white-space:nowrap}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--accent);margin-right:6px}
.summary{background:var(--panel);border:1px solid var(--border);border-left:3px solid var(--accent);border-radius:10px;padding:14px 16px;margin-bottom:16px;font-size:15px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-bottom:20px}
.kpi{background:var(--panel);border:1px solid var(--border);border-radius:10px;padding:10px 12px}
.kpi .l{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.06em}.kpi .v{font-size:20px;font-weight:650}
.kpi .d{font-size:12px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax({{card_min_width}}px,1fr));gap:16px}
.card{background:var(--panel);border:1px solid var(--border);border-radius:12px;padding:16px;display:flex;flex-direction:column;gap:12px}
.card-h{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}
.card-h h2{margin:0;font-size:19px}.card-h .s{color:var(--muted);font-size:12px}
.badge{padding:4px 10px;border-radius:999px;font-weight:700;font-size:12px;letter-spacing:.04em;white-space:nowrap;border:1px solid currentColor}
.tone-positive{color:var(--positive)}.tone-negative{color:var(--negative)}.tone-warning{color:var(--warning)}.tone-neutral{color:var(--neutral)}
.take{font-weight:550}
.metrics{display:grid;grid-template-columns:repeat(auto-fill,minmax(105px,1fr));gap:6px}
.m{background:var(--panel2);border-radius:8px;padding:6px 8px}.m .l{color:var(--muted);font-size:10.5px;text-transform:uppercase;letter-spacing:.05em}
.m .v{font-weight:600;font-variant-numeric:tabular-nums}
.chart{width:100%;border-radius:8px;border:1px solid var(--border);background:#fff}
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
</style>
</head>
<body><div class="wrap">
<header>
  <div><h1>{{ title }}</h1>{% if subtitle %}<div class="sub">{{ subtitle }}</div>{% endif %}</div>
  <div class="stamp"><span class="dot"></span>Updated {{ generated_at }}</div>
</header>
{% if summary %}<div class="summary">{{ summary|rich }}</div>{% endif %}
{% if headline_metrics %}<div class="kpis">{% for m in headline_metrics %}
  <div class="kpi"><div class="l">{{ m.label }}</div><div class="v">{{ m.value }}</div>{% if m.delta %}<div class="d tone-{{ m.tone }}">{{ m.delta }}</div>{% endif %}</div>
{% endfor %}</div>{% endif %}
<div class="grid">
{% for it in items %}
  <section class="card">
    <div class="card-h">
      <div><h2>{{ it.title }}</h2>{% if it.subtitle %}<div class="s">{{ it.subtitle }}</div>{% endif %}</div>
      {% if it.badge %}<span class="badge tone-{{ it.tone }}">{{ it.badge }}</span>{% endif %}
    </div>
    {% if it.summary %}<div class="take">{{ it.summary|rich }}</div>{% endif %}
    {% if it.data_metrics %}<div class="metrics">{% for m in it.data_metrics %}
      <div class="m"><div class="l">{{ m.label }}</div><div class="v tone-{{ m.tone if m.tone != 'neutral' else 'x' }}">{{ m.value }}</div></div>
    {% endfor %}</div>{% endif %}
    {% if it.chart %}<img class="chart" src="{{ it.chart }}" alt="{{ it.title }} chart">{% endif %}
    {% for s in it.sections or [] %}
    <div class="sec"><h3{% if s.tone %} class="tone-{{ s.tone }}"{% endif %}>{{ s.heading }}</h3>
      {% if s.body %}<p>{{ s.body|rich }}</p>{% endif %}
      {% if s.bullets %}<ul>{% for b in s.bullets %}<li>{{ b|rich }}</li>{% endfor %}</ul>{% endif %}
    </div>
    {% endfor %}
    {% if it.sources %}<div class="sec src"><h3>Sources</h3>{% for s in it.sources[:max_sources] %}<a href="{{ s.url }}" target="_blank" rel="noopener">{{ s.title or s.url|host }}</a>{% endfor %}</div>{% endif %}
  </section>
{% endfor %}
</div>
{% for s in sections %}
<section class="page-sec"><h2>{{ s.heading }}</h2>{% if s.body %}<p>{{ s.body|rich }}</p>{% endif %}
  {% if s.bullets %}<ul>{% for b in s.bullets %}<li>{{ b|rich }}</li>{% endfor %}</ul>{% endif %}</section>
{% endfor %}
{% for tb in tables %}
<section class="page-sec"><h2>{{ tb.title }}</h2><div class="tablewrap"><table>
  <thead><tr>{% for c in tb.columns %}<th>{{ c }}</th>{% endfor %}</tr></thead>
  <tbody>{% for r in tb.rows %}<tr>{% for v in r %}<td>{{ v }}</td>{% endfor %}</tr>{% endfor %}</tbody>
</table></div></section>
{% endfor %}
<footer>
  {% if footer %}<div>{{ footer|rich }}</div>{% endif %}
  {% if history %}<div class="hist">Previous: {% for h in history %}<a href="{{ h.href }}">{{ h.label }}</a>{% endfor %}</div>{% endif %}
</footer>
</div></body></html>
"""


def render(context: Dict[str, Any], *, template_path: Optional[str], theme: str, accent: str, max_width: int,
           card_min_width: int, max_sources: int) -> str:
    try:
        import jinja2
    except ImportError as exc:
        raise ImportError("html_dashboard needs jinja2: pip install jinja2") from exc
    env = jinja2.Environment(autoescape=True, undefined=jinja2.ChainableUndefined)
    env.filters["rich"] = lambda v: jinja2.utils.markupsafe.Markup(rich(v))
    env.filters["host"] = lambda u: re.sub(r"^https?://(www\.)?", "", str(u)).split("/")[0]
    if template_path:
        with open(template_path, encoding="utf-8") as f:
            source = f.read()
    else:
        source = BUILTIN_TEMPLATE
    return env.from_string(source).render(**context, t=THEMES[theme], accent=accent, max_width=max_width,
                                          card_min_width=card_min_width, max_sources=max_sources)


# ---------------------------------------------------------------------------- component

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
    tables: Optional[List[TableSpec]] = Field(default=None, description="DataFrames rendered as tables below the cards.")
    title: str = Field(default="Dashboard", description="Page title (the document's title wins if it has one).")
    subtitle: Optional[str] = Field(default=None, description="Line under the title.")
    footer: Optional[str] = Field(default=None, description="Footer text, e.g. a 'not financial advice' disclaimer (the document's footer wins).")
    theme: Literal["dark", "light"] = Field(default="dark", description="Built-in color theme.")
    accent: str = Field(default="#7c5cff", description="Accent color (CSS).")
    max_width: int = Field(default=1200, description="Page max width in px.")
    card_min_width: int = Field(default=380, description="Minimum card width in px; cards wrap into a responsive grid.")
    max_sources: int = Field(default=6, description="Most source links per card.")
    template_path: Optional[str] = Field(default=None, description="Your own Jinja2 template, rendered with the same context as the built-in one.")
    timezone: str = Field(default="UTC", description="IANA timezone for the 'Updated' stamp and archive file names, e.g. America/Los_Angeles.")
    keep_history: bool = Field(default=True, description="Also write archive/<YYYY-MM-DD>.html and link the last history_links days in the footer.")
    history_links: int = Field(default=7, description="How many previous days to link in the footer.")
    write_json: bool = Field(default=True, description="Also write data.json with the merged content.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="after")
    def _check(self):
        if not (self.content_asset_key or self.item_data or self.tables):
            raise ValueError("set at least one of content_asset_key, item_data or tables")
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

    def write(self, content: Any = None, item_rows: Any = None, table_values: Optional[List[Any]] = None,
              now: Optional[_dt.datetime] = None) -> Dict[str, Any]:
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
                            footer=self.footer, generated_at=now.strftime("%b %d, %Y %I:%M %p %Z").replace(" 0", " "))
        os.makedirs(self.output_dir, exist_ok=True)
        files: List[str] = []
        day = now.strftime("%Y-%m-%d")
        if self.keep_history:
            archive = os.path.join(self.output_dir, "archive")
            os.makedirs(archive, exist_ok=True)
            older = sorted((f[:-5] for f in os.listdir(archive) if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.html", f) and f[:-5] != day),
                           reverse=True)[: self.history_links]
            ctx["history"] = [{"label": d, "href": f"archive/{d}.html"} for d in older]
        page = render(ctx, template_path=self.template_path, theme=self.theme, accent=self.accent, max_width=self.max_width,
                      card_min_width=self.card_min_width, max_sources=self.max_sources)
        index = os.path.join(self.output_dir, "index.html")
        with open(index, "w", encoding="utf-8") as f:
            f.write(page)
        files.append("index.html")
        if self.keep_history:
            archived = dict(ctx, history=[{"label": h["label"], "href": f"{h['label']}.html"} for h in ctx["history"]])
            with open(os.path.join(self.output_dir, "archive", f"{day}.html"), "w", encoding="utf-8") as f:
                f.write(render(archived, template_path=self.template_path, theme=self.theme, accent=self.accent,
                               max_width=self.max_width, card_min_width=self.card_min_width, max_sources=self.max_sources))
            files.append(f"archive/{day}.html")
        if self.write_json:
            slim = {k: v for k, v in ctx.items() if k != "history"}
            slim["items"] = [{k: v for k, v in i.items() if k != "chart"} for i in ctx["items"]]
            with open(os.path.join(self.output_dir, "data.json"), "w", encoding="utf-8") as f:
                json.dump(slim, f, indent=2, default=str)
            files.append("data.json")
        return {"output_dir": os.path.abspath(self.output_dir), "index_path": os.path.abspath(index), "files": files,
                "items": len(ctx["items"]), "bytes": len(page.encode("utf-8"))}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        ins: Dict[str, dg.AssetIn] = {}
        if self.content_asset_key:
            ins["content"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.content_asset_key))
        if self.item_data:
            ins["item_rows"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.item_data.upstream_asset_key))
        for i, t in enumerate(self.tables or []):
            ins[f"table_{i}"] = dg.AssetIn(key=dg.AssetKey.from_user_string(t.upstream_asset_key))

        @dg.asset(name=self.asset_name, ins=ins, group_name=self.group_name, kinds={"html"},
                  description=self.description or "HTML dashboard (index.html) rendered from upstream content and data.")
        def _dashboard(context: dg.AssetExecutionContext, **kwargs):
            tables = [kwargs[f"table_{i}"] for i in range(len(component.tables or []))]
            result = component.write(kwargs.get("content"), kwargs.get("item_rows"), tables)
            context.add_output_metadata({"index_path": dg.MetadataValue.path(result["index_path"]),
                                         "items": result["items"], "files": dg.MetadataValue.json(result["files"]),
                                         "bytes": result["bytes"]})
            return result

        return dg.Definitions(assets=[_dashboard])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
