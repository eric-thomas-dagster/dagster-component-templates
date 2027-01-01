"""ReportToolsServerComponent -- deterministic chart / PDF / Word / Excel file builders for the chat agent.

Goal: someone asks the Slack (or Teams) bot to "chart failures over the last week" or "put this in a PDF", and
gets the file in the thread. The model never writes plotting or document code -- it fills in a schema (chart
kind + series, or report sections) and this server renders it deterministically with matplotlib / reportlab /
python-docx / openpyxl. No network, no credentials: every tool's output is a pure function of its arguments.

Same shape as dagster_instance_tools / knowledge_search_server: this file is BOTH
  1. an importable toolset (`ReportTools`, plus `ReportToolsServerComponent` that registers it as a Dagster
     resource), and
  2. a self-contained stdio MCP server (`python -m <dotted.path.to.this.module>`), so any mcp_servers-aware
     agent (anthropic_agent / openai_agent / litellm_agent / gemini_agent / agentic_pipeline) can call it.

Generated files are written under `files_dir/<dagster_run_id>/`, one JSON "manifest" per run recording every
file's id/name/media_type/path/size -- the same `report-manifest` block is inlined (byte-identical, see
tests/test_report_manifest_drift.py) into slack_reply / teams_reply, which read it after the run to post every
file into the thread (see those components' READMEs, "Delivering generated files"). A `chart_file_id` returned
by make_chart can be passed back into make_pdf / make_docx's `sections[].chart_file_id` to embed that same chart,
since it's still sitting in this run's manifest.

Tools (all return compact JSON-able dicts; errors come back as {"error": ...}, never exceptions):
  make_chart, make_pdf, make_docx, make_xlsx.
This is the contract for `ReportTools.call()` (used directly by assets/ops). The stdio MCP server built by
build_mcp_server() wraps every tool in `_mcp_call`, which re-raises that {"error": ...} as an exception instead
-- the `mcp` package turns a raised exception into a real isError=True tool result on both 1.x and 2.x, which an
agent loop's own failed-call accounting keys off; a plain non-exceptional {"error": ...} return is otherwise
indistinguishable from a successful result to that accounting (confirmed: it was silently treated as data).

Requirements: matplotlib, reportlab, python-docx, openpyxl (see requirements.txt / manifest.json's
dependencies.pip -- a code location missing one of these fails importing this module, same as any other
optional-dependency component in this repo).
"""

import io
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field, model_validator

# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


# BEGIN report-manifest (inlined per component; keep copies identical across report_tools_server / slack_reply /
# teams_reply / slack_chat_tools -- see tests/test_report_manifest_drift.py)
import json as _rm_json  # noqa: E402,F401
import os as _rm_os  # noqa: E402,F401
import shutil as _rm_shutil  # noqa: E402,F401
import threading as _rm_threading  # noqa: E402,F401
import time as _rm_time  # noqa: E402,F401

_REPORT_MANIFEST_LOCK = _rm_threading.Lock()


def _report_run_dir(files_dir: str, run_id: Optional[str]) -> str:
    return _rm_os.path.join(_rm_os.path.expanduser(files_dir), run_id or "_unscoped")


def _report_manifest_path(files_dir: str, run_id: Optional[str]) -> str:
    return _rm_os.path.join(_report_run_dir(files_dir, run_id), "manifest.json")


def read_run_manifest(files_dir: str, run_id: Optional[str]) -> List[Dict[str, Any]]:
    """Every file {file_id, name, media_type, path, size_bytes, tool, created_at} report_tools_server has
    written for this run so far. Trusted, run-scoped lookup -- same reasoning as receipts_db_path's own
    receipt_ids_for_run: a caller only ever reads its OWN run's files by the run id Dagster itself put on the
    run (never an argument an agent could spoof)."""
    path = _report_manifest_path(files_dir, run_id)
    if not _rm_os.path.isfile(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = _rm_json.load(f)
        return data if isinstance(data, list) else []
    except (OSError, ValueError):
        return []


def append_to_report_manifest(files_dir: str, run_id: Optional[str], entry: Dict[str, Any]) -> None:
    run_dir = _report_run_dir(files_dir, run_id)
    with _REPORT_MANIFEST_LOCK:
        _rm_os.makedirs(run_dir, exist_ok=True)
        existing = read_run_manifest(files_dir, run_id)
        existing.append(entry)
        manifest_path = _report_manifest_path(files_dir, run_id)
        tmp_path = manifest_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            _rm_json.dump(existing, f)
        _rm_os.replace(tmp_path, manifest_path)


def lookup_report_file(files_dir: str, run_id: Optional[str], file_id: str) -> Optional[Dict[str, Any]]:
    for entry in read_run_manifest(files_dir, run_id):
        if entry.get("file_id") == file_id:
            return entry
    return None


def sweep_old_report_runs(files_dir: str, retention_hours: float) -> int:
    """Delete run folders under files_dir whose manifest.json is older than retention_hours. Best-effort: a run
    folder with no manifest.json yet, or one that loses a race with a concurrent writer, is skipped rather than
    raised -- this runs opportunistically on every tool call, not as a scheduled job."""
    base = _rm_os.path.expanduser(files_dir)
    if not _rm_os.path.isdir(base):
        return 0
    cutoff = _rm_time.time() - max(0.0, retention_hours) * 3600
    removed = 0
    for name in list(_rm_os.listdir(base)):
        run_dir = _rm_os.path.join(base, name)
        manifest = _rm_os.path.join(run_dir, "manifest.json")
        if not _rm_os.path.isdir(run_dir) or not _rm_os.path.isfile(manifest):
            continue
        try:
            if _rm_os.path.getmtime(manifest) < cutoff:
                _rm_shutil.rmtree(run_dir, ignore_errors=True)
                removed += 1
        except OSError:
            continue
    return removed
# END report-manifest


_AUDIT = logging.getLogger("report_tools.audit")

ALL_TOOLS = ("make_chart", "make_infographic", "make_pdf", "make_docx", "make_xlsx", "make_pptx")

_BUCKET_STEP = {"hour": timedelta(hours=1), "day": timedelta(days=1), "week": timedelta(weeks=1)}
_BUCKET_FMT = {"hour": "%Y-%m-%d %H:%M", "day": "%Y-%m-%d", "week": "%Y-%m-%d"}


class ToolError(Exception):
    """A user-facing, safe error message (returned to the agent as {"error": ...})."""


# ── colors ────────────────────────────────────────────────────────────────────────────────────────────────────────
DEFAULT_ACCENT = "#4136d1"  # the same default as smtp_send_asset's accent_color, so an email and its attachment match
_INK, _MUTED, _HAIRLINE, _BASELINE = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
_SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
# Machado et al. 2009, severity 1: how red-blind and green-blind readers see a (linear) color.
_COLOR_BLIND = (
    ((0.152286, 1.052583, -0.204868), (0.114503, 0.786281, 0.099216), (-0.003882, -0.048116, 1.051998)),
    ((0.367322, 0.860646, -0.227968), (0.280085, 0.672501, 0.047413), (-0.011820, 0.042940, 0.968881)),
)


def _hex_color(value: Any, setting: str = "accent_color") -> str:
    """'#d43' / 'd44333' -> '#dd4433'-style six digits; anything else is a clear error."""
    text = str(value or "").strip().lstrip("#")
    if len(text) == 3:
        text = "".join(c * 2 for c in text)
    if len(text) != 6 or any(c not in "0123456789abcdefABCDEF" for c in text):
        raise ValueError(f"{setting}: {value!r} is not a color code such as {DEFAULT_ACCENT}")
    return "#" + text.lower()


def _linear(color: str) -> List[float]:
    parts = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
    return [p / 12.92 if p <= 0.04045 else ((p + 0.055) / 1.055) ** 2.4 for p in parts]


def _contrast(a: str, b: str) -> float:
    lums = sorted(0.2126 * r + 0.7152 * g + 0.0722 * b_ for r, g, b_ in (_linear(a), _linear(b)))
    return (lums[1] + 0.05) / (lums[0] + 0.05)


def _mix(a: str, b: str, share: float) -> str:
    """`share` of color a over color b."""
    return "#" + "".join(f"{round(int(a[i:i + 2], 16) * share + int(b[i:i + 2], 16) * (1 - share)):02x}" for i in (1, 3, 5))


def _text_on(fill: str) -> str:
    return "#ffffff" if _contrast("#ffffff", fill) >= 3 else "#0b0b0b"


def _readable(color: str) -> str:
    """The color as text on white: darkened until it is easy to read (a yellow brand color would vanish)."""
    share = 1.0
    while _contrast(_mix(color, "#000000", share), "#ffffff") < 4.5 and share > 0:
        share -= 0.05
    return _mix(color, "#000000", share)


def _apart(a: str, b: str) -> float:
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


def _chart_palette(accent: str, chosen: Optional[List[str]] = None) -> List[str]:
    """Colors for the series, in order: the chosen ones, else the accent color followed by the built-in colors, each
    next one picked to look as different as possible from the one before, also to color-blind readers."""
    palette = [_hex_color(c, "chart_colors") for c in chosen or []] or [accent]
    rest = [c for c in _SERIES if c not in palette and all(_apart(c, p) >= 6 for p in palette)]
    while rest:
        best = max(rest, key=lambda c: (min(10.0, _apart(c, palette[-1])), min(_apart(c, p) for p in palette)))
        palette.append(best)
        rest.remove(best)
    return palette


# ── numbers ───────────────────────────────────────────────────────────────────────────────────────────────────────
_MONEY = ("$", "€", "£", "¥", "₹")


def _is_number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and abs(v) != float("inf")


def _show_number(v: float, unit: Optional[str] = None, compact_from: float = 1_000_000) -> str:
    """48210 -> '48,210', with a currency in front and a percent sign behind; large ones as 4.2M."""
    size, tail = abs(v), ""
    if size >= compact_from and size >= 1000:
        for limit, letter in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")):
            if size >= limit * 0.9995:
                size, tail = size / limit, letter
                break
        text = f"{size:,.1f}".rstrip("0").rstrip(".")
    elif size == int(size):
        text = f"{int(size):,}"
    else:
        text = f"{size:,.2f}" if size >= 1 else f"{size:.3g}"
        text = text.rstrip("0").rstrip(".") if unit not in _MONEY and "e" not in text else text
    front = unit if unit in _MONEY else ""
    return ("-" if v < 0 else "") + front + text + tail + ("%" if unit == "%" else "")


def _looks_numeric(v: Any) -> bool:
    """A table cell that is a number, also when it came as text ('$48,210', '+12.5%')."""
    if _is_number(v):
        return True
    text = str(v if v is not None else "").strip().lstrip("+-−(").rstrip(")%").strip("".join(_MONEY)).replace(",", "").replace(" ", "")
    return bool(text) and text.replace(".", "", 1).isdigit()


def _numeric_columns(n_cols: int, rows: List[List[Any]]) -> List[bool]:
    out = []
    for i in range(n_cols):
        cells = [r[i] for r in rows if i < len(r) and r[i] not in (None, "", "-", "—", "n/a")]
        out.append(bool(cells) and all(_looks_numeric(c) for c in cells))
    return out


def _cell_text(v: Any) -> str:
    return "" if v is None else str(v)


# ── chart data shaping ────────────────────────────────────────────────────────────────────────────────────────────
def _parse_ts(v: Any) -> datetime:
    if isinstance(v, bool) or not isinstance(v, (int, float, str)):
        raise ToolError(f"timestamp must be a number or an ISO 8601 string, got {v!r}")
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v, tz=timezone.utc)
    s = v.strip()
    try:
        return datetime.fromtimestamp(float(s), tz=timezone.utc)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        raise ToolError(f"could not parse timestamp {v!r} (expected epoch seconds or an ISO 8601 string)")


def _floor_bucket(dt: datetime, bucket: str) -> datetime:
    if bucket not in _BUCKET_STEP:
        raise ToolError(f"bucket must be one of 'hour', 'day', 'week', got {bucket!r}")
    if bucket == "hour":
        return dt.replace(minute=0, second=0, microsecond=0)
    if bucket == "day":
        return dt.replace(hour=0, minute=0, second=0, microsecond=0)
    d = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    return d - timedelta(days=d.weekday())  # week: Monday start


def _bucket_series(timestamps: List[Any], bucket: str, group_by: Optional[List[str]]) -> List[Dict[str, Any]]:
    if not timestamps:
        raise ToolError("timestamps must be a non-empty list")
    if group_by is not None and len(group_by) != len(timestamps):
        raise ToolError(f"group_by has {len(group_by)} entries but timestamps has {len(timestamps)}")
    floored = [_floor_bucket(_parse_ts(t), bucket) for t in timestamps]
    step = _BUCKET_STEP[bucket]
    lo, hi = min(floored), max(floored)
    axis: List[datetime] = []
    cur = lo
    while cur <= hi:  # zero-filled axis -- a chart from this never has gaps
        axis.append(cur)
        cur += step
    groups = [str(g) for g in group_by] if group_by is not None else ["count"] * len(timestamps)
    names: List[str] = []
    for g in groups:
        if g not in names:
            names.append(g)
    counts = {name: {a: 0 for a in axis} for name in names}
    for dt, g in zip(floored, groups):
        counts[g][dt] += 1
    fmt = _BUCKET_FMT[bucket]
    x_labels = [a.strftime(fmt) for a in axis]
    return [{"name": name, "x": x_labels, "y": [counts[name][a] for a in axis]} for name in names]


def _records_to_timestamps_group(
    records: List[Any], time_field: Optional[str], group_field: Optional[str]
) -> tuple:
    """Lets a model pass a list_recent_runs/list_recent_failures-shaped result straight through instead of
    hand-copying two parallel lists -- the exact failure mode this mode exists to remove: a long run history
    (60-100+ entries) transcribed by hand into separate `timestamps`/`group_by` lists reliably drifts out of
    sync (one list a couple of entries longer/shorter than the other) long before a human would notice, and
    `_bucket_series` only ever sees that mismatch after the fact. Deriving both lists from the same `records`
    by index makes a length mismatch between them structurally impossible."""
    if not isinstance(records, list) or not records:
        raise ToolError("records must be a non-empty list of objects")
    if not time_field:
        raise ToolError("time_field is required with records -- the key in each record holding its timestamp")
    timestamps: List[Any] = []
    for i, r in enumerate(records):
        if not isinstance(r, dict):
            raise ToolError(f"records[{i}] must be an object, got {type(r).__name__}")
        if time_field not in r:
            raise ToolError(f"records[{i}] is missing time_field {time_field!r}")
        timestamps.append(r[time_field])
    group_by: Optional[List[Any]] = None
    if group_field:
        group_by = []
        for i, r in enumerate(records):
            if group_field not in r:
                raise ToolError(f"records[{i}] is missing group_field {group_field!r}")
            group_by.append(r[group_field])
    return timestamps, group_by


def _resolve_chart_series(kind, series, labels, values, timestamps, bucket, group_by, records=None, time_field=None, group_field=None):
    modes = []
    if series is not None:
        modes.append("series")
    if records is not None:
        modes.append("records")
    if timestamps is not None:
        modes.append("timestamps")
    if labels is not None or values is not None:
        modes.append("labels_values")
    if not modes:
        raise ToolError("provide one of: series, records (+time_field), timestamps (+bucket), or labels+values")
    if len(modes) > 1:
        raise ToolError(f"provide exactly one data shape, got {modes}")
    mode = modes[0]

    is_time = False
    is_categorical = False

    if mode == "records":
        timestamps, group_by = _records_to_timestamps_group(records, time_field, group_field)
        mode = "timestamps"

    if mode == "timestamps":
        if not bucket:
            raise ToolError("bucket is required with timestamps/records: 'hour', 'day', or 'week'")
        series = _bucket_series(timestamps, bucket, group_by)
        is_time = True
    elif mode == "labels_values":
        if labels is None or values is None:
            raise ToolError("labels and values must both be provided")
        if len(labels) != len(values):
            raise ToolError(f"labels has {len(labels)} entries but values has {len(values)}")
        series = [{"name": None, "x": list(labels), "y": list(values)}]
        is_categorical = True
    else:
        if not isinstance(series, list) or not series:
            raise ToolError("series must be a non-empty list of {name, x, y}")
        for i, s in enumerate(series):
            if not isinstance(s, dict) or "x" not in s or "y" not in s:
                raise ToolError(f"series[{i}] must be a dict with 'x' and 'y'")
            if len(s["x"]) != len(s["y"]):
                raise ToolError(f"series[{i}] ({s.get('name', i)!r}) y has {len(s['y'])} values but x has {len(s['x'])}")
        try:
            for s in series:
                for v in s["x"]:
                    if _is_number(v) and abs(v) < 1e8:  # a size or a year, not seconds since 1970
                        raise ToolError("plain numbers")
                    _parse_ts(v)
            is_time = True
        except ToolError:
            is_categorical = True

    resolved_kind = kind
    warnings: List[str] = []
    if resolved_kind == "auto":
        if mode == "timestamps":
            resolved_kind = "line" if len(series) <= 1 else "bar"
        elif is_time:
            resolved_kind = "line"
        elif len(series) > 1:
            resolved_kind = "bar"
        elif is_categorical:
            resolved_kind = "barh"
        else:
            resolved_kind = "line"

    if resolved_kind == "pie":
        n = len(series[0]["x"]) if series else 0
        if n > 5:
            warnings.append(f"pie requested with {n} slices (> 5); falling back to a sorted bar chart instead")
            resolved_kind = "barh"

    if resolved_kind == "barh" and len(series) == 1:
        pairs = sorted(zip(series[0]["x"], series[0]["y"]), key=lambda p: p[1], reverse=True)
        series = [{**series[0], "x": [p[0] for p in pairs], "y": [p[1] for p in pairs]}]

    return resolved_kind, series, warnings, is_time


_GOOD, _CAUTION, _BAD = "#00a888", "#f2a600", "#dc3c3d"
_STATUS = {**dict.fromkeys(("success", "succeeded", "ok", "passed", "pass", "healthy", "completed"), _GOOD),
           **dict.fromkeys(("warning", "warn", "warned", "late", "delayed"), _CAUTION),
           **dict.fromkeys(("failure", "failed", "fail", "error", "errors", "failures"), _BAD),
           **dict.fromkeys(("canceled", "cancelled", "skipped", "unknown"), "#a3a3a3")}


def _status_colors(names: List[str]) -> Optional[List[str]]:
    """Series that are all outcomes ('failed', 'success') get the colors people expect, not the brand's."""
    found = [_STATUS.get(str(n).strip().lower()) for n in names]
    return found if len(found) > 1 and all(found) and len(set(found)) == len(found) else None


def _short_times(cats: List[str]) -> List[str]:
    """['2026-12-01 00:00', '2026-12-01 01:00'] -> ['00:00', '01:00']; dates -> 'Dec 1'. Anything else stays."""
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            times = [datetime.strptime(x, fmt) for x in cats]
        except ValueError:
            continue
        one_day, one_year = len({t.date() for t in times}) == 1, len({t.year for t in times}) == 1
        day = [f"{t:%b} {t.day}" + ("" if one_year else f", {t.year}") for t in times]
        if fmt == "%Y-%m-%d":
            return day
        return [f"{t:%H:%M}" if one_day else f"{d} {t:%H:%M}" for t, d in zip(times, day)]
    return cats


# ── the chart ─────────────────────────────────────────────────────────────────────────────────────────────────────
def _chart_fonts() -> List[str]:
    from matplotlib import font_manager
    have = {f.name for f in font_manager.fontManager.ttflist}
    wanted = ("Inter", "Helvetica Neue", "Helvetica", "Arial", "Liberation Sans", "Noto Sans", "DejaVu Sans")
    return [f for f in wanted if f in have] or ["sans-serif"]


def _render_chart_png(kind: str, title: str, subtitle: Optional[str], x_label: Optional[str], y_label: Optional[str],
                      unit: Optional[str], series: List[Dict[str, Any]], is_time_x: bool,
                      palette: Optional[List[str]] = None) -> bytes:
    import matplotlib
    matplotlib.use("Agg")  # no display backend needed
    import matplotlib.pyplot as plt

    with plt.rc_context({"font.family": _chart_fonts(), "font.size": 10, "text.color": _INK, "axes.unicode_minus": False,
                         "text.parse_math": False}):
        fig = None
        try:
            fig = _draw_chart(plt, kind, title, subtitle, x_label, y_label, unit, series, is_time_x,
                              palette or _chart_palette(DEFAULT_ACCENT))
            buf = io.BytesIO()
            fig.savefig(buf, format="png", facecolor="white")
            return buf.getvalue()
        finally:
            plt.close(fig) if fig is not None else plt.close("all")


def _draw_chart(plt, kind, title, subtitle, x_label, y_label, unit, series, is_time_x, palette):
    import textwrap

    import matplotlib.dates as mdates
    from matplotlib.lines import Line2D
    from matplotlib.patches import PathPatch, Rectangle
    from matplotlib.path import Path as MPath
    from matplotlib.ticker import FuncFormatter, MaxNLocator

    if kind not in ("line", "area", "scatter", "bar", "barh", "bar_grouped", "heatmap", "pie"):
        raise ToolError(f"unknown chart kind {kind!r}")
    nan = float("nan")
    ys = [[float(v) if _is_number(v) else nan for v in s["y"]] for s in series]
    cats = [str(c) for c in series[0]["x"]] if kind in ("bar", "barh", "bar_grouped", "pie") else []
    if kind in ("bar", "bar_grouped"):
        cats = _short_times(cats)
    names = [str(s.get("name") or f"Series {i + 1}") for i, s in enumerate(series)]

    def color(i):
        return palette[i % len(palette)]

    # Everything below is placed in inches, so a long title or long names get the room they need.
    width, side = 7.5, 0.18
    title_lines = textwrap.wrap(str(title or "Chart"), 64) or ["Chart"]
    sub_lines = textwrap.wrap(str(subtitle), 95) if subtitle else []
    plot_h = min(9.0, max(1.3, 0.42 * len(cats))) if kind == "barh" else min(9.0, max(1.2, 0.4 * len(series))) if kind == "heatmap" else 2.85
    shown_unit = f"({unit})" if unit and unit != "%" and unit not in _MONEY else ""
    axis_note = " ".join(p for p in (str(y_label or ""), shown_unit) if p).strip()
    if axis_note and not y_label:
        axis_note = axis_note.strip("()")

    fig = plt.figure(figsize=(width, 4.3), dpi=200)
    ax = fig.add_axes([0.1, 0.1, 0.8, 0.8])
    renderer = fig.canvas.get_renderer()

    def measure(text, size, weight="normal"):
        t = fig.text(0, 0, text, fontsize=size, fontweight=weight)
        w = t.get_window_extent(renderer).width / fig.dpi
        t.remove()
        return w

    # -- who is who: names at the line ends when there is room for them, else a legend row above the plot
    ends = []
    if kind in ("line", "area"):
        for y in ys:
            known = [k for k, v in enumerate(y) if v == v]
            ends.append(known[-1] if known else None)
    values = [v for y in ys for v in y if v == v]
    span = (max(values) - min(values)) if values else 0
    end_names = False
    if kind == "line" and 1 < len(series) <= 4 and all(e is not None for e in ends):
        last = sorted(y[e] for y, e in zip(ys, ends))
        same_end = len({str(s["x"][e]) for s, e in zip(series, ends)}) == 1
        end_names = same_end and span > 0 and all(b - a > span * 0.1 for a, b in zip(last, last[1:])) and max(measure(n, 9.5) for n in names) < 1.5
    legend_rows: List[List[int]] = []
    if kind not in ("pie", "heatmap") and len(series) > 1 and not end_names:
        room, used = width - 2 * side, 0.0
        for i, n in enumerate(names):
            w = measure(n, 9.5) + 0.42
            if not legend_rows or used + w > room:
                legend_rows.append([])
                used = 0.0
            legend_rows[-1].append(i)
            used += w

    # -- the marks
    ax.set_facecolor("none")
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.tick_params(length=0, labelsize=9, labelcolor=_MUTED, pad=5)
    ax.set_axisbelow(True)
    labelled = kind in ("bar", "barh") and len(series) == 1 and len(cats) <= 12
    top_value = max((abs(v) for v in values), default=0)
    compact = 10_000 if top_value >= 10_000 else 1_000_000
    ticks = FuncFormatter(lambda v, _: _show_number(round(v, 10), unit, compact))
    bars: List[tuple] = []

    if kind in ("line", "area", "scatter"):
        for i, (s, y) in enumerate(zip(series, ys)):
            xs = [_parse_ts(v) for v in s["x"]] if is_time_x else s["x"]
            style = "-" if i < len(palette) else (0, (5, 2))  # past the palette, dashes tell two lines of one color apart
            if kind == "scatter":
                ax.scatter(xs, y, color=color(i), s=34, edgecolors="white", linewidths=0.8, alpha=0.9, zorder=3)
                continue
            if kind == "area":
                ax.fill_between(xs, y, color=color(i), alpha=0.14 if len(series) == 1 else 0.1, linewidth=0, zorder=2)
            ax.plot(xs, y, color=color(i), linewidth=2, linestyle=style, solid_capstyle="round", solid_joinstyle="round", zorder=3)
            lone = [k for k, v in enumerate(y) if v == v and (k == 0 or y[k - 1] != y[k - 1]) and (k == len(y) - 1 or y[k + 1] != y[k + 1])]
            if lone:  # a value between two gaps has no line to be part of
                ax.plot([xs[k] for k in lone], [y[k] for k in lone], "o", color=color(i), markersize=5, zorder=3)
            if ends[i] is not None:
                ax.plot([xs[ends[i]]], [y[ends[i]]], "o", color=color(i), markersize=7, markeredgecolor="white",
                        markeredgewidth=1.4, zorder=4, clip_on=False)
                if end_names:
                    ax.annotate(names[i], (xs[ends[i]], y[ends[i]]), xytext=(8, 0), textcoords="offset points", va="center",
                                fontsize=9.5, color=_INK, annotation_clip=False)
        if is_time_x:
            locator = mdates.AutoDateLocator(minticks=3, maxticks=8)
            ax.xaxis.set_major_locator(locator)
            ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(
                locator, formats=["%Y", "%b", "%b %-d" if os.name != "nt" else "%b %#d", "%H:%M", "%H:%M", "%S.%f"],
                zero_formats=["", "%b %Y", "%b %-d" if os.name != "nt" else "%b %#d", "%b %-d" if os.name != "nt" else "%b %#d", "%H:%M", "%H:%M"],
                show_offset=False))
        ax.margins(x=0.01 if kind != "scatter" else 0.04)
        if is_time_x:
            moments = sorted({_parse_ts(v) for s in series for v in s["x"]})
            if len(moments) == 1:
                ax.set_xlim(moments[0] - timedelta(days=3), moments[0] + timedelta(days=3))
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5, steps=[1, 2, 2.5, 5, 10]))
        ax.yaxis.set_major_formatter(ticks)
        if kind == "area" and values and min(values) >= 0:
            ax.set_ylim(0, max(max(values) * 1.08, 1e-9))
        ax.grid(axis="y", color=_HAIRLINE, linewidth=0.8)
        ax.spines["bottom"].set(visible=True, color=_BASELINE, linewidth=0.8)
        if not is_time_x and series and not all(_is_number(v) for s in series for v in s["x"]):
            longest = max((len(str(v)) for s in series for v in s["x"]), default=0)
            if longest * len(series[0]["x"]) > 95:
                ax.tick_params(axis="x", labelrotation=35)
                for lab in ax.get_xticklabels():
                    lab.set_ha("right")
    elif kind == "heatmap":
        rows, cols = names, [str(v) for v in series[0]["x"]]
        by_row = [dict(zip([str(v) for v in s["x"]], y)) for s, y in zip(series, ys)]
        for s in series[1:]:
            cols += [str(v) for v in s["x"] if str(v) not in cols]
        lo, hi = min(values, default=0), max(values, default=0)
        both = lo < 0 < hi
        for i, row in enumerate(by_row):
            for k, name in enumerate(cols):
                v = row.get(name, nan)
                if v != v:
                    fill, text = "#f5f5f5", ""
                else:
                    share = abs(v) / max(-lo, hi) if both else (v - lo) / (hi - lo) if hi > lo else 0.5
                    base = color(1) if both and v < 0 else color(0)
                    fill, text = _mix(base, "#ffffff", 0.08 + 0.92 * share), _show_number(v, unit, 10_000)
                ax.add_patch(Rectangle((k - 0.5, i - 0.5), 1, 1, facecolor=fill, edgecolor="white", linewidth=2.5))
                if text and len(cols) <= 14:
                    ax.text(k, i, text, ha="center", va="center", fontsize=9 if len(cols) <= 10 else 7.5,
                            color="#ffffff" if _contrast("#ffffff", fill) > _contrast(_INK, fill) else _INK)
        ax.set_xlim(-0.5, len(cols) - 0.5)
        ax.set_ylim(len(rows) - 0.5, -0.5)
        ax.set_xticks(range(len(cols)))
        ax.set_xticklabels([textwrap.shorten(x, 24, placeholder="…") or x[:24] for x in cols])
        if max(len(x) for x in cols) * len(cols) > 95:
            ax.set_xticklabels([x[:24] for x in cols], rotation=35, ha="right")
        ax.set_yticks(range(len(rows)))
        ax.set_yticklabels([textwrap.shorten(x, 42, placeholder="…") or x[:42] for x in rows], color=_INK, fontsize=9.5)
    elif kind == "bar_grouped":
        n_in = len(series)
        slot = 0.78 / n_in
        for i, y in enumerate(ys):
            for k, v in enumerate(y[:len(cats)]):
                if v == v and v != 0:
                    bars.append((i, k - 0.39 + slot * (i + 0.5), 0.0, v))
        lim = (min(0, min(values, default=0)) * 1.08, max(0, max(values, default=0)) * 1.08 or (0 if min(values, default=0) < 0 else 1))
        ax.set_ylim(*lim)
        ax.set_xlim(-0.5, len(cats) - 0.5)
        ax.set_xticks(range(len(cats)))
        shown = [textwrap.shorten(x, 42, placeholder="…") or x[:42] for x in cats]
        tilted = max((len(x) for x in shown), default=0) * len(cats) > 95
        ax.set_xticklabels(shown, rotation=35 if tilted else 0, ha="right" if tilted else "center")
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5, steps=[1, 2, 2.5, 5, 10]))
        ax.yaxis.set_major_formatter(ticks)
        ax.grid(axis="y", color=_HAIRLINE, linewidth=0.8)
        ax.axhline(0, color=_BASELINE, linewidth=0.8, zorder=4)
    elif kind in ("bar", "barh"):
        up, down = [0.0] * len(cats), [0.0] * len(cats)
        for i, y in enumerate(ys):
            for k, v in enumerate(y[:len(cats)]):
                if v == v and v != 0:
                    stack = up if v > 0 else down
                    bars.append((i, k, stack[k], stack[k] + v))
                    stack[k] += v
        lo, hi = min(down, default=0), max(up, default=0)
        reach = (hi - lo) or 1.0
        room = 0.0 if not labelled else 0.1 if kind == "bar" else 0.16
        lim = (lo - reach * room if lo < 0 else 0, hi + reach * max(room, 0.04) if hi > 0 or lo == 0 else 0)
        value_axis, cat_axis = (ax.yaxis, ax.xaxis) if kind == "bar" else (ax.xaxis, ax.yaxis)
        (ax.set_ylim if kind == "bar" else ax.set_xlim)(*lim)
        (ax.set_xlim if kind == "bar" else ax.set_ylim)(*((-0.5, len(cats) - 0.5) if kind == "bar" else (len(cats) - 0.5, -0.5)))
        cat_axis.set_ticks(range(len(cats)))
        shown = [textwrap.shorten(c, 42, placeholder="…") or c[:42] for c in cats]
        if kind == "bar":
            tilted = max((len(c) for c in shown), default=0) * len(cats) > 95
            ax.set_xticklabels(shown, rotation=35 if tilted else 0, ha="right" if tilted else "center", color=_MUTED, fontsize=9)
        else:
            ax.set_yticklabels(shown, color=_INK, fontsize=9.5)
        if labelled:
            value_axis.set_ticks([])  # every value is written at its bar, so an axis would only repeat them
        else:
            value_axis.set_major_locator(MaxNLocator(nbins=5, steps=[1, 2, 2.5, 5, 10]))
            value_axis.set_major_formatter(ticks)
            ax.grid(axis="y" if kind == "bar" else "x", color=_HAIRLINE, linewidth=0.8)
        (ax.axhline if kind == "bar" else ax.axvline)(0, color=_BASELINE, linewidth=0.8, zorder=4)
        if labelled:
            for k, end in enumerate(ys[0]):
                if end != end:
                    continue
                text = _show_number(end, unit)
                sign = 1 if end >= 0 else -1
                xy, off = ((k, end), (0, 4 * sign)) if kind == "bar" else ((end, k), (5 * sign, 0))
                ax.annotate(text, xy, xytext=off, textcoords="offset points", fontsize=9.5, color=_INK,
                            ha="center" if kind == "bar" else ("left" if sign > 0 else "right"),
                            va="center" if kind == "barh" else ("bottom" if sign > 0 else "top"))
    else:  # pie, as a ring: the names and shares stand next to it, where they always fit
        parts = [(c, v) for c, v in zip(cats, ys[0]) if v == v and v > 0]
        total = sum(v for _, v in parts)
        if not parts:
            raise ToolError("a pie chart needs at least one value above 0")
        ax.pie([v for _, v in parts], colors=[color(i) for i in range(len(parts))], startangle=90, counterclock=False,
               wedgeprops={"width": 0.36, "edgecolor": "white", "linewidth": 2})
        ax.set_aspect("equal")
        plot_h = max(plot_h, 0.34 * len(parts))

    # -- the layout: title, subtitle, legend, what the axis counts, plot, x labels; from the top down
    above = 0.26 + 0.25 * len(title_lines) + (0.03 + 0.19 * len(sub_lines) if sub_lines else 0)
    legend_at = above + 0.18
    above += 0.25 * len(legend_rows) + (0.06 if legend_rows else 0)
    note_at = above + 0.17
    above += 0.3 if axis_note and kind != "pie" else 0
    above += 0.2
    if kind == "pie":
        below = 0.3
        height = above + plot_h + below
        fig.set_size_inches(width, height)
        ring = plot_h
        ax.set_position([side / width, below / height, ring / width, plot_h / height])
        step = min(0.34, plot_h / max(len(parts), 1))
        y0 = above + plot_h / 2 - step * (len(parts) - 1) / 2
        longest = max(measure(textwrap.shorten(c, 42, placeholder="…"), 10.5) for c, _ in parts)
        x0 = side + ring + 0.45
        for i, (c, v) in enumerate(parts):
            y = 1 - (y0 + i * step) / height
            fig.add_artist(Line2D([x0 / width], [y], marker="o", markersize=7, color=color(i), linestyle="none"))
            fig.text((x0 + 0.17) / width, y, textwrap.shorten(c, 42, placeholder="…"), fontsize=10.5, va="center")
            fig.text((x0 + 0.17 + longest + 0.3) / width, y, f"{100 * v / total:.0f}%" if 100 * v / total >= 1 else "<1%",
                     fontsize=10.5, va="center", fontweight="bold")
            fig.text((x0 + 0.17 + longest + 0.85) / width, y, _show_number(v, unit), fontsize=9.5, va="center", color=_MUTED)
    else:
        height = above + plot_h + 0.5
        fig.set_size_inches(width, height)
        ax.set_position([0.1, 0.1, 0.8, plot_h / height])
        fig.canvas.draw()

        def labels_room(axis, along):
            boxes = [t.get_window_extent(renderer) for t in axis.get_ticklabels() if t.get_text() and t.get_visible()]
            return max((getattr(b, along) for b in boxes), default=0) / fig.dpi
        left = side + (labels_room(ax.yaxis, "width") + 0.09 if ax.yaxis.get_ticklabels() else 0)
        slanted = [t for t in ax.xaxis.get_ticklabels() if t.get_text() and t.get_rotation()]
        if slanted:  # the first one reaches out to the left of its place
            n_x = max(len(slanted), 1)
            reach = slanted[0].get_window_extent(renderer).width / fig.dpi
            left = max(left, side + reach - (width - 2 * side - reach) / n_x / 2)
        below = 0.24 + labels_room(ax.xaxis, "height") + (0.1 if ax.xaxis.get_ticklabels() else 0) + (0.24 if x_label else 0)
        right = side + (max(measure(n, 9.5) for n in names) + 0.12 if end_names else 0.06)
        height = above + plot_h + below
        fig.set_size_inches(width, height)
        ax.set_position([left / width, below / height, (width - left - right) / width, plot_h / height])
        if axis_note:
            fig.text(side / width, 1 - note_at / height, axis_note, fontsize=9, color=_MUTED, va="center")
        if x_label:
            fig.text((left + (width - left - right) / 2) / width, 0.2 / height, str(x_label), fontsize=9, color=_MUTED, ha="center", va="center")
        for r, row in enumerate(legend_rows):
            x, y = side, 1 - (legend_at + 0.25 * r) / height
            for i in row:
                if kind in ("line", "area"):
                    fig.add_artist(Line2D([x / width, (x + 0.16) / width], [y, y], color=color(i), linewidth=2.5,
                                          linestyle="-" if i < len(palette) else (0, (2, 1)), solid_capstyle="round"))
                else:
                    fig.add_artist(Line2D([(x + 0.06) / width], [y], marker="s" if kind != "scatter" else "o", markersize=7,
                                          color=color(i), linestyle="none"))
                fig.text((x + 0.22) / width, y, names[i], fontsize=9.5, va="center", color=_INK)
                x += measure(names[i], 9.5) + 0.42

    # -- bars: never fatter than they need to be, round at the end that carries the value, a white gap in a stack
    if bars:
        fig.canvas.draw()
        upright = kind != "barh"
        box = ax.get_window_extent(renderer)
        across, along = (box.width, box.height) if upright else (box.height, box.width)
        per_cat, per_value = across / max(len(cats), 1), along / abs(lim[1] - lim[0])
        per_unit = per_cat
        if kind == "bar_grouped":
            per_cat *= 0.78 / len(series) / 0.62 * 0.94  # the bars of one group stand side by side
        thick = min(0.62 * per_cat, (0.62 if upright else 0.27) * fig.dpi)
        tips = {}
        for n, (_, k, start, end) in enumerate(bars):
            tips[(k, end > 0)] = n
        for n, (i, k, start, end) in enumerate(bars):
            sign = 1 if end > 0 else -1
            size = abs(end - start) * per_value
            gap = min(0.011 * fig.dpi, size / 3) if start else 0
            half, r = thick / 2 / per_unit, min(0.04 * fig.dpi, thick / 2, size - gap) if tips[(k, end > 0)] == n else 0
            a, rx, ry = start + sign * gap / per_value, r / per_unit, sign * r / per_value
            pts = [(k - half, a), (k - half, end - ry), (k - half, end), (k - half + rx, end), (k + half - rx, end),
                   (k + half, end), (k + half, end - ry), (k + half, a), (k - half, a)]
            if kind == "barh":
                pts = [(y, x) for x, y in pts]
            codes = [MPath.MOVETO, MPath.LINETO, MPath.CURVE3, MPath.CURVE3, MPath.LINETO, MPath.CURVE3, MPath.CURVE3, MPath.LINETO, MPath.CLOSEPOLY]
            ax.add_patch(PathPatch(MPath(pts, codes), facecolor=color(i), edgecolor="white" if i >= len(palette) else "none",
                                   linewidth=0, hatch="///" if i >= len(palette) else None, zorder=3))

    _put_title(fig, title_lines, sub_lines, side, width, height)
    return fig


def _put_title(fig, title_lines, sub_lines, side, width, height):
    for i, line in enumerate(title_lines):
        fig.text(side / width, 1 - (0.33 + 0.25 * i) / height, line, fontsize=14, fontweight="bold", va="center")
    for i, line in enumerate(sub_lines):
        fig.text(side / width, 1 - (0.36 + 0.25 * len(title_lines) + 0.19 * i) / height, line, fontsize=10, color=_MUTED, va="center")


# ── infographics ──────────────────────────────────────────────────────────────────────────────────────────────────
INFOGRAPHICS = ("tiles", "progress", "funnel", "waterfall", "timeline")


def _check_items(kind: str, items: Any) -> List[Dict[str, Any]]:
    if kind not in INFOGRAPHICS:
        raise ToolError(f"kind must be one of {'/'.join(INFOGRAPHICS)}, got {kind!r}")
    if not isinstance(items, list) or not items or not all(isinstance(i, dict) for i in items):
        raise ToolError("items must be a non-empty list of {label, ...} objects")
    limit = {"tiles": 8, "funnel": 10, "waterfall": 14}.get(kind, 25)
    if len(items) > limit:
        raise ToolError(f"{kind} holds at most {limit} items, got {len(items)}")
    for n, item in enumerate(items):
        if not str(item.get("label") or "").strip():
            raise ToolError(f"items[{n}] needs a label")
        if kind == "timeline":
            for key in ("start", "end"):
                if item.get(key) is not None or key == "start":
                    _parse_ts(item.get(key))
            if item.get("end") is not None and _wall(item["end"]) < _wall(item["start"]):
                raise ToolError(f"items[{n}] ({item['label']!r}) ends before it starts")
        elif not _is_number(item.get("value")) and not (kind == "tiles" and isinstance(item.get("value"), str)):
            raise ToolError(f"items[{n}] ({item['label']!r}) needs a number as its value")
        if kind == "progress" and item.get("target") is not None and not (_is_number(item["target"]) and item["target"] > 0):
            raise ToolError(f"items[{n}] ({item['label']!r}): target must be a number above 0")
        if kind == "funnel" and item["value"] < 0:
            raise ToolError(f"items[{n}] ({item['label']!r}): a funnel has no values below 0")
    return items


def _wall(v: Any) -> datetime:
    """A moment without its time zone, so dates with and without one can stand on the same line."""
    return _parse_ts(v).replace(tzinfo=None)


def _render_infographic_png(kind, title, subtitle, items, unit, palette) -> bytes:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    with plt.rc_context({"font.family": _chart_fonts(), "font.size": 10, "text.color": _INK, "axes.unicode_minus": False,
                         "text.parse_math": False}):
        try:
            fig = _draw_infographic(plt, kind, title, subtitle, items, unit, palette)
            buf = io.BytesIO()
            fig.savefig(buf, format="png", facecolor="white")
            return buf.getvalue()
        finally:
            plt.close("all")


def _draw_infographic(plt, kind, title, subtitle, items, unit, palette):
    import math
    import textwrap

    from matplotlib.lines import Line2D
    from matplotlib.patches import FancyBboxPatch

    accent = palette[0]
    width, side = 7.5, 0.18
    inner = width - 2 * side
    title_lines = textwrap.wrap(str(title), 64) if title else []
    sub_lines = textwrap.wrap(str(subtitle), 95) if subtitle else []
    top = (0.3 + 0.25 * len(title_lines) + (0.05 + 0.19 * len(sub_lines) if sub_lines else 0) + 0.12) if title_lines else 0.18
    n = len(items)
    per_row = {1: 1, 2: 2, 3: 3, 4: 4, 5: 3, 6: 3, 7: 4, 8: 4}.get(n, 4)
    tall = any(i.get("trend") for i in items)
    tile_h = 1.62 if tall else 1.18
    row_h = {"progress": 0.56, "funnel": 0.58, "waterfall": 0.0, "timeline": 0.4}.get(kind, 0)
    body = {"tiles": math.ceil(n / per_row) * (tile_h + 0.14) - 0.14, "waterfall": 3.0, "timeline": row_h * n + 0.35}.get(kind, row_h * n)
    height = top + body + 0.22

    fig = plt.figure(figsize=(width, height), dpi=200)
    ax = fig.add_axes([0, 0, 1, 1])  # one inch is one unit, counted from the top left
    ax.set_xlim(0, width)
    ax.set_ylim(height, 0)
    ax.axis("off")
    renderer = fig.canvas.get_renderer()

    def box(x, y, w, h, color, round_by=0.04, z=2):
        r = max(0.0, min(round_by, w / 2, h / 2))
        if w > 0 and h > 0:
            ax.add_patch(FancyBboxPatch((x + r, y + r), w - 2 * r, h - 2 * r, boxstyle=f"round,pad={r},rounding_size={r}" if r else "square,pad=0",
                                        facecolor=color, edgecolor="none", linewidth=0, zorder=z))

    def write(x, y, text, size=10.0, color=_INK, bold=False, ha="left", room=None):
        t = ax.text(x, y, str(text), fontsize=size, color=color, fontweight="bold" if bold else "normal", ha=ha, va="center", zorder=6)
        while room and t.get_window_extent(renderer).width / fig.dpi > room:
            if size > 8 and bold:
                size -= 1
                t.set_fontsize(size)
            elif len(t.get_text()) > 2:
                t.set_text(t.get_text().rstrip("…")[:-1].rstrip() + "…")
            else:
                break
        return t.get_window_extent(renderer).width / fig.dpi

    def shown(item, value=None):
        value = item["value"] if value is None else value
        return value if isinstance(value, str) else _show_number(value, item.get("unit") or unit)

    if kind == "tiles":
        gap = 0.14
        w = (inner - gap * (per_row - 1)) / per_row
        for k, item in enumerate(items):
            x, y = side + (k % per_row) * (w + gap), top + (k // per_row) * (tile_h + gap)
            box(x, y, w, tile_h, _mix(accent, "#ffffff", 0.07), 0.08)
            write(x + 0.16, y + 0.24, item["label"], 9.5, _MUTED, room=w - 0.3)
            value = item["value"]
            write(x + 0.16, y + 0.57, value if isinstance(value, str) else _show_number(value, item.get("unit") or unit, 100_000), 21, bold=True, room=w - 0.3)
            change = item.get("change")
            if change is not None:
                number = float(change) if _is_number(change) else None
                text = str(change) if number is None else ("+" if number > 0 else "") + _show_number(number, "%")
                rising = number > 0 if number is not None else str(change).strip().startswith("+") if str(change).strip()[:1] in "+-−" else None
                flat = number == 0 or rising is None
                good = rising == (str(item.get("good") or "up").lower() != "down")
                tone = _MUTED if flat else "#00755f" if good else "#b3261e"
                at = x + 0.16
                if not flat:  # an arrow as well as a color, for whoever can't tell the two colors apart
                    ax.plot([at + 0.045], [y + 0.91], marker="^" if rising else "v", markersize=5, color=tone, zorder=6)
                    at += 0.15
                used = write(at, y + 0.91, text, 9.5, tone, bold=True)
                if item.get("note"):
                    write(at + used + 0.07, y + 0.91, item["note"], 9, _MUTED, room=max(0.3, x + w - 0.12 - at - used - 0.07))
            elif item.get("note"):
                write(x + 0.16, y + 0.91, item["note"], 9, _MUTED, room=w - 0.3)
            trend = [float(v) for v in item.get("trend") or [] if _is_number(v)]
            if len(trend) > 1:
                lo, hi = min(trend), max(trend)
                xs = [x + 0.18 + (w - 0.36) * j / (len(trend) - 1) for j in range(len(trend))]
                line = [y + tile_h - 0.16 - 0.3 * ((v - lo) / (hi - lo) if hi > lo else 0.5) for v in trend]
                ax.plot(xs, line, color=accent, linewidth=1.7, solid_joinstyle="round", solid_capstyle="round", zorder=5)
                ax.plot([xs[-1]], [line[-1]], "o", color=accent, markersize=4.5, zorder=6)
    elif kind == "progress":
        for k, item in enumerate(items):
            y, target = top + row_h * k, item.get("target") or (100 if (item.get("unit") or unit) == "%" else None)
            goal = target or max(i["value"] for i in items) or 1
            share = item["value"] / goal
            said = shown(item) + (f" of {shown(item, target)}" if item.get("target") else "")
            extra = f"  {share * 100:.0f}%" if item.get("target") else ""
            used = write(width - side, y + 0.12, said + extra, 10, bold=True, ha="right")
            write(side, y + 0.12, item["label"], 10, room=inner - used - 0.2)
            box(side, y + 0.27, inner, 0.12, _mix(accent, "#ffffff", 0.14), 0.06)
            if share > 0:
                box(side, y + 0.27, max(0.12, inner * min(1.0, share)), 0.12, accent, 0.06, 3)
    elif kind == "funnel":
        first = items[0]["value"] or 1
        largest = max(i["value"] for i in items) or 1
        name_w = min(2.1, max(_text_width(ax, renderer, fig, str(i["label"]), 10) for i in items) + 0.1)
        room = inner - name_w - 1.55
        for k, item in enumerate(items):
            y, w = top + row_h * k, max(0.04, room * item["value"] / largest)
            left = side + name_w + (room - w) / 2
            box(left, y + 0.04, w, 0.42, _mix(accent, "#ffffff", 1 - 0.5 * k / max(n - 1, 1)), 0.05)
            write(side, y + 0.25, item["label"], 10, room=name_w - 0.05)
            used = write(width - side - 0.62, y + 0.25, shown(item), 10, bold=True, ha="right")
            write(width - side, y + 0.25, f"{100 * item['value'] / first:.0f}%", 10, _MUTED, ha="right")
            before = items[k - 1]["value"] if k else 0
            if before and used is not None:
                lost = 100 * (before - item["value"]) / before
                if lost >= 0.5:
                    fill = _mix(accent, "#ffffff", 1 - 0.5 * k / max(n - 1, 1))
                    if w > 0.9:
                        ax.text(left + w / 2, y + 0.25, f"-{lost:.0f}%", fontsize=9, ha="center", va="center", color=_text_on(fill), zorder=6)
    elif kind == "waterfall":
        level, steps = 0.0, []
        for item in items:
            if item.get("total"):
                level = float(item["value"])
                steps.append((0.0, level, accent))
            else:
                start, level = level, level + float(item["value"])
                steps.append((start, level, accent if not steps else _GOOD if level >= start else _BAD))
        lo, hi = min(0.0, *[min(a, b) for a, b, _ in steps]), max(0.0, *[max(a, b) for a, b, _ in steps])
        scale = (body - 0.85) / ((hi - lo) or 1)
        slot = inner / n
        bar = min(0.62, slot * 0.66)

        def at(v):
            return top + 0.25 + (hi - v) * scale
        ax.plot([side, width - side], [at(0), at(0)], color=_BASELINE, linewidth=0.8, zorder=4)
        for k, (item, (a, b, color)) in enumerate(zip(items, steps)):
            x = side + slot * (k + 0.5)
            box(x - bar / 2, at(max(a, b)), bar, max(abs(a - b) * scale, 0.015), color, 0.03, 3)
            if k + 1 < n:
                ax.plot([x + bar / 2, x + slot - bar / 2], [at(b), at(b)], color="#a3a3a3", linewidth=0.8, zorder=2)
            step = color not in (accent,) or (k and not item.get("total"))
            text = ("+" if step and item["value"] > 0 else "") + shown(item)
            write(x, at(max(a, b)) - 0.11 if b >= a or item.get("total") else at(b) + 0.12, text, 9.5, ha="center", room=slot * 1.15)
            for j, line in enumerate(textwrap.wrap(str(item["label"]), max(6, int(slot * 12)))[:2]):
                write(x, height - 0.46 + 0.16 * j, line, 9, _MUTED, ha="center", room=slot)
    else:  # timeline
        starts = [_wall(i["start"]) for i in items]
        ends = [_wall(i["end"]) if i.get("end") is not None else None for i in items]
        lo, hi = min(starts), max([e for e in ends if e] + starts)
        span = (hi - lo).total_seconds() or 86400.0
        name_w = min(2.4, max(_text_width(ax, renderer, fig, str(i["label"]), 10) for i in items) + 0.2)
        x0, room = side + name_w, inner - name_w - 0.12
        groups = list(dict.fromkeys(str(i["group"]) for i in items if i.get("group")))

        def at(t):
            return x0 + room * (t - lo).total_seconds() / span
        import matplotlib.dates as mdates
        locator = mdates.AutoDateLocator(minticks=3, maxticks=7)
        foot = top + row_h * n + 0.06
        for tick in locator.tick_values(lo, hi):
            t = mdates.num2date(tick).replace(tzinfo=None)
            if lo <= t <= hi:
                ax.plot([at(t), at(t)], [top, foot], color=_HAIRLINE, linewidth=0.8, zorder=1)
                label = f"{t:%H:%M}" if span < 2 * 86400 and (t.hour or t.minute) else f"{t:%b} {t.day}" if span < 400 * 86400 else f"{t:%b %Y}"
                write(at(t), foot + 0.14, label, 9, _MUTED, ha="center")
        for k, (item, a, b) in enumerate(zip(items, starts, ends)):
            y = top + row_h * k + row_h / 2
            color = palette[groups.index(str(item["group"])) % len(palette)] if item.get("group") else accent
            write(side, y, item["label"], 10, room=name_w - 0.1)
            if b is None:
                ax.plot([at(a)], [y], "D", color=color, markersize=7, zorder=4)
            else:
                box(at(a), y - 0.11, max(0.06, at(b) - at(a)), 0.22, color, 0.05, 3)
        if len(groups) > 1:
            x = width - side
            for g in reversed(groups):
                x -= write(x, 0.33, g, 9.5, ha="right") + 0.14
                fig.add_artist(Line2D([(x + 0.05) / width], [1 - 0.33 / height], marker="s", markersize=7, linestyle="none",
                                      color=palette[groups.index(g) % len(palette)]))
                x -= 0.2
    _put_title(fig, title_lines, sub_lines, side, width, height)
    return fig


def _text_width(ax, renderer, fig, text, size) -> float:
    t = ax.text(0, 0, text, fontsize=size)
    w = t.get_window_extent(renderer).width / fig.dpi
    t.remove()
    return w


# ── document shaping (shared by make_pdf / make_docx) ────────────────────────────────────────────────────────────
def _validate_sections(sections: Optional[List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    if sections is None:
        return []
    if not isinstance(sections, list):
        raise ToolError("sections must be a list of {heading, text, bullets, table, chart_file_id}")
    for i, sec in enumerate(sections):
        if not isinstance(sec, dict):
            raise ToolError(f"sections[{i}] must be a dict")
    return sections


def _validate_sheets(sheets: Optional[List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    if not sheets or not isinstance(sheets, list):
        raise ToolError("sheets must be a non-empty list of {name, columns, rows}")
    for i, sheet in enumerate(sheets):
        if not isinstance(sheet, dict) or "columns" not in sheet:
            raise ToolError(f"sheets[{i}] must be a dict with at least 'columns'")
    return sheets


def _resolve_chart_image_path(files_dir: str, run_id: Optional[str], chart_file_id: str) -> str:
    entry = lookup_report_file(files_dir, run_id, chart_file_id)
    if entry is None:
        raise ToolError(f"chart_file_id {chart_file_id!r} was not found among this run's generated files")
    return entry["path"]


def _logo_size(path: str, max_w: float, max_h: float) -> tuple:
    """Width and height (same unit as the limits) of a picture that fits the box without being stretched."""
    from PIL import Image
    with Image.open(path) as im:
        w, h = im.size
    scale = min(max_w / w, max_h / h)
    return w * scale, h * scale


def _render_pdf_bytes(title, subtitle, footer, sections, files_dir, run_id, accent=DEFAULT_ACCENT, logo=None):
    try:
        from reportlab.lib import colors
        from reportlab.lib.enums import TA_RIGHT
        from reportlab.lib.pagesizes import LETTER
        from reportlab.lib.styles import ParagraphStyle
        from reportlab.lib.units import inch
        from reportlab.pdfgen import canvas as rl_canvas
        from reportlab.platypus import (
            HRFlowable, Image as RLImage, KeepTogether, ListFlowable, ListItem, Paragraph, SimpleDocTemplate, Spacer, Table,
            TableStyle,
        )
    except ImportError as exc:
        raise ImportError("reportlab is required for make_pdf: pip install reportlab") from exc
    from xml.sax.saxutils import escape

    ink, muted, strong = colors.HexColor(_INK), colors.HexColor(_MUTED), colors.HexColor(_readable(accent))
    body = ParagraphStyle("body", fontName="Helvetica", fontSize=10, leading=15, textColor=ink, spaceAfter=6)
    head = ParagraphStyle("head", fontName="Helvetica-Bold", fontSize=13.5, leading=18, textColor=ink, spaceBefore=14, spaceAfter=5, keepWithNext=1)
    big = ParagraphStyle("big", fontName="Helvetica-Bold", fontSize=23, leading=28, textColor=ink, spaceAfter=3)
    sub = ParagraphStyle("sub", fontName="Helvetica", fontSize=12, leading=16, textColor=muted, spaceAfter=3)
    cell = ParagraphStyle("cell", fontName="Helvetica", fontSize=9, leading=12, textColor=ink)
    cell_r = ParagraphStyle("cell_r", parent=cell, alignment=TA_RIGHT)
    col = ParagraphStyle("col", parent=cell, fontName="Helvetica-Bold", textColor=strong)
    col_r = ParagraphStyle("col_r", parent=col, alignment=TA_RIGHT)
    margin = 0.8 * inch
    width = LETTER[0] - 2 * margin

    def para(text, style):
        try:  # small markup such as <b> works; text that only looks like markup ("a < b") is shown as it is
            return Paragraph(str(text), style)
        except Exception:  # noqa: BLE001 -- reportlab raises plain ValueError/Exception on broken markup
            return Paragraph(escape(str(text)), style)

    def table_of(table):
        cols = [_cell_text(x) for x in table.get("columns") or []]
        rows = [list(r) for r in table.get("rows") or []]
        n = max([len(cols)] + [len(r) for r in rows])
        if not n:
            return None
        cols += [""] * (n - len(cols))
        right = _numeric_columns(n, rows)
        data = [[Paragraph(escape(x), col_r if right[i] else col) for i, x in enumerate(cols)]]
        for r in rows:
            data.append([Paragraph(escape(_cell_text(v)), cell_r if right[i] else cell) for i, v in enumerate(r + [None] * (n - len(r)))])
        need = [max(4, min(40, max([len(cols[i])] + [len(_cell_text(r[i])) for r in rows if i < len(r)]))) for i in range(n)]
        tbl = Table(data, repeatRows=1, colWidths=[width * w / sum(need) for w in need])
        tbl.setStyle(TableStyle([
            ("LINEBELOW", (0, 0), (-1, 0), 1.2, colors.HexColor(accent)),
            ("LINEBELOW", (0, 1), (-1, -1), 0.5, colors.HexColor(_HAIRLINE)),
            ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ("TOPPADDING", (0, 0), (-1, -1), 5), ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ("LEFTPADDING", (0, 0), (-1, -1), 6), ("RIGHTPADDING", (0, 0), (-1, -1), 6),
        ]))
        return tbl

    story = []
    if logo:
        w, h = _logo_size(logo, 2.2 * inch, 0.55 * inch)
        story += [RLImage(logo, width=w, height=h, hAlign="LEFT"), Spacer(1, 14)]
    story.append(para(title or "Report", big))
    if subtitle:
        story.append(para(subtitle, sub))
    story += [HRFlowable(width=46, thickness=3.5, color=colors.HexColor(accent), hAlign="LEFT", spaceBefore=7, spaceAfter=10, lineCap="round")]
    for sec in sections:
        part = []
        if sec.get("heading"):
            part.append(para(sec["heading"], head))
        if sec.get("text"):
            part.append(para(sec["text"], body))
        if sec.get("bullets"):
            part.append(ListFlowable([ListItem(para(b, body), leftIndent=16) for b in sec["bullets"]], bulletType="bullet",
                                     bulletColor=colors.HexColor(accent), bulletFontSize=12, leftIndent=16))
        picture = None
        if sec.get("chart_file_id"):
            img_path = _resolve_chart_image_path(files_dir, run_id, sec["chart_file_id"])
            w, h = _logo_size(img_path, width, 4.4 * inch)
            picture = RLImage(img_path, width=w, height=h, hAlign="LEFT")
        table = table_of(sec["table"]) if sec.get("table") else None
        if picture is not None and table is None and len(sec.get("bullets") or []) <= 8 and len(str(sec.get("text") or "")) < 1200:
            story.append(KeepTogether(part + [picture]))  # words and the chart they are about stay on one page
        else:
            story += part
            if table is not None:
                story += [table, Spacer(1, 8)]
            if picture is not None:
                story.append(picture)
        story.append(Spacer(1, 6))

    class _NumberedCanvas(rl_canvas.Canvas):
        """Keeps the pages until the end, because 'page 1 of 3' needs to know the 3."""
        pages: List[dict] = []

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.pages = []

        def showPage(self):
            self.pages.append(dict(self.__dict__))
            self._startPage()

        def save(self):
            counted["n"] = len(self.pages)
            for state in self.pages:
                self.__dict__.update(state)
                self.setFont("Helvetica", 8)
                self.setFillColor(muted)
                if footer:
                    self.drawString(margin, 0.5 * inch, str(footer)[:110])
                if counted["n"] > 1:
                    self.drawRightString(LETTER[0] - margin, 0.5 * inch, f"{self._pageNumber} / {counted['n']}")
                super().showPage()
            super().save()

    counted = {"n": 0}
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=LETTER, leftMargin=margin, rightMargin=margin, topMargin=0.75 * inch, bottomMargin=0.9 * inch,
                            title=str(title or "Report"))
    doc.build(story, canvasmaker=_NumberedCanvas)
    return buf.getvalue(), max(counted["n"], 1)


def _docx_line_below(cell, *, below: str, size: int):
    """A line under a Word table cell (python-docx has no call for it)."""
    from docx.oxml import OxmlElement
    from docx.oxml.ns import qn
    borders = OxmlElement("w:tcBorders")
    line = OxmlElement("w:bottom")
    for key, value in (("val", "single"), ("sz", str(size)), ("space", "0"), ("color", below.lstrip("#"))):
        line.set(qn(f"w:{key}"), value)
    borders.append(line)
    cell._tc.get_or_add_tcPr().append(borders)


def _render_docx_bytes(title, subtitle, footer, sections, files_dir, run_id, accent=DEFAULT_ACCENT, logo=None):
    try:
        from docx import Document
        from docx.enum.table import WD_TABLE_ALIGNMENT
        from docx.enum.text import WD_ALIGN_PARAGRAPH
        from docx.oxml import OxmlElement
        from docx.oxml.ns import qn
        from docx.shared import Inches, Pt, RGBColor
    except ImportError as exc:
        raise ImportError("python-docx is required for make_docx: pip install python-docx") from exc

    def rgb(color):
        return RGBColor.from_string(color.lstrip("#").upper())

    doc = Document()
    page = doc.sections[0]
    page.left_margin = page.right_margin = Inches(0.9)
    page.top_margin = page.bottom_margin = Inches(0.9)
    width = page.page_width - page.left_margin - page.right_margin
    for name, size, color, bold, before, after in (("Normal", 10.5, _INK, None, 0, 6), ("Title", 24, _INK, True, 0, 2),
                                                   ("Heading 2", 14, _INK, True, 16, 5)):
        style = doc.styles[name]
        style.font.name, style.font.size, style.font.color.rgb = "Arial", Pt(size), rgb(color)
        fonts = style.element.get_or_add_rPr().get_or_add_rFonts()
        for attr in [a for a in fonts.attrib if a.endswith("Theme")]:
            del fonts.attrib[attr]  # a theme font would win over the one named here
        for attr in ("ascii", "hAnsi", "eastAsia", "cs"):
            fonts.set(qn(f"w:{attr}"), "Arial")
        if bold is not None:
            style.font.bold = bold
        style.paragraph_format.space_before, style.paragraph_format.space_after = Pt(before), Pt(after)
        for old in style.element.findall(".//" + qn("w:pBdr")):
            old.getparent().remove(old)
    if logo:
        w, _h = _logo_size(logo, 2.2, 0.55)
        doc.add_picture(logo, width=Inches(w))
    doc.add_heading(title or "Report", level=0)
    lead = doc.add_paragraph(subtitle or "")
    for run in lead.runs:
        run.font.size, run.font.color.rgb = Pt(12), rgb(_MUTED)
    lead.paragraph_format.space_after = Pt(12)
    line = OxmlElement("w:pBdr")
    under = OxmlElement("w:bottom")
    for key, value in (("val", "single"), ("sz", "18"), ("space", "8"), ("color", accent.lstrip("#"))):
        under.set(qn(f"w:{key}"), value)
    line.append(under)
    lead._p.get_or_add_pPr().insert_element_before(line, "w:shd", "w:tabs", "w:suppressAutoHyphens", "w:spacing", "w:ind", "w:jc", "w:rPr")
    for sec in sections:
        if sec.get("heading"):
            doc.add_heading(str(sec["heading"]), level=2)
        if sec.get("text"):
            doc.add_paragraph(str(sec["text"]))
        if sec.get("bullets"):
            for b in sec["bullets"]:
                doc.add_paragraph(str(b), style="List Bullet").paragraph_format.space_after = Pt(3)
        table = sec.get("table")
        if table:
            cols = table.get("columns") or []
            rows = table.get("rows") or []
            if cols:
                right = _numeric_columns(len(cols), rows)
                tbl = doc.add_table(rows=1, cols=len(cols))
                tbl.alignment = WD_TABLE_ALIGNMENT.CENTER

                def fill(cell, value, i, header=False):
                    p = cell.paragraphs[0]
                    run = p.add_run(_cell_text(value))
                    run.font.size, run.bold = Pt(9.5), header
                    if header:
                        run.font.color.rgb = rgb(_readable(accent))
                    p.paragraph_format.space_before = p.paragraph_format.space_after = Pt(3)
                    if right[i]:
                        p.alignment = WD_ALIGN_PARAGRAPH.RIGHT
                    _docx_line_below(cell, below=accent if header else _HAIRLINE, size=10 if header else 4)

                for i, c in enumerate(cols):
                    fill(tbl.rows[0].cells[i], c, i, header=True)
                repeat = OxmlElement("w:tblHeader")
                tbl.rows[0]._tr.get_or_add_trPr().append(repeat)  # the column names again on every page
                for r in rows:
                    cells = tbl.add_row().cells
                    for i in range(len(cells)):
                        fill(cells[i], r[i] if i < len(r) else None, i)
                doc.add_paragraph().paragraph_format.space_after = Pt(2)
        if sec.get("chart_file_id"):
            img_path = _resolve_chart_image_path(files_dir, run_id, sec["chart_file_id"])
            doc.add_picture(img_path, width=width)
    if footer:
        p = page.footer.paragraphs[0]
        run = p.add_run(str(footer))
        run.font.size, run.font.color.rgb = Pt(8.5), rgb(_MUTED)

    buf = io.BytesIO()
    doc.save(buf)
    return buf.getvalue()


_NOT_AN_AMOUNT = ("id", "year", "code", "zip", "phone", "number", "no", "key", "sku", "postcode")


def _render_xlsx_bytes(sheets, accent=DEFAULT_ACCENT):
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Alignment, Font, PatternFill
        from openpyxl.utils import get_column_letter
    except ImportError as exc:
        raise ImportError("openpyxl is required for make_xlsx: pip install openpyxl") from exc

    wb = Workbook()
    default_ws = wb.active
    first = True
    fill = PatternFill("solid", fgColor=accent.lstrip("#").upper())
    on_fill = _text_on(accent).lstrip("#").upper()
    for sheet in sheets:
        name = str(sheet.get("name") or "Sheet")[:31]
        cols = sheet.get("columns") or []
        rows = sheet.get("rows") or []
        ws = default_ws if first else wb.create_sheet(title=name)
        if first:
            ws.title = name
            first = False
        right = _numeric_columns(len(cols), rows)
        for i, c in enumerate(cols, start=1):
            cell = ws.cell(row=1, column=i, value=c)
            cell.font = Font(name="Arial", size=10, bold=True, color=on_fill)
            cell.fill = fill
            cell.alignment = Alignment(horizontal="right" if right[i - 1] else "left", vertical="center")
        for r_i, row in enumerate(rows, start=2):
            for c_i, v in enumerate(row, start=1):
                cell = ws.cell(row=r_i, column=c_i, value=v)
                cell.font = Font(name="Arial", size=10)
                words = str(cols[c_i - 1]).lower().replace("_", " ").split() if c_i <= len(cols) else []
                if _is_number(v) and abs(v) >= 1000 and not any(w in _NOT_AN_AMOUNT for w in words):
                    cell.number_format = "#,##0" if float(v).is_integer() else "#,##0.00"
        if cols:
            ws.row_dimensions[1].height = 22
            ws.freeze_panes = "A2"
            if rows:
                ws.auto_filter.ref = f"A1:{get_column_letter(len(cols))}{len(rows) + 1}"
            for i, c in enumerate(cols):
                longest = max([len(str(c)) + 3] + [len(_cell_text(r[i])) + 2 for r in rows[:500] if i < len(r)])
                ws.column_dimensions[get_column_letter(i + 1)].width = min(60, max(9, longest * 1.1))

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


# ── PowerPoint ────────────────────────────────────────────────────────────────────────────────────────────────────
_PPTX_MAX_SLIDES = 60
_PPTX_MAX_TABLE_ROWS = 18
# layout kind -> the standard Office layout names to look for, in order (templates usually keep these names)
_PPTX_LAYOUT_NAMES = {
    "title": ["Title Slide"],
    "content": ["Title and Content", "Title, Content", "Content"],
    "two_content": ["Two Content", "Comparison"],
    "section": ["Section Header", "Section Title"],
    "title_only": ["Title Only"],
    "blank": ["Blank"],
}


def _validate_slides(slides: Optional[List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    if not slides or not isinstance(slides, list):
        raise ToolError("slides must be a non-empty list of {title, layout, text, bullets, table, chart_file_id, notes}")
    if len(slides) > _PPTX_MAX_SLIDES:
        raise ToolError(f"{len(slides)} slides requested; the limit is {_PPTX_MAX_SLIDES}")
    for i, sl in enumerate(slides):
        if not isinstance(sl, dict):
            raise ToolError(f"slides[{i}] must be a dict")
        rows = ((sl.get("table") or {}).get("rows")) or []
        if len(rows) > _PPTX_MAX_TABLE_ROWS:
            raise ToolError(f"slides[{i}].table has {len(rows)} rows; split it across slides "
                            f"(max {_PPTX_MAX_TABLE_ROWS} per slide)")
    return slides


def _open_pptx_template(template_path: Optional[str], keep_template_slides: bool = False):
    """A Presentation from the admin's template (.pptx or .potx), or python-pptx's plain default.
    A .potx is a .pptx whose main part has the 'template' content type -- python-pptx only opens the
    'presentation' one, so the content type is rewritten in memory (the file on disk is untouched).
    The template's own example slides are dropped unless keep_template_slides is set."""
    try:
        from pptx import Presentation
    except ImportError as exc:
        raise ImportError("python-pptx is required for make_pptx: pip install python-pptx") from exc
    if not template_path:
        return Presentation()
    if not os.path.isfile(template_path):
        raise ToolError(f"the configured PowerPoint template was not found on the server: {os.path.basename(template_path)}")
    import zipfile
    with open(template_path, "rb") as f:
        raw = f.read()
    src = zipfile.ZipFile(io.BytesIO(raw))
    ct = src.read("[Content_Types].xml")
    template_ct = b"application/vnd.openxmlformats-officedocument.presentationml.template.main+xml"
    if template_ct in ct:
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
            for item in src.infolist():
                data = src.read(item.filename)
                if item.filename == "[Content_Types].xml":
                    data = data.replace(template_ct, b"application/vnd.openxmlformats-officedocument.presentationml.presentation.main+xml")
                dst.writestr(item, data)
        raw = out.getvalue()
    prs = Presentation(io.BytesIO(raw))
    if not keep_template_slides:
        sld_ids = prs.slides._sldIdLst
        for sld_id in list(sld_ids):
            prs.part.drop_rel(sld_id.rId)
            sld_ids.remove(sld_id)
    return prs


def _pptx_layout(prs, layout: Optional[str], default_kind: str):
    """Resolve `layout`: an exact layout name from the template (case-insensitive), else a kind
    (title/content/two_content/section/title_only/blank) mapped to the template's standard layout names,
    else a structural match on the layout's placeholders."""
    from pptx.enum.shapes import PP_PLACEHOLDER as PH

    layouts = list(prs.slide_layouts)
    want = (layout or default_kind).strip()
    for lo in layouts:
        if lo.name.strip().lower() == want.lower():
            return lo
    kind = want.lower().replace(" ", "_").replace("-", "_")
    if kind not in _PPTX_LAYOUT_NAMES:
        raise ToolError(f"unknown layout {layout!r}; use one of {sorted(_PPTX_LAYOUT_NAMES)} or a layout name "
                        f"from the template: {[lo.name for lo in layouts]}")
    for name in _PPTX_LAYOUT_NAMES[kind]:
        for lo in layouts:
            if lo.name.strip().lower() == name.lower():
                return lo

    def types(lo):
        return {ph.placeholder_format.type for ph in lo.placeholders}

    def has_body(t):
        return bool(t & {PH.BODY, PH.OBJECT})

    checks = {
        "title": lambda t: PH.CENTER_TITLE in t,
        "content": lambda t: PH.TITLE in t and has_body(t),
        "two_content": lambda t: PH.TITLE in t and has_body(t),
        "section": lambda t: PH.TITLE in t,
        "title_only": lambda t: PH.TITLE in t and not has_body(t),
        "blank": lambda t: not t,
    }
    for lo in layouts:
        if checks[kind](types(lo)):
            return lo
    return layouts[min(1, len(layouts) - 1)]


def _pptx_fill_text(text_frame, text: Optional[str], bullets: Optional[List[Any]]):
    lines: List[Tuple[str, int]] = []
    if text:
        lines += [(ln, 0) for ln in str(text).split("\n") if ln.strip()]
    for b in bullets or []:
        if isinstance(b, dict):  # {text, level} for a nested bullet
            lines.append((str(b.get("text", "")), max(0, min(int(b.get("level", 0) or 0), 4))))
        else:
            lines.append((str(b), 0))
    text_frame.word_wrap = True
    for i, (ln, level) in enumerate(lines):
        para = text_frame.paragraphs[0] if i == 0 else text_frame.add_paragraph()
        para.text = ln
        para.level = level


def _pptx_add_table(slide, table: Dict[str, Any], box, accent: Optional[str] = None):
    from pptx.dml.color import RGBColor
    from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
    from pptx.util import Pt

    cols = [str(c) for c in (table.get("columns") or [])]
    rows = table.get("rows") or []
    if not cols:
        raise ToolError("a slide table needs 'columns'")
    left, top, width, height = box
    row_h = min(int(height / (len(rows) + 1)), Pt(34))
    right = _numeric_columns(len(cols), rows)
    frame = slide.shapes.add_table(len(rows) + 1, len(cols), left, top, width, row_h * (len(rows) + 1))
    size = Pt(14 if len(rows) <= 6 else 11 if len(rows) <= 12 else 9)
    need = [max(6, min(40, max([len(n)] + [len(_cell_text(r[i])) for r in rows if i < len(r)]))) for i, n in enumerate(cols)]
    for i, n in enumerate(need):
        frame.table.columns[i].width = int(width * n / sum(need))

    def settle(cell, c):
        cell.vertical_anchor = MSO_ANCHOR.MIDDLE
        if right[c]:
            for p in cell.text_frame.paragraphs:
                p.alignment = PP_ALIGN.RIGHT

    for c, name in enumerate(cols):
        cell = frame.table.cell(0, c)
        cell.text = name
        settle(cell, c)
        for p in cell.text_frame.paragraphs:
            for r in p.runs:
                r.font.size, r.font.bold = size, True
                if accent:
                    r.font.color.rgb = RGBColor.from_string(_text_on(accent).lstrip("#").upper())
    for r_i, row in enumerate(rows, start=1):
        for c in range(len(cols)):
            cell = frame.table.cell(r_i, c)
            cell.text = "" if c >= len(row) or row[c] is None else str(row[c])
            settle(cell, c)
            for p in cell.text_frame.paragraphs:
                for r in p.runs:
                    r.font.size = size


def _pptx_add_picture(slide, path: str, box, top_left: bool = False):
    """Fit the image inside `box` keeping its aspect ratio (a picture placeholder would crop a chart)."""
    left, top, width, height = box
    pic = slide.shapes.add_picture(path, left, top, width=width)
    if pic.height > height:
        ratio = height / pic.height
        pic.height, pic.width = int(height), int(pic.width * ratio)
    pic.left = int(left if top_left else left + (width - pic.width) / 2)
    pic.top = int(top if top_left else top + (height - pic.height) / 2)


def _style_plain_pptx(prs, accent: str):
    """python-pptx's own template is a bare 4:3 page in Office blue. Without a company template: widescreen, left-aligned
    titles and the accent color in the theme, so tables, and anything a person adds later, match by themselves."""
    import re

    from lxml import etree
    from pptx.enum.shapes import PP_PLACEHOLDER as PH
    from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
    from pptx.opc.constants import RELATIONSHIP_TYPE as RT
    from pptx.util import Inches, Pt

    prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
    palette = _chart_palette(accent)
    theme = prs.slide_master.part.part_related_by(RT.THEME)
    xml = theme.blob.decode("utf-8")
    for i in range(1, 7):
        xml = re.sub(rf"(<a:accent{i}>).*?(</a:accent{i}>)", rf'\g<1><a:srgbClr val="{palette[(i - 1) % len(palette)].lstrip("#").upper()}"/>\g<2>', xml, flags=re.S)
    xml = re.sub(r"(<a:dk2>).*?(</a:dk2>)", rf'\g<1><a:srgbClr val="{_INK.lstrip("#").upper()}"/>\g<2>', xml, flags=re.S)
    xml = re.sub(r'(<a:(?:major|minor)Font>\s*<a:latin typeface=")[^"]*', r"\g<1>Arial", xml)  # a font every computer has
    theme._blob = xml.encode("utf-8")

    side, full = Inches(0.75), Inches(13.333) - 2 * Inches(0.75)
    words = Inches(4.5)

    def place(shape, x, y, w, h):
        shape.left, shape.top, shape.width, shape.height = int(x), int(y), int(w), int(h)

    for owner in [prs.slide_master, *prs.slide_layouts]:
        if owner is not prs.slide_master and owner.name not in ("Title Slide", "Title and Content", "Two Content", "Title Only", "Section Header", "Blank"):
            for shape in owner.shapes:  # layouts nobody here picks still have to fit the wider page
                if shape.left is not None and shape.width is not None:
                    shape.left, shape.width = int(shape.left * 4 / 3), int(shape.width * 4 / 3)
            continue
        bodies = []
        for ph in owner.placeholders:
            kind = ph.placeholder_format.type
            if kind in (PH.TITLE, PH.CENTER_TITLE):
                tall = owner is not prs.slide_master and owner.name in ("Title Slide", "Section Header")
                place(ph, side, Inches(2.2) if tall else Inches(0.5), full, Inches(1.6) if tall else Inches(0.95))
                ph.text_frame.vertical_anchor = MSO_ANCHOR.BOTTOM if tall else MSO_ANCHOR.MIDDLE
            elif kind in (PH.BODY, PH.OBJECT, PH.SUBTITLE):
                bodies.append(ph)
            elif kind in (PH.DATE, PH.FOOTER, PH.SLIDE_NUMBER) and ph.left is not None:
                ph.left, ph.width = int(ph.left * 4 / 3), int(ph.width * 4 / 3)
        if owner is not prs.slide_master and owner.name in ("Title Slide", "Section Header"):
            for ph in bodies:
                place(ph, side, Inches(3.95), full, Inches(1.0))
                ph.text_frame.vertical_anchor = MSO_ANCHOR.TOP
        elif len(bodies) == 2:
            for ph, x, w in zip(sorted(bodies, key=lambda p: p.left or 0), (side, side + words + Inches(0.4)), (words, full - words - Inches(0.4))):
                place(ph, x, Inches(1.75), w, Inches(5.0))  # the chart or table gets more room than the words
        else:
            for ph in bodies:
                place(ph, side, Inches(1.75), full, Inches(5.0))

    a = "{http://schemas.openxmlformats.org/drawingml/2006/main}"
    styles = prs.slide_master.element.find("{http://schemas.openxmlformats.org/presentationml/2006/main}txStyles")
    title_style, body_style = styles[0], styles[1]
    for level in title_style.iter(f"{a}lvl1pPr"):
        level.set("algn", "l")
        for run in level.iter(f"{a}defRPr"):
            run.set("sz", "3000")
            run.set("b", "1")
    for n, size in enumerate((2000, 1800, 1600, 1400, 1400), start=1):
        for level in body_style.iter(f"{a}lvl{n}pPr"):
            for old in level.findall(f"{a}buClr"):
                level.remove(old)
            bullet = level.find(f"{a}buFont")
            color = etree.Element(f"{a}buClr")
            etree.SubElement(color, f"{a}schemeClr").set("val", "accent1")
            if bullet is not None:
                bullet.addprevious(color)
            for run in level.iter(f"{a}defRPr"):
                run.set("sz", str(size))

    def open_page(slide):
        """The opening slide (and a section's) stands on the accent color."""
        slide.background.fill.solid()
        from pptx.dml.color import RGBColor
        slide.background.fill.fore_color.rgb = RGBColor.from_string(accent.lstrip("#").upper())
        ink = RGBColor.from_string(_text_on(accent).lstrip("#").upper())
        for ph in slide.placeholders:
            for p in ph.text_frame.paragraphs:
                p.alignment = PP_ALIGN.LEFT
                for run in p.runs:
                    run.font.color.rgb = ink
                    run.font.size = Pt(44) if ph.placeholder_format.type in (PH.TITLE, PH.CENTER_TITLE) else Pt(22)

    return open_page


def _render_pptx_bytes(title, subtitle, slides, files_dir, run_id, template_path=None, keep_template_slides=False,
                       accent=DEFAULT_ACCENT, logo=None):
    from pptx.dml.color import RGBColor
    from pptx.enum.shapes import MSO_SHAPE, PP_PLACEHOLDER as PH
    from pptx.util import Emu, Inches, Pt

    prs = _open_pptx_template(template_path, keep_template_slides)
    open_page = None if template_path else _style_plain_pptx(prs, accent)  # a company template brings its own look and logo
    logo = None if template_path else logo
    sw, sh = prs.slide_width, prs.slide_height
    warnings: List[str] = []

    def remove(ph):
        el = ph._element
        el.getparent().remove(el)

    if title:
        s = prs.slides.add_slide(_pptx_layout(prs, "title", "title"))
        if s.shapes.title is not None:
            s.shapes.title.text = str(title)
        for ph in list(s.placeholders):
            if ph.placeholder_format.type == PH.SUBTITLE and subtitle:
                ph.text_frame.text = str(subtitle)
            elif ph.placeholder_format.type not in (PH.TITLE, PH.CENTER_TITLE):
                remove(ph)
        if open_page:
            open_page(s)
        if logo:
            w, h = _logo_size(logo, 2.4, 0.7)
            card = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(0.75), Inches(0.6), Inches(w + 0.36), Inches(h + 0.3))
            card.adjustments[0] = 0.12  # white behind the logo: a logo in the brand color would vanish on it
            card.fill.solid()
            card.fill.fore_color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
            card.line.fill.background()
            card.shadow.inherit = False
            s.shapes.add_picture(logo, Inches(0.93), Inches(0.75), Inches(w), Inches(h))

    for i, spec in enumerate(slides):
        text, bullets = spec.get("text"), spec.get("bullets")
        table, chart_id = spec.get("table"), spec.get("chart_file_id")
        has_words, has_visual = bool(text or bullets), bool(table or chart_id)
        if table and chart_id:
            raise ToolError(f"slides[{i}]: put a table and a chart on separate slides")
        default_kind = "two_content" if has_words and has_visual else "content" if has_words else "title_only"
        slide = prs.slides.add_slide(_pptx_layout(prs, spec.get("layout"), default_kind))

        title_shape = slide.shapes.title
        if spec.get("title"):
            if title_shape is not None:
                title_shape.text = str(spec["title"])
            else:
                tb = slide.shapes.add_textbox(Inches(0.5), Inches(0.3), sw - Inches(1), Inches(0.9))
                tb.text_frame.text = str(spec["title"])
                tb.text_frame.paragraphs[0].runs[0].font.size = Pt(28)

        bodies = [ph for ph in slide.placeholders
                  if ph.placeholder_format.type in (PH.BODY, PH.OBJECT, PH.SUBTITLE) and ph.placeholder_format.idx != 0]
        bodies.sort(key=lambda ph: (ph.left or 0, ph.top or 0))
        title_bottom = (title_shape.top + title_shape.height) if title_shape is not None and title_shape.top is not None else Inches(1.3)
        edge = Inches(0.75) if open_page else Inches(0.5)
        full = (edge, Emu(title_bottom + Inches(0.25 if open_page else 0.15)), Emu(sw - 2 * edge), Emu(sh - title_bottom - Inches(0.9 if open_page else 0.6)))

        def box_of(ph):
            return (ph.left, ph.top, ph.width, ph.height)

        if has_words and has_visual:
            if len(bodies) >= 2:
                text_ph, visual_box = bodies[0], box_of(bodies[1])
                remove(bodies[1])
            else:
                half = Emu(int((full[2] - Inches(0.3)) / 2))
                visual_box = (Emu(full[0] + half + Inches(0.3)), full[1], half, full[3])
                text_ph = bodies[0] if bodies else None
                if text_ph is not None:
                    text_ph.left, text_ph.top, text_ph.width, text_ph.height = full[0], full[1], half, full[3]
            if text_ph is None:
                text_ph = slide.shapes.add_textbox(full[0], full[1], Emu(int((full[2] - Inches(0.3)) / 2)), full[3])
            _pptx_fill_text(text_ph.text_frame, text, bullets)
            used = {id(text_ph)}
        elif has_words:
            target = bodies[0] if bodies else slide.shapes.add_textbox(*full)
            _pptx_fill_text(target.text_frame, text, bullets)
            used, visual_box = {id(target)}, None
        else:
            visual_box = box_of(bodies[0]) if bodies and bodies[0].width else full
            used = set()

        if table:
            _pptx_add_table(slide, table, visual_box, accent if open_page else None)
        if chart_id:
            _pptx_add_picture(slide, _resolve_chart_image_path(files_dir, run_id, chart_id), visual_box, top_left=bool(open_page))

        for ph in list(slide.placeholders):  # no empty "Click to add text" boxes left behind
            if id(ph) in used or ph.placeholder_format.type in (PH.TITLE, PH.CENTER_TITLE):
                continue
            if not (ph.has_text_frame and ph.text_frame.text.strip()):
                remove(ph)
        if title_shape is not None and not spec.get("title"):
            remove(title_shape)

        if open_page and slide.slide_layout.name == "Section Header":
            open_page(slide)
        elif logo:
            w, h = _logo_size(logo, 1.3, 0.35)
            slide.shapes.add_picture(logo, Emu(sw - Inches(w + 0.5)), Emu(sh - Inches(h + 0.25)), Inches(w), Inches(h))

        if spec.get("notes"):
            slide.notes_slide.notes_text_frame.text = str(spec["notes"])
        n_lines = len(bullets or []) + len(str(text or "").split("\n"))
        if n_lines > 10:
            warnings.append(f"slides[{i}] has {n_lines} lines of text; consider splitting it")

    buf = io.BytesIO()
    prs.save(buf)
    return buf.getvalue(), len(prs.slides), warnings


# ── the toolset ───────────────────────────────────────────────────────────────────────────────────────────────────
class ReportTools:
    """`call(tool, args)` is the one safe entry point (allow-list, per-run file/size caps, error shaping,
    manifest bookkeeping). The `t_*` methods are the raw implementations."""

    def __init__(
        self,
        files_dir: str,
        *,
        run_id: Optional[str] = None,
        allow: Optional[List[str]] = None,
        max_file_bytes: int = 5_000_000,
        max_files_per_run: int = 20,
        file_retention_hours: float = 24.0,
        audit: Optional[Any] = None,
        pptx_templates: Optional[Dict[str, str]] = None,
        keep_template_slides: bool = False,
        accent_color: str = DEFAULT_ACCENT,
        chart_colors: Optional[List[str]] = None,
        logo_path: Optional[str] = None,
    ):
        self.files_dir = files_dir
        self.run_id = run_id
        if allow is None:
            allow = list(ALL_TOOLS)
        unknown = sorted(set(allow) - set(ALL_TOOLS))
        if unknown:
            raise ValueError(f"unknown tool(s) in allow: {unknown}; valid: {list(ALL_TOOLS)}")
        self.allow = frozenset(allow)
        self.max_file_bytes = max(1024, int(max_file_bytes))
        self.max_files_per_run = max(1, int(max_files_per_run))
        self.file_retention_hours = float(file_retention_hours)
        self._audit = audit or (lambda line: _AUDIT.info(line))
        self.pptx_templates = {str(k): str(v) for k, v in (pptx_templates or {}).items() if v}
        self.keep_template_slides = bool(keep_template_slides)
        self.accent_color = _hex_color(accent_color or DEFAULT_ACCENT)
        self.chart_colors = [_hex_color(x, "chart_colors") for x in chart_colors or []]
        self.logo_path = os.path.expanduser(logo_path) if logo_path else None
        try:
            sweep_old_report_runs(self.files_dir, self.file_retention_hours)
        except OSError:  # a sweep failure must never block a tool call
            pass

    def tool_names(self) -> List[str]:
        return [t for t in ALL_TOOLS if t in self.allow]

    def call(self, tool: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        args = dict(args or {})
        try:
            self._audit(f"report_tools call tool={tool} args_keys={sorted(args.keys())}")
        except Exception:  # an audit sink must never break a call
            pass
        if tool not in ALL_TOOLS:
            return {"error": f"unknown tool {tool!r}; available: {self.tool_names()}"}
        if tool not in self.allow:
            return {"error": f"tool {tool!r} is not enabled (allowed: {self.tool_names()})"}
        try:
            result = getattr(self, f"t_{tool}")(**args)
        except ToolError as e:
            return {"error": str(e)}
        except ImportError as e:
            return {"error": str(e)}
        except TypeError as e:
            return {"error": f"bad arguments for {tool}: {e}"}
        except Exception as e:  # noqa: BLE001 -- surface as data, the agent loop must not crash
            return {"error": f"{tool} failed: {type(e).__name__}: {e}"}
        return result

    def _logo(self) -> Optional[str]:
        """The logo, when it can be used. A moved picture must not cost anybody their report."""
        if not self.logo_path:
            return None
        try:
            _logo_size(self.logo_path, 1, 1)
            return self.logo_path
        except Exception as e:  # noqa: BLE001
            _AUDIT.warning(f"report_tools: the logo {os.path.basename(self.logo_path)!r} was left out: {type(e).__name__}")
            return None

    # -- shared bookkeeping -------------------------------------------------------------------------------------
    def _write_file(self, tool: str, name: str, media_type: str, data: bytes) -> Dict[str, Any]:
        if len(read_run_manifest(self.files_dir, self.run_id)) >= self.max_files_per_run:
            raise ToolError(f"max_files_per_run ({self.max_files_per_run}) already reached for this run")
        if len(data) > self.max_file_bytes:
            raise ToolError(f"generated file is {len(data)} bytes, over the max_file_bytes cap ({self.max_file_bytes})")
        file_id = uuid.uuid4().hex[:12]
        run_dir = _report_run_dir(self.files_dir, self.run_id)
        os.makedirs(run_dir, exist_ok=True)
        path = os.path.join(run_dir, f"{file_id}_{name}")
        with open(path, "wb") as f:
            f.write(data)
        entry = {
            "file_id": file_id, "name": name, "media_type": media_type, "path": path,
            "size_bytes": len(data), "tool": tool,
            "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        append_to_report_manifest(self.files_dir, self.run_id, entry)
        return entry

    # -- tools ----------------------------------------------------------------------------------------------------
    def t_make_chart(
        self, kind: str = "auto", title: str = "", subtitle: Optional[str] = None, x_label: Optional[str] = None,
        y_label: Optional[str] = None, unit: Optional[str] = None, series: Optional[List[Dict[str, Any]]] = None,
        labels: Optional[List[Any]] = None, values: Optional[List[Any]] = None, timestamps: Optional[List[Any]] = None,
        bucket: Optional[str] = None, group_by: Optional[List[str]] = None,
        records: Optional[List[Dict[str, Any]]] = None, time_field: Optional[str] = None, group_field: Optional[str] = None,
        colors: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        if kind not in ("auto", "line", "bar", "bar_grouped", "barh", "area", "scatter", "heatmap", "pie"):
            raise ToolError(f"kind must be one of auto/line/bar/bar_grouped/barh/area/scatter/heatmap/pie, got {kind!r}")
        resolved_kind, resolved_series, warnings, is_time_x = _resolve_chart_series(
            kind, series, labels, values, timestamps, bucket, group_by,
            records=records, time_field=time_field, group_field=group_field,
        )
        palette = _chart_palette(self.accent_color, self.chart_colors)
        if not colors and not self.chart_colors and resolved_kind in ("bar", "bar_grouped", "line", "area"):
            outcome = _status_colors([s.get("name") for s in resolved_series])
            palette = outcome or palette
        if colors:
            try:
                palette = _chart_palette(self.accent_color, [colors] if isinstance(colors, str) else list(colors))
            except ValueError as e:
                raise ToolError(str(e).replace("chart_colors", "colors")) from None
        png = _render_chart_png(resolved_kind, title, subtitle, x_label, y_label, unit, resolved_series, is_time_x, palette)
        entry = self._write_file("make_chart", "chart.png", "image/png", png)
        result = {
            "file_id": entry["file_id"], "name": entry["name"], "media_type": entry["media_type"],
            "bytes": entry["size_bytes"], "kind_used": resolved_kind,
        }
        if warnings:
            result["warnings"] = warnings
        return result

    def t_make_infographic(
        self, kind: str = "tiles", items: Optional[List[Dict[str, Any]]] = None, title: str = "",
        subtitle: Optional[str] = None, unit: Optional[str] = None,
    ) -> Dict[str, Any]:
        items = _check_items(kind, items)
        png = _render_infographic_png(kind, title, subtitle, items, unit, _chart_palette(self.accent_color, self.chart_colors))
        entry = self._write_file("make_infographic", f"{kind}.png", "image/png", png)
        return {"file_id": entry["file_id"], "name": entry["name"], "media_type": entry["media_type"], "bytes": entry["size_bytes"], "kind_used": kind}

    def t_make_pdf(
        self, title: str = "Report", subtitle: Optional[str] = None, footer: Optional[str] = None,
        sections: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        sections = _validate_sections(sections)
        pdf_bytes, pages = _render_pdf_bytes(title, subtitle, footer, sections, self.files_dir, self.run_id,
                                               accent=self.accent_color, logo=self._logo())
        entry = self._write_file("make_pdf", "report.pdf", "application/pdf", pdf_bytes)
        return {
            "file_id": entry["file_id"], "name": entry["name"], "media_type": entry["media_type"],
            "bytes": entry["size_bytes"], "pages": pages,
        }

    def t_make_docx(
        self, title: str = "Report", subtitle: Optional[str] = None, footer: Optional[str] = None,
        sections: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        sections = _validate_sections(sections)
        docx_bytes = _render_docx_bytes(title, subtitle, footer, sections, self.files_dir, self.run_id,
                                               accent=self.accent_color, logo=self._logo())
        entry = self._write_file(
            "make_docx", "report.docx",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document", docx_bytes,
        )
        return {
            "file_id": entry["file_id"], "name": entry["name"], "media_type": entry["media_type"],
            "bytes": entry["size_bytes"],
        }

    def t_make_xlsx(self, sheets: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
        sheets = _validate_sheets(sheets)
        xlsx_bytes = _render_xlsx_bytes(sheets, accent=self.accent_color)
        entry = self._write_file(
            "make_xlsx", "report.xlsx",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", xlsx_bytes,
        )
        return {
            "file_id": entry["file_id"], "name": entry["name"], "media_type": entry["media_type"],
            "bytes": entry["size_bytes"],
        }


    def t_make_pptx(
        self, title: Optional[str] = None, subtitle: Optional[str] = None,
        slides: Optional[List[Dict[str, Any]]] = None, template: Optional[str] = None,
    ) -> Dict[str, Any]:
        slides = _validate_slides(slides)
        if template is not None and template not in self.pptx_templates:
            raise ToolError(f"unknown template {template!r}; configured: {sorted(self.pptx_templates) or 'none'}")
        name = template or ("default" if "default" in self.pptx_templates else next(iter(self.pptx_templates), None))
        path = self.pptx_templates.get(name) if name else None
        pptx_bytes, n, warnings = _render_pptx_bytes(title, subtitle, slides, self.files_dir, self.run_id,
                                                      template_path=path, keep_template_slides=self.keep_template_slides,
                                                      accent=self.accent_color, logo=self._logo())
        entry = self._write_file(
            "make_pptx", "presentation.pptx",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation", pptx_bytes,
        )
        result = {
            "file_id": entry["file_id"], "name": entry["name"], "media_type": entry["media_type"],
            "bytes": entry["size_bytes"], "slides": n, "template": name or "built-in default",
        }
        if warnings:
            result["warnings"] = warnings
        return result


def _this_module_name() -> str:
    """The real importable dotted path for the `python -m <this>` stdio server invocation -- same fix/rationale
    as dagster_instance_tools' own `_this_module_name` (duplicated here, not imported, per this repo's
    self-contained-component convention): `__name__` is literally `"__main__"` for both a bare `python
    component.py` and a `python -m dotted.path` invocation, so `__spec__.name` is used instead."""
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "report_tools_server's mcp_server_resource_key path must be run as `python -m "
        "<dotted.path.to.this.module>` (e.g. `python -m "
        "dagster_community_components.assets.ai.report_tools_server.component`), not `python "
        "component.py` directly. See README.md."
    )


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource (name/type/command/url/env/headers/headers_env) -- inlined here
    rather than imported, byte-identical to dagster_instance_tools' / knowledge_search_server's own copies
    (structurally checked in tests/test_drift.py). `env`'s DAGSTER_HOME (and any live_env_passthrough names) is
    deliberately NOT baked in at construction time -- read fresh from the environment every time model_dump() is
    actually called (run time), since that can differ from code-location load time."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    live_env_passthrough: Optional[List[str]] = None

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        passthrough = dumped.pop("live_env_passthrough", None)
        if dumped.get("type") == "stdio" and passthrough:
            env = dict(dumped.get("env") or {})
            for var_name in passthrough:
                value = os.environ.get(var_name)
                if value:
                    env[var_name] = value
            dumped["env"] = env
        return dumped


# ── Dagster component: registers the toolset as a resource ──────────────────────────────────────────────────────
class ReportToolsServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers deterministic chart/PDF/Word/Excel file builders as a resource (default key `report_tools`) and,
    when mcp_server_resource_key is set, ALSO as a stdio MCP server any mcp_servers-aware agent can call.

    Use inside assets/ops: `context.resources.report_tools.call("make_chart", {...})`.
    For a chat agent (MCP only) set `mcp_server_resource_key` -- see README.md."""

    resource_key: str = Field(default="report_tools", description="Resource key the toolset is registered under")
    files_dir: str = Field(
        description="Local directory root for generated files, one subfolder per dagster/run_id. Create it with "
                     "write access for whichever process runs the chat agent."
    )
    allow: Optional[List[str]] = Field(
        default=None, description=f"Hard allow-list of tools (default: all). Valid: {', '.join(ALL_TOOLS)}."
    )
    max_file_bytes: int = Field(default=5_000_000, description="Per-file size cap in bytes. A file over this is rejected, not truncated.")
    max_files_per_run: int = Field(default=20, description="Max files a single run (dagster/run_id) may generate across all tools.")
    file_retention_hours: float = Field(
        default=24.0,
        description="A run's generated files (and its manifest) are deleted this many hours after they were "
                     "written -- swept opportunistically on each tool call, not a scheduled job.",
    )
    run_id_template: Optional[str] = Field(
        default="{run_id}",
        description=(
            "Template for the REPORT_TOOLS_RUN_ID env var set on the stdio MCP server (mcp_server_resource_key "
            "only) -- left as the literal string '{run_id}' here; the CALLING agent's own generic "
            "{run_id}/{tag.*} substitution resolves it to the real run id before the subprocess is spawned (same "
            "mechanism as knowledge_search_server's run_id_template). This is what scopes every generated file "
            "and its manifest to the run that made it, so slack_reply / teams_reply only ever post files from "
            "their OWN run."
        ),
    )
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource (same name/type/command/env shape as "
            "MCPServerResource) under this key, built from this component's own settings -- python -m this "
            "module, with REPORT_TOOLS_* env vars set from files_dir/allow/max_file_bytes/max_files_per_run/"
            "file_retention_hours/run_id_template. DAGSTER_HOME, DAGSTER_CLOUD_DEPLOYMENT_NAME, and anything "
            "listed in mcp_extra_env_vars are read fresh from the environment at run time, not baked in at "
            "component load. Any mcp_servers-aware component can then reference it via server_resource_key."
        ),
    )
    accent_color: str = Field(
        default=DEFAULT_ACCENT,
        description="Your color, such as #4136d1: the first color in charts, and the lines, column names and title slide of "
                    "PDF, Word, Excel and PowerPoint files. The other chart colors are picked to go with it.",
    )
    chart_colors: Optional[List[str]] = Field(
        default=None,
        description="Your own chart colors in order, such as ['#4136d1', '#f2a600', '#00b894']. Left empty, they are picked "
                    "to go with accent_color and to stay easy to tell apart, also for color-blind readers.",
    )
    logo_path: Optional[str] = Field(
        default=None,
        description="Path to a PNG or JPG of your logo on the machine that runs the tools. Shown at the top of PDF and Word "
                    "files and on slides (a PowerPoint template brings its own).",
    )
    pptx_template_path: Optional[str] = Field(
        default=None,
        description="make_pptx: path to your company's PowerPoint template (.pptx or .potx) on the machine that runs "
                    "the tools. Slides are built on its masters and layouts, so they get your fonts, colours and logo. "
                    "Unset: python-pptx's plain default template.",
    )
    pptx_templates: Optional[Dict[str, str]] = Field(
        default=None,
        description="make_pptx: extra named templates, {name: path}. The model picks one with make_pptx's `template` "
                    "argument (e.g. {board: /templates/board.potx, sales: /templates/sales.pptx}). pptx_template_path, "
                    "if set, is the 'default' entry.",
    )
    keep_template_slides: bool = Field(
        default=False,
        description="make_pptx: keep the template's own slides at the start of each deck. Off by default: most "
                    "templates ship sample slides that should not appear in generated decks.",
    )
    mcp_extra_env_vars: Optional[List[str]] = Field(
        default=None,
        description="mcp_server_resource_key only. Extra env var NAMES to copy (read fresh every time a consumer "
                    "resolves the resource) from this process into the spawned MCP server's env.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("allow", "mcp_extra_env_vars", "chart_colors"), csv=(), tags=())

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Report Tools Server', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        allow = list(self.allow) if self.allow else None
        if allow is not None:
            bad = sorted(set(allow) - set(ALL_TOOLS))
            if bad:
                raise ValueError(f"unknown tool(s) in allow: {bad}; valid: {list(ALL_TOOLS)}")
        files_dir = self.files_dir
        max_bytes, max_files = int(self.max_file_bytes), int(self.max_files_per_run)
        retention = float(self.file_retention_hours)
        templates: Dict[str, str] = dict(self.pptx_templates or {})
        if self.pptx_template_path:
            templates["default"] = self.pptx_template_path
        keep_slides = bool(self.keep_template_slides)
        accent = _hex_color(self.accent_color or DEFAULT_ACCENT)  # a typo shows when the project loads, not in a run
        chart_colors = [_hex_color(x, "chart_colors") for x in self.chart_colors or []]
        logo = self.logo_path

        def _init(init_context):
            # Always run_id=None in-process -- there is no live Dagster run context this server-facing resource
            # can read a run id from any more reliably than knowledge_search_server's own equivalent field can
            # (see its own run_id Field docstring); real run-scoping only happens through the MCP server path
            # below, via REPORT_TOOLS_RUN_ID resolved by the calling agent.
            return ReportTools(files_dir, run_id=None, allow=allow, max_file_bytes=max_bytes, max_files_per_run=max_files, file_retention_hours=retention,
                               pptx_templates=templates, keep_template_slides=keep_slides,
                               accent_color=accent, chart_colors=chart_colors, logo_path=logo)

        res = dg.ResourceDefinition(resource_fn=_init, description="Deterministic chart/PDF/Word/Excel/PowerPoint file builders for agents.")
        resources: Dict[str, Any] = {self.resource_key: res}

        if self.mcp_server_resource_key:
            mcp_env: Dict[str, str] = {
                "REPORT_TOOLS_FILES_DIR": files_dir,
                "REPORT_TOOLS_MAX_FILE_BYTES": str(max_bytes),
                "REPORT_TOOLS_MAX_FILES_PER_RUN": str(max_files),
                "REPORT_TOOLS_RETENTION_HOURS": str(retention),
            }
            if allow:
                mcp_env["REPORT_TOOLS_ALLOW"] = ",".join(allow)
            if templates:
                mcp_env["REPORT_TOOLS_PPTX_TEMPLATES"] = json.dumps(templates)
            if keep_slides:
                mcp_env["REPORT_TOOLS_KEEP_TEMPLATE_SLIDES"] = "1"
            mcp_env["REPORT_TOOLS_ACCENT_COLOR"] = accent
            if chart_colors:
                mcp_env["REPORT_TOOLS_CHART_COLORS"] = ",".join(chart_colors)
            if logo:
                mcp_env["REPORT_TOOLS_LOGO_PATH"] = logo
            if self.run_id_template:
                mcp_env["REPORT_TOOLS_RUN_ID"] = self.run_id_template
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key,
                type="stdio",
                command=[sys.executable, "-m", _this_module_name()],
                env=mcp_env,
                live_env_passthrough=["DAGSTER_HOME", "DAGSTER_CLOUD_DEPLOYMENT_NAME", *(self.mcp_extra_env_vars or [])],
            )

        return dg.Definitions(resources=resources)

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""


# ── stdio MCP server entrypoint:  python -m <this module>  ──────────────────────────────────────────────────────
def build_mcp_server(tools: ReportTools):
    """MCP server (official `mcp` package) exposing exactly the allowed tools. Works on mcp 1.x and 2.x."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer (mcp.server.fastmcp now raises ModuleNotFoundError)
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp import FastMCP as _Server

    try:  # the SDK's own ToolError, not this module's -- see _mcp_call below for why that distinction matters.
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError  # mcp 2.x (confirmed live, 2.3.0)
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError  # mcp 1.x (stable FastMCP API, not live-verified here)

    mcp = _Server("report-tools")
    allowed = set(tools.tool_names())

    def _tool(fn):
        if fn.__name__ in allowed:
            mcp.tool()(fn)
        return fn

    def _mcp_call(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        """tools.call() never raises (see module docstring) -- a bad-arguments or render failure comes back as
        a plain {"error": ...} dict, which the MCP transport would otherwise hand back as a NORMAL
        (isError=False) tool result indistinguishable from success. Re-raising here lets the `mcp` package's
        own exception handling (both fastmcp 1.x and mcp.server.mcpserver 2.x catch any exception from a
        registered tool function and turn it into a real isError=True CallToolResult) make the failure visible
        to whatever's counting failed calls in the agent loop. MUST be the SDK's own ToolError (_SdkToolError),
        not this module's: the SDK's tool dispatch (mcp/server/mcpserver/tools/base.py `Tool.run`) only keeps a
        raised exception's own message when it recognizes the exception as ITS OWN ToolError/ResourceError --
        anything else (including a same-named ToolError class defined elsewhere, confirmed live) is treated as
        an unexpected crash and replaced with a generic 'Error executing tool <name>' before it reaches the
        client, which would throw away the whole reason the agent needs to read and act on."""
        result = tools.call(name, args)
        if isinstance(result, dict) and "error" in result:
            raise _SdkToolError(result["error"])
        return result

    @_tool
    def make_chart(
        kind: str = "auto", title: str = "", subtitle: Optional[str] = None, x_label: Optional[str] = None,
        y_label: Optional[str] = None, unit: Optional[str] = None, series: Optional[list] = None,
        labels: Optional[list] = None, values: Optional[list] = None, timestamps: Optional[list] = None,
        bucket: Optional[str] = None, group_by: Optional[list] = None,
        records: Optional[list] = None, time_field: Optional[str] = None, group_field: Optional[str] = None,
        colors: Optional[list] = None,
    ) -> dict:
        """Use this when the person asks for a chart, graph, or to visualize data. Pass exactly ONE data shape:
        `series` (a list of {name, x, y} -- for line/bar/area/scatter), `labels` + `values` (one ranked/
        categorical series -- also the shape for a pie), `timestamps` (+ `bucket`: 'hour'|'day'|'week',
        optional `group_by`) to have this tool bucket and zero-fill raw event timestamps itself, or -- the
        easiest shape when the data came from another tool call, e.g. list_recent_runs -- `records` (that
        tool's own list of objects, unmodified) + `time_field` (the key in each record holding its timestamp,
        e.g. 'created_at') and optional `group_field` (e.g. 'status') instead of copying those two columns out
        into separate `timestamps`/`group_by` lists by hand. kind='auto' (default) picks a line for a time
        series, a sorted horizontal bar for ranked categories, and a stacked bar for more than one series/
        group. Other kinds: 'bar_grouped' (bars side by side, to compare series) and 'heatmap' (one row per
        series, one column per x). For big numbers, progress, a funnel, a waterfall or a timeline use make_infographic. Charts already come in the company's colors; pass `colors` (codes such as ['#16a34a']) only when the
        person asks for a color. `unit` '$' or '%' is written at every number. Returns {file_id, name, media_type, bytes, kind_used} (and 'warnings' if a request had to be
        adjusted, e.g. a pie with too many slices)."""
        return _mcp_call("make_chart", dict(
            kind=kind, title=title, subtitle=subtitle, x_label=x_label, y_label=y_label, unit=unit, series=series,
            labels=labels, values=values, timestamps=timestamps, bucket=bucket, group_by=group_by,
            records=records, time_field=time_field, group_field=group_field, colors=colors,
        ))

    @_tool
    def make_infographic(kind: str = "tiles", items: Optional[list] = None, title: str = "", subtitle: Optional[str] = None,
                         unit: Optional[str] = None) -> dict:
        """Use this for a picture that says something at a glance, when a plain chart would say less. `kind` and its `items`:
        'tiles' = big numbers side by side, [{label, value, change, good, note, trend}] (`change` is a percentage such as
        12.5; good='down' when falling is good news, as with costs; `trend` is a short list of numbers for a small line);
        'progress' = how far along, [{label, value, target}]; 'funnel' = how many are left after each step, [{label,
        value}] in order; 'waterfall' = how one number became another, [{label, value}] with ups and downs, and total: true
        on an item that is a sum (the first item is the start); 'timeline' = what happens when, [{label, start, end,
        group}] with dates (no end = a single moment). `unit` such as '$' or '%' is written at every number; an item can
        have its own. The returned file_id works as chart_file_id in make_pdf, make_docx and make_pptx. Returns {file_id,
        name, media_type, bytes, kind_used}."""
        return _mcp_call("make_infographic", dict(kind=kind, items=items, title=title, subtitle=subtitle, unit=unit))

    @_tool
    def make_pdf(title: str = "Report", subtitle: Optional[str] = None, footer: Optional[str] = None, sections: Optional[list] = None) -> dict:
        """Use this when the person asks for a PDF or a document. `sections` is a list of {heading, text,
        bullets, table: {columns, rows}, chart_file_id} -- pass a chart_file_id returned by an earlier
        make_chart call IN THIS SAME RUN to embed that chart. Returns {file_id, name, media_type, bytes, pages}."""
        return _mcp_call("make_pdf", dict(title=title, subtitle=subtitle, footer=footer, sections=sections))

    @_tool
    def make_docx(title: str = "Report", subtitle: Optional[str] = None, footer: Optional[str] = None, sections: Optional[list] = None) -> dict:
        """Use this when the person asks for a Word document. Same `sections` shape as make_pdf. Returns
        {file_id, name, media_type, bytes}."""
        return _mcp_call("make_docx", dict(title=title, subtitle=subtitle, footer=footer, sections=sections))

    @_tool
    def make_xlsx(sheets: Optional[list] = None) -> dict:
        """Use this when the person asks for a spreadsheet or Excel file. `sheets` is a list of {name, columns,
        rows}. Returns {file_id, name, media_type, bytes}."""
        return _mcp_call("make_xlsx", dict(sheets=sheets))

    @_tool
    def make_pptx(title: Optional[str] = None, subtitle: Optional[str] = None, slides: Optional[list] = None,
                  template: Optional[str] = None) -> dict:
        """Use this when the person asks for a presentation, slide deck, slides or a PowerPoint. `title` and
        `subtitle` make the opening title slide (omit title to skip it). `slides` is a list of {title, layout,
        text, bullets, table: {columns, rows}, chart_file_id, notes}: `bullets` items may be strings or
        {text, level} for nested points; pass a chart_file_id from an earlier make_chart call IN THIS SAME RUN to
        place that chart; `notes` become speaker notes. `layout` is optional: title, content, two_content,
        section, title_only, blank, or a layout name from the company template (it is picked automatically from
        what the slide holds). Keep to about 6 bullets per slide and one table or chart per slide. `template`
        picks one of the configured company templates by name; omit it for the default. Returns {file_id, name,
        media_type, bytes, slides, template}."""
        return _mcp_call("make_pptx", dict(title=title, subtitle=subtitle, slides=slides, template=template))

    return mcp


def main(argv: Optional[List[str]] = None) -> None:
    """Env: REPORT_TOOLS_FILES_DIR (required), REPORT_TOOLS_ALLOW (csv), _MAX_FILE_BYTES, _MAX_FILES_PER_RUN,
    _RETENTION_HOURS, _PPTX_TEMPLATES (JSON {name: path}), _KEEP_TEMPLATE_SLIDES, _ACCENT_COLOR, _CHART_COLORS (csv), _LOGO_PATH, _RUN_ID (stamped per run by the calling agent's {run_id} substitution)."""
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel
    files_dir = os.environ.get("REPORT_TOOLS_FILES_DIR")
    if not files_dir:
        raise SystemExit("REPORT_TOOLS_FILES_DIR must be set")
    allow_env = os.environ.get("REPORT_TOOLS_ALLOW")
    allow = [t.strip() for t in allow_env.split(",") if t.strip()] if allow_env else None

    tools = ReportTools(
        files_dir,
        run_id=os.environ.get("REPORT_TOOLS_RUN_ID"),
        allow=allow,
        max_file_bytes=int(os.environ.get("REPORT_TOOLS_MAX_FILE_BYTES", "5000000")),
        max_files_per_run=int(os.environ.get("REPORT_TOOLS_MAX_FILES_PER_RUN", "20")),
        file_retention_hours=float(os.environ.get("REPORT_TOOLS_RETENTION_HOURS", "24")),
        pptx_templates=json.loads(os.environ.get("REPORT_TOOLS_PPTX_TEMPLATES") or "{}"),
        keep_template_slides=os.environ.get("REPORT_TOOLS_KEEP_TEMPLATE_SLIDES") == "1",
        accent_color=os.environ.get("REPORT_TOOLS_ACCENT_COLOR") or DEFAULT_ACCENT,
        chart_colors=[x for x in (os.environ.get("REPORT_TOOLS_CHART_COLORS") or "").split(",") if x.strip()],
        logo_path=os.environ.get("REPORT_TOOLS_LOGO_PATH"),
    )
    build_mcp_server(tools).run(transport="stdio")


if __name__ == "__main__":
    main()
