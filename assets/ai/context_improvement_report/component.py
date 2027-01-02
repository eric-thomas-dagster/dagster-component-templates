"""ContextImprovementReportComponent -- prove what the context-receipt loop made better (or worse).

Reads receipts and outcomes from a registered ``context_receipt_store`` resource (SQLite, Postgres / MySQL / Snowflake /
Databricks / DuckDB through ``backend: sql``, or BigQuery -- whatever that resource is configured with), compares the last
``window_days`` with the ``window_days`` before them, and reports:

  * per knowledge source / document / chunk: answers that used it, positive / negative outcome rates, the change against
    the previous window, a trend label (improved / worsened / unchanged / new / no_longer_used / insufficient_data), how
    often the gateway withheld it, and its quarantine status -> the asset value (one DataFrame);
  * cost per answer and per positive answer by model, model version and prompt version (receipts do not record cost:
    see ``cost_asset_key`` / ``model_cost_per_answer_usd``) -> ``cost_by_model`` metadata table;
  * the overall answer-quality trend by day or week -> ``quality_trend`` metadata table;
  * an A/B summary per arm with the significance test of ``ab_test_analysis`` (inlined verbatim, drift-tested) when the
    receipts carry an arm (rag_pipeline's shadow split, a receipt column, or ab_treatments' hash assignment)
    -> ``ab_summary`` metadata table;
  * headline numbers and a ``markdown_summary`` as metadata, and optionally a one-row summary asset
    (``summary_asset_name``) shaped for static_site (blog row: title / date / summary / body) and slack_message_send.

Only identifiers, versions, counts and outcome values are read: receipts never contain query or answer text.
"""
import json
import math
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Mapping, Tuple  # Any, Dict, List, Optional come with the field-shape block below

import dagster as dg
from pydantic import Field  # model_validator comes with the field-shape block below

LEVELS = ("source", "document", "chunk")
# trend metric -> +1 when a higher value is better, -1 when lower is better
TREND_METRICS = {"positive_rate": 1, "mean_outcome": 1, "negative_rate": -1}
# context_receipts columns a report may group or split by (identifiers only)
RECEIPT_COLUMNS = ("context_name", "context_version", "policy_version", "caller_id", "purpose", "dagster_asset_key",
                   "dagster_partition_key", "dagster_run_id", "trace_id", "mcp_session_id")
ARM_SOURCES = ("shadow", "column", "hash")
# ab_test_analysis's control detection, plus rag_pipeline's live arm
CONTROL_CANDIDATES = ("control", "Control", "CONTROL", "A", "baseline", "Baseline", "live")
# context_engineering_pipeline chunk ids are f"{id_prefix}{source_id}_{n or content digest}": dropping the last "_..." segment
# leaves the document (source_id), whatever underscores the source id itself contains.
DEFAULT_DOCUMENT_ID_REGEX = r"^(?P<document>.+)_[^_]+$"
UNKNOWN = "(unknown)"
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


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
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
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


# BEGIN receipt-outcome-fold (copied verbatim from resources/context_receipt_store/component.py -- drift-tested in tests/test_drift.py)
def _fold_outcome_event(payload: Mapping[str, Any], rid: str, et: str, outcomes: dict, pending: dict) -> None:
    """Shared one-event step behind every fold that tracks per-``outcome_ref`` effective values (``outcomes``) and
    the ones still awaiting approval (``pending``), both ``{receipt_id: {key: value}}``. A pending outcome (recorded
    via ``record_outcome(..., pending=True)``) sits in ``pending`` until an ``outcome_approval`` event for the same
    ``outcome_ref`` moves it into ``outcomes``; an ``outcome_retraction`` event removes it from both, from either
    state. Anonymous outcomes (no ``outcome_ref``) can never be pending/retracted -- they always land in ``outcomes``,
    unchanged from before this existed."""
    if et == "outcome":
        ref = payload.get("outcome_ref")
        key = ref or f"anon-{len(outcomes.get(rid, {})) + len(pending.get(rid, {}))}"
        if ref and payload.get("pending"):
            pending.setdefault(rid, {})[key] = payload["value"]
            outcomes.get(rid, {}).pop(key, None)
        else:
            outcomes.setdefault(rid, {})[key] = payload["value"]
            pending.get(rid, {}).pop(key, None)
    elif et == "outcome_approval":
        ref = payload.get("outcome_ref")
        if ref and ref in pending.get(rid, {}):
            outcomes.setdefault(rid, {})[ref] = pending[rid].pop(ref)
    elif et == "outcome_retraction":
        ref = payload.get("outcome_ref")
        if ref:
            outcomes.get(rid, {}).pop(ref, None)
            pending.get(rid, {}).pop(ref, None)
# END receipt-outcome-fold


# BEGIN ab-proportion-test (canonical here; inlined verbatim by assets/ai/context_improvement_report -- drift-tested there)
def ab_proportion_test(control_n, control_conversions, treatment_n, treatment_conversions, *, confidence_level=0.95,
                       min_sample_size=1000, min_detectable_effect=0.05, runtime_valid=True,
                       control_variant="control", treatment_variant="treatment"):
    """Two-proportion z-test of a treatment against its control, plus lift, a CI for the treatment rate and a recommendation.

    Rates, lift and CI bounds are raw (rates as fractions, lift in percent); callers round for display. The p-value is
    two-sided. Both arms need at least one observation."""
    import math

    import numpy as np  # noqa: F811 -- local on purpose: this block is inlined into components that do not import numpy

    control_rate = control_conversions / control_n if control_n > 0 else 0
    treatment_rate = treatment_conversions / treatment_n if treatment_n > 0 else 0
    sample_size_valid = (control_n >= min_sample_size) and (treatment_n >= min_sample_size)

    # Calculate statistical significance (Z-test for proportions)
    pooled_rate = (control_conversions + treatment_conversions) / (control_n + treatment_n)
    se_pooled = np.sqrt(pooled_rate * (1 - pooled_rate) * (1/control_n + 1/treatment_n))
    # Two-tailed test; for 95% confidence, critical z = 1.96
    critical_z = 1.96 if confidence_level == 0.95 else (
        2.576 if confidence_level == 0.99 else 1.645  # 90%
    )

    if se_pooled > 0:
        z_score = (treatment_rate - control_rate) / se_pooled
        is_significant = abs(z_score) >= critical_z
        p_value = math.erfc(abs(z_score) / math.sqrt(2))
    else:
        z_score = 0
        p_value = 1.0
        is_significant = False

    # Calculate lift
    if control_rate > 0:
        lift_pct = ((treatment_rate - control_rate) / control_rate * 100)
    else:
        lift_pct = 0

    # Confidence interval for treatment rate
    se_treatment = np.sqrt(treatment_rate * (1 - treatment_rate) / treatment_n) if treatment_n > 0 else 0
    ci_margin = critical_z * se_treatment
    ci_lower = max(0, treatment_rate - ci_margin)
    ci_upper = min(1, treatment_rate + ci_margin)

    # Determine recommendation
    if not sample_size_valid:
        recommendation = "Continue (insufficient sample size)"
        winner = None
    elif not runtime_valid:
        recommendation = "Continue (insufficient runtime)"
        winner = None
    elif is_significant:
        if lift_pct >= min_detectable_effect * 100:
            recommendation = "Implement treatment (statistically significant improvement)"
            winner = treatment_variant
        elif lift_pct <= -min_detectable_effect * 100:
            recommendation = "Keep control (statistically significant decline)"
            winner = control_variant
        else:
            recommendation = "No practical difference (below MDE)"
            winner = None
    else:
        recommendation = "No significant difference (continue or stop)"
        winner = None

    return {
        "control_rate": control_rate, "treatment_rate": treatment_rate, "sample_size_valid": sample_size_valid,
        "z_score": z_score, "p_value": p_value, "is_significant": is_significant, "lift_pct": lift_pct,
        "ci_lower": ci_lower, "ci_upper": ci_upper, "recommendation": recommendation, "winner": winner,
    }
# END ab-proportion-test


def ab_assign_variant(uid: Any, experiment_id: str, variants: List[str], weights: Optional[List[float]] = None) -> str:
    """ab_treatments' assignment for one user id: md5("<experiment_id>:<uid>") mapped onto the cumulative weights.
    Same function as ABTreatmentsComponent's (behavior-tested against it), so receipts land in the arm the user was served."""
    import hashlib

    n = len(variants)
    weights = weights or [1.0 / n] * n
    cum = []
    s = 0.0
    for w in weights:
        s += w
        cum.append(s)
    h = int(hashlib.md5(f"{experiment_id}:{uid}".encode()).hexdigest(), 16) / (1 << 128)
    for v, c in zip(variants, cum):
        if h <= c:
            return v
    return variants[-1]


# ── helpers ─────────────────────────────────────────────────────────────────────────────────────────────────────────


def _to_dt(value: Any) -> Optional[datetime]:
    """ISO string / datetime -> aware UTC datetime (naive values are UTC, as the store writes them)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text.replace(" ", "T", 1) if "T" not in text and " " in text else text)
        except ValueError:
            return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _rate(num: float, den: float) -> float:
    return num / den if den else float("nan")


def _nan(x: Any) -> bool:
    return x is None or (isinstance(x, float) and math.isnan(x))


def _round(x: Any, digits: int = 4) -> Any:
    return x if _nan(x) or not isinstance(x, (int, float)) else round(float(x), digits)


def _md_cell(v: Any) -> str:
    if _nan(v):
        return ""
    if isinstance(v, float):
        return f"{v:.4g}"
    return str(v).replace("|", "\\|").replace("\n", " ")


def md_table(df: Any, max_rows: int = 25) -> str:
    """A GitHub-flavored markdown table (no tabulate dependency)."""
    if df is None or len(df) == 0:
        return "_no rows_"
    cols = [str(c) for c in df.columns]
    lines = ["| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    for _, row in df.head(max_rows).iterrows():
        lines.append("| " + " | ".join(_md_cell(row[c]) for c in df.columns) + " |")
    if len(df) > max_rows:
        lines.append(f"\n_{len(df) - max_rows} more rows not shown_")
    return "\n".join(lines)


def _pct(x: Any) -> str:
    return "n/a" if _nan(x) else f"{100 * x:.1f}%"


def _pts(x: Any) -> str:
    return "n/a" if _nan(x) else f"{100 * x:+.1f} pts"


def _usd(x: Any) -> str:
    return "n/a" if _nan(x) else f"${x:.4f}"


def _is_time_cursor_store(store: Any) -> bool:
    """The SQL and BigQuery stores page read_since by microsecond timestamps (the SQLite store by rowid)."""
    return any(c.__name__ in ("SqlContextReceiptStore", "BigQueryContextReceiptStore") for c in type(store).__mro__)


def read_receipts(store: Any, since: datetime, *, batch_size: int = 5000) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Every receipt and event through the store's public ``read_since`` tail (same call on every backend).

    SQL / BigQuery stores start at ``since`` (their cursors are timestamps); the SQLite store's cursors are row positions, so
    it is read from the start and filtered in Python. Returns (receipts with their items/excluded, events)."""
    flush = getattr(store, "flush", None)
    if callable(flush):
        flush()  # async SQL/BigQuery stores: see this process's own queued writes
    rc = ec = 0
    if _is_time_cursor_store(store):
        rc = ec = max(0, (since - _EPOCH) // timedelta(microseconds=1) - 1)
    receipts: Dict[str, Dict[str, Any]] = {}
    events: Dict[str, Dict[str, Any]] = {}
    while True:
        page = store.read_since(rc, ec, limit=int(batch_size))
        if "events" not in page:
            raise RuntimeError("the receipt store's read_since() returned no 'events'; this report needs a context_receipt_store "
                               "version whose read_since includes every event")
        for r in page.get("receipts") or []:
            receipts[r["receipt_id"]] = r
        for e in page["events"]:
            events[e["event_id"]] = e
        nrc, nec = page.get("receipt_cursor", rc), page.get("event_cursor", ec)
        if nrc == rc and nec == ec:
            break
        rc, ec = nrc, nec
    return list(receipts.values()), list(events.values())


# ── the report (pure: receipts + events in, DataFrames out) ──────────────────────────────────────────────────────────


def _classify(outcome: Optional[float], positive_above: float, negative_below: float) -> Tuple[int, int]:
    if outcome is None:
        return 0, 0
    return int(outcome > positive_above), int(outcome < negative_below)


def _new_acc() -> Dict[str, Any]:
    return {"answers": 0, "rated": 0, "positive": 0, "negative": 0, "outcome_sum": 0.0, "cited": 0}


def _add(acc: Dict[str, Any], r: Dict[str, Any], cited: bool = False) -> None:
    acc["answers"] += 1
    if r["outcome"] is not None:
        acc["rated"] += 1
        acc["positive"] += r["positive"]
        acc["negative"] += r["negative"]
        acc["outcome_sum"] += r["outcome"]
    acc["cited"] += int(cited)


def _metrics(acc: Optional[Dict[str, Any]], prefix: str = "") -> Dict[str, Any]:
    acc = acc or _new_acc()
    return {
        f"{prefix}answers": acc["answers"], f"{prefix}rated": acc["rated"],
        f"{prefix}positive": acc["positive"], f"{prefix}negative": acc["negative"],
        f"{prefix}positive_rate": _round(_rate(acc["positive"], acc["rated"])),
        f"{prefix}negative_rate": _round(_rate(acc["negative"], acc["rated"])),
        f"{prefix}mean_outcome": _round(_rate(acc["outcome_sum"], acc["rated"])),
    }


def _trend(cur: Dict[str, Any], prev: Dict[str, Any], metric: str, min_rated: int, min_change: float) -> str:
    if prev["answers"] == 0 and cur["answers"] > 0:
        return "new"
    if cur["answers"] == 0 and prev["answers"] > 0:
        return "no_longer_used"
    if cur["rated"] < min_rated or prev["rated"] < min_rated:
        return "insufficient_data"
    cur_m, prev_m = _metrics(cur)[metric], _metrics(prev)[metric]
    if _nan(cur_m) or _nan(prev_m):
        return "insufficient_data"
    delta = (cur_m - prev_m) * TREND_METRICS[metric]
    if delta >= min_change - 1e-12:
        return "improved"
    if delta <= -min_change + 1e-12:
        return "worsened"
    return "unchanged"


def _period(dt: datetime, grain: str) -> str:
    d = dt.date()
    if grain == "week":
        d = d - timedelta(days=d.weekday())
    return d.isoformat()


def compute_report(
    receipts: List[Dict[str, Any]],
    events: List[Dict[str, Any]],
    *,
    as_of: datetime,
    window_days: float = 7.0,
    levels: Tuple[str, ...] = LEVELS,
    document_id_regex: str = DEFAULT_DOCUMENT_ID_REGEX,
    positive_above: float = 0.0,
    negative_below: float = 0.0,
    trend_metric: str = "positive_rate",
    min_rated: int = 5,
    min_change: float = 0.05,
    trend_grain: str = "day",
    prompt_version_column: str = "policy_version",
    cost_by_receipt: Optional[Dict[str, Dict[str, float]]] = None,
    model_cost_per_answer_usd: Optional[Dict[str, float]] = None,
    quarantined_ids: Tuple[str, ...] = (),
    quarantine_mean_outcome_below: float = -0.3,
    quarantine_min_retrievals: int = 5,
    quarantine_min_outcomes: int = 3,
    ab: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build every table of the report. ``receipts`` / ``events`` are rows as ``read_since`` returns them.

    A receipt is one answer, placed in a window by its ``created_at``; its effective outcome folds every outcome event up to
    ``as_of`` exactly as the store does (a later outcome with the same outcome_ref supersedes, pending ones wait for approval,
    retracted ones drop out) and is the mean over its outcome refs."""
    import pandas as pd

    as_of = as_of.astimezone(timezone.utc)
    cur_start = as_of - timedelta(days=float(window_days))
    prev_start = cur_start - timedelta(days=float(window_days))
    doc_re = re.compile(document_id_regex) if document_id_regex else None
    cost_by_receipt = cost_by_receipt or {}
    model_costs = model_cost_per_answer_usd or {}
    quarantined = set(quarantined_ids or ())

    # 1. receipts in the two windows
    rec: Dict[str, Dict[str, Any]] = {}
    for r in receipts:
        created = _to_dt(r.get("created_at"))
        if created is None or not (prev_start <= created < as_of):
            continue
        rec[r["receipt_id"]] = {"row": r, "created": created, "window": "current" if created >= cur_start else "previous"}

    # 2. fold events up to as_of, in time order
    ordered = []
    for pos, e in enumerate(events):
        if e.get("receipt_id") not in rec:
            continue
        at = _to_dt(e.get("occurred_at"))
        if at is None or at > as_of:
            continue
        ordered.append((at, pos, e))
    ordered.sort(key=lambda t: (t[0], t[1]))
    outcomes: Dict[str, Dict[str, float]] = {}
    pending: Dict[str, Dict[str, float]] = {}
    evidence: Dict[str, List[Optional[set]]] = {}
    outputs: Dict[str, Dict[str, Any]] = {}
    for _, _, e in ordered:
        rid, et = e["receipt_id"], e["event_type"]
        payload = json.loads(e["payload_json"]) if isinstance(e.get("payload_json"), str) else (e.get("payload") or {})
        if et in ("outcome", "outcome_approval", "outcome_retraction"):
            _fold_outcome_event(payload, rid, et, outcomes, pending)
        elif et == "evidence" and payload.get("level") in ("cited", "verified", "counterfactual_tested"):
            scoped = (payload.get("details") or {}).get("item_ids")
            evidence.setdefault(rid, []).append(set(scoped) if isinstance(scoped, list) else None)
        elif et == "output_attached":
            outputs[rid] = payload  # the latest output wins

    for rid, info in rec.items():
        values = outcomes.get(rid)
        info["outcome"] = (sum(values.values()) / len(values)) if values else None
        info["positive"], info["negative"] = _classify(info["outcome"], positive_above, negative_below)
        out = outputs.get(rid) or {}
        info["model"] = out.get("model") or UNKNOWN
        info["model_version"] = out.get("model_version") or ""
        pv = info["row"].get(prompt_version_column) if prompt_version_column != "model" else info["model"]
        info["prompt_version"] = pv if pv not in (None, "") else UNKNOWN
        c = cost_by_receipt.get(rid)
        if c is not None and not _nan(c.get("cost_usd")):
            info["cost"], info["cost_estimated"] = float(c["cost_usd"]), False
        elif info["model"] in model_costs or "*" in model_costs:
            info["cost"], info["cost_estimated"] = float(model_costs.get(info["model"], model_costs.get("*"))), True
        else:
            info["cost"], info["cost_estimated"] = None, False
        info["tokens"] = c.get("tokens") if c is not None and not _nan(c.get("tokens")) else None

    # 3. per source / document / chunk
    def doc_of(item_id: str) -> str:
        if doc_re is not None:
            m = doc_re.match(item_id)
            if m:
                return m.groupdict().get("document") or m.group(1)
        return item_id

    acc: Dict[Tuple[str, str, str, str], Dict[str, Dict[str, Any]]] = {}
    excl: Dict[Tuple[str, str, str, str], Dict[str, int]] = {}
    chunk_doc: Dict[str, Tuple[str, str]] = {}

    def keys_for(item: Dict[str, Any]) -> List[Tuple[str, str, str, str]]:
        src = item.get("source_asset_key") or UNKNOWN
        iid = str(item["item_id"])
        doc = doc_of(iid)
        chunk_doc.setdefault(iid, (src, doc))
        out = []
        if "source" in levels:
            out.append(("source", src, "", ""))
        if "document" in levels:
            out.append(("document", src, doc, ""))
        if "chunk" in levels:
            out.append(("chunk", src, doc, iid))
        return out

    for rid, info in rec.items():
        scopes = evidence.get(rid, [])
        # one answer counts once per source / document even when it used several of its chunks (cited if any of them was)
        per_key: Dict[Tuple[str, str, str, str], bool] = {}
        for item in info["row"].get("items") or []:
            iid = str(item["item_id"])
            cited = any(s is None or iid in s for s in scopes)
            for key in keys_for(item):
                per_key[key] = per_key.get(key, False) or cited
        for key, cited in per_key.items():
            _add(acc.setdefault(key, {"current": _new_acc(), "previous": _new_acc()})[info["window"]], info, cited)
        if info["window"] == "current":
            for item in info["row"].get("excluded") or []:
                for key in keys_for(item):
                    reasons = excl.setdefault(key, {})
                    reasons[item.get("reason") or UNKNOWN] = reasons.get(item.get("reason") or UNKNOWN, 0) + 1

    def chunk_status(key: Tuple[str, str, str, str]) -> str:
        if key[3] in quarantined:
            return "quarantined"
        cur = acc.get(key, {}).get("current") or _new_acc()
        if cur["answers"] >= quarantine_min_retrievals and cur["rated"] >= quarantine_min_outcomes \
                and _rate(cur["outcome_sum"], cur["rated"]) <= quarantine_mean_outcome_below:
            return "at_risk"
        return "ok"

    all_keys = set(acc) | set(excl)
    statuses = {k: chunk_status(k) for k in all_keys if k[0] == "chunk"}
    # quarantined chunks named by the knowledge asset but not served in either window still count toward their document/source
    for iid in quarantined:
        if not any(k[3] == iid for k in statuses):
            src, doc = chunk_doc.get(iid, (None, None))
            if src is not None:
                statuses[("chunk", src, doc, iid)] = "quarantined"

    rows = []
    for key in sorted(all_keys, key=lambda k: (LEVELS.index(k[0]), k[1], k[2], k[3])):
        level, src, doc, iid = key
        slots = acc.get(key) or {"current": _new_acc(), "previous": _new_acc()}
        cur, prev = slots["current"], slots["previous"]
        mc, mp = _metrics(cur), _metrics(prev, "prev_")
        if level == "chunk":
            q = int(statuses.get(key) == "quarantined")
            r = int(statuses.get(key) == "at_risk")
            status = statuses.get(key, "ok")
        else:
            members = [s for k, s in statuses.items() if k[1] == src and (level == "source" or k[2] == doc)]
            q, r = members.count("quarantined"), members.count("at_risk")
            status = "contains_quarantined" if q else ("contains_at_risk" if r else "ok")
        reasons = excl.get(key, {})
        rows.append({
            "level": level, "source_asset_key": src, "document_id": doc or None, "item_id": iid or None,
            **mc, "cited": cur["cited"], **mp,
            "answers_change": mc["answers"] - mp["prev_answers"],
            "positive_rate_change": _round(mc["positive_rate"] - mp["prev_positive_rate"]),
            "negative_rate_change": _round(mc["negative_rate"] - mp["prev_negative_rate"]),
            "mean_outcome_change": _round(mc["mean_outcome"] - mp["prev_mean_outcome"]),
            "trend": _trend(cur, prev, trend_metric, min_rated, min_change),
            "excluded": sum(reasons.values()),
            "exclusion_reasons": json.dumps(dict(sorted(reasons.items()))) if reasons else None,
            "status": status, "quarantined_chunks": q, "at_risk_chunks": r,
        })
    improvement = pd.DataFrame(rows, columns=[
        "level", "source_asset_key", "document_id", "item_id", "answers", "rated", "positive", "negative", "positive_rate",
        "negative_rate", "mean_outcome", "cited", "prev_answers", "prev_rated", "prev_positive", "prev_negative",
        "prev_positive_rate", "prev_negative_rate", "prev_mean_outcome", "answers_change", "positive_rate_change",
        "negative_rate_change", "mean_outcome_change", "trend", "excluded", "exclusion_reasons", "status",
        "quarantined_chunks", "at_risk_chunks"])

    # 4. cost by model / model version / prompt version
    def cost_acc(infos: List[Dict[str, Any]]) -> Dict[str, Any]:
        a = _new_acc()
        a.update({"with_cost": 0, "estimated": 0, "cost": 0.0, "tokens": 0.0, "with_tokens": 0})
        for i in infos:
            _add(a, i)
            if i["cost"] is not None:
                a["with_cost"] += 1
                a["estimated"] += int(i["cost_estimated"])
                a["cost"] += i["cost"]
            if i["tokens"] is not None:
                a["with_tokens"] += 1
                a["tokens"] += float(i["tokens"])
        return a

    def cost_row(a: Dict[str, Any], prev: Dict[str, Any]) -> Dict[str, Any]:
        cpa = _rate(a["cost"], a["with_cost"]) if a["with_cost"] else float("nan")
        prev_cpa = _rate(prev["cost"], prev["with_cost"]) if prev["with_cost"] else float("nan")
        return {
            **_metrics(a), "answers_with_cost": a["with_cost"], "cost_estimated_answers": a["estimated"],
            "cost_coverage": _round(_rate(a["with_cost"], a["answers"])),
            "total_cost_usd": _round(a["cost"], 6) if a["with_cost"] else float("nan"),
            "cost_per_answer_usd": _round(cpa, 6),
            "cost_per_positive_answer_usd": _round(_rate(a["cost"], a["positive"]), 6) if a["with_cost"] and a["positive"] else float("nan"),
            "tokens_total": a["tokens"] if a["with_tokens"] else float("nan"),
            "tokens_per_answer": _round(_rate(a["tokens"], a["with_tokens"]), 1) if a["with_tokens"] else float("nan"),
            "prev_answers": prev["answers"], "prev_positive_rate": _metrics(prev)["positive_rate"],
            "prev_cost_per_answer_usd": _round(prev_cpa, 6),
            "cost_per_answer_change_usd": _round(cpa - prev_cpa, 6),
        }

    groups: Dict[Tuple[str, str, str], Dict[str, List[Dict[str, Any]]]] = {}
    for info in rec.values():
        groups.setdefault((info["model"], info["model_version"], info["prompt_version"]), {"current": [], "previous": []})[info["window"]].append(info)
    cost_rows = []
    for (model, mv, pv), g in sorted(groups.items()):
        cost_rows.append({"model": model, "model_version": mv, "prompt_version": pv, **cost_row(cost_acc(g["current"]), cost_acc(g["previous"]))})
    cur_all = cost_acc([i for i in rec.values() if i["window"] == "current"])
    prev_all = cost_acc([i for i in rec.values() if i["window"] == "previous"])
    total = {"model": "ALL", "model_version": "", "prompt_version": "", **cost_row(cur_all, prev_all)}
    cost_df = pd.DataFrame(cost_rows + [total])

    # 5. quality trend
    buckets: Dict[str, Dict[str, Any]] = {}
    for info in rec.values():
        p = _period(info["created"], trend_grain)
        slot = buckets.setdefault(p, {**_new_acc(), "window": set()})
        slot["window"].add(info["window"])
        _add(slot, info)
    trend_rows = [{"period": p, "window": "/".join(sorted(b["window"])), **_metrics(b)} for p, b in sorted(buckets.items())]
    trend_df = pd.DataFrame(trend_rows, columns=["period", "window", "answers", "rated", "positive", "negative", "positive_rate",
                                                 "negative_rate", "mean_outcome"])

    # 6. A/B summary (current window)
    ab_df, ab_info = None, {}
    if ab and ab.get("arm_source"):
        ab_df, ab_info = _ab_summary([i for i in rec.values() if i["window"] == "current"], ab)

    # 7. headline numbers
    mcur, mprev = _metrics(cur_all), _metrics(prev_all)
    totals = cost_df.iloc[-1]
    chunk_rows = improvement[improvement["level"] == "chunk"]
    summary: Dict[str, Any] = {
        "window_start": cur_start.isoformat(), "window_end": as_of.isoformat(), "previous_window_start": prev_start.isoformat(),
        "answers": mcur["answers"], "previous_answers": mprev["answers"],
        "rated_answers": mcur["rated"], "previous_rated_answers": mprev["rated"],
        "positive_rate": mcur["positive_rate"], "previous_positive_rate": mprev["positive_rate"],
        "positive_rate_change": _round(mcur["positive_rate"] - mprev["positive_rate"]),
        "negative_rate": mcur["negative_rate"], "previous_negative_rate": mprev["negative_rate"],
        "mean_outcome": mcur["mean_outcome"], "previous_mean_outcome": mprev["mean_outcome"],
        "mean_outcome_change": _round(mcur["mean_outcome"] - mprev["mean_outcome"]),
        "cost_per_answer_usd": totals["cost_per_answer_usd"], "previous_cost_per_answer_usd": totals["prev_cost_per_answer_usd"],
        "cost_per_positive_answer_usd": totals["cost_per_positive_answer_usd"], "cost_coverage": totals["cost_coverage"],
        "quarantined_chunks": int((chunk_rows["status"] == "quarantined").sum()) if len(chunk_rows) else 0,
        "at_risk_chunks": int((chunk_rows["status"] == "at_risk").sum()) if len(chunk_rows) else 0,
    }
    for level in levels:
        lv = improvement[improvement["level"] == level]
        summary[f"improved_{level}s"] = int((lv["trend"] == "improved").sum())
        summary[f"worsened_{level}s"] = int((lv["trend"] == "worsened").sum())
    summary.update(ab_info)
    summary = {k: (v.item() if hasattr(v, "item") else v) for k, v in summary.items()}   # numpy scalars -> python
    return {"improvement": improvement, "cost": cost_df, "trend": trend_df, "ab": ab_df, "summary": summary}


def _ab_arm(info: Dict[str, Any], ab: Dict[str, Any]) -> Optional[str]:
    row = info["row"]
    source = ab["arm_source"]
    if source == "shadow":
        purpose = row.get("purpose") or ""
        return purpose if str(purpose).startswith("shadow:") else "live"
    if source == "column":
        col = ab["arm_column"]
        value = info["model"] if col == "model" else (info["model_version"] if col == "model_version" else row.get(col))
        return None if value in (None, "", UNKNOWN) else str(value)
    uid = row.get(ab.get("user_column") or "caller_id")
    if uid in (None, ""):
        return None
    return ab_assign_variant(str(uid), ab["experiment_id"], list(ab["variants"]), ab.get("weights"))


def _ab_summary(infos: List[Dict[str, Any]], ab: Dict[str, Any]) -> Tuple[Any, Dict[str, Any]]:
    """Per arm: answers, rated, positive rate, mean outcome and cost; each treatment against the control with ab_test_analysis's
    test (a "conversion" is a rated answer with a positive outcome; unrated answers are not part of the test)."""
    import pandas as pd

    arms: Dict[str, List[Dict[str, Any]]] = {}
    for info in infos:
        arm = _ab_arm(info, ab)
        if arm is not None:
            arms.setdefault(arm, []).append(info)
    if not arms:
        return pd.DataFrame(), {"ab_arms": 0}
    control = ab.get("control_arm")
    if not control or control not in arms:
        control = next((c for c in CONTROL_CANDIDATES if c in arms), None) or sorted(arms)[0]
    rows, verdicts = [], []
    c_acc = _new_acc()
    for i in arms[control]:
        _add(c_acc, i)
    for arm in [control] + sorted(a for a in arms if a != control):
        a = _new_acc()
        for i in arms[arm]:
            _add(a, i)
        costs = [i["cost"] for i in arms[arm] if i["cost"] is not None]
        row = {"arm": arm, "role": "control" if arm == control else "treatment", **_metrics(a),
               "cost_per_answer_usd": _round(sum(costs) / len(costs), 6) if costs else float("nan"),
               "lift_pct": float("nan"), "z_score": float("nan"), "p_value": float("nan"), "is_significant": None,
               "ci_lower": float("nan"), "ci_upper": float("nan"), "sample_size_valid": None, "recommendation": None, "winner": None}
        if arm != control:
            if a["rated"] and c_acc["rated"]:
                t = ab_proportion_test(
                    c_acc["rated"], c_acc["positive"], a["rated"], a["positive"],
                    confidence_level=ab.get("confidence_level", 0.95), min_sample_size=ab.get("minimum_sample_size", 100),
                    min_detectable_effect=ab.get("minimum_detectable_effect", 0.05), control_variant=control, treatment_variant=arm)
                row.update({
                    "lift_pct": round(float(t["lift_pct"]), 2), "z_score": round(float(t["z_score"]), 3),
                    "p_value": round(float(t["p_value"]), 4), "is_significant": bool(t["is_significant"]),
                    "ci_lower": round(float(t["ci_lower"]), 4), "ci_upper": round(float(t["ci_upper"]), 4),
                    "sample_size_valid": bool(t["sample_size_valid"]), "recommendation": t["recommendation"], "winner": t["winner"],
                })
            else:
                row["recommendation"] = "Continue (no rated answers in an arm)"
            verdicts.append(row)
        rows.append(row)
    info: Dict[str, Any] = {"ab_arms": len(arms), "ab_control_arm": control}
    if verdicts:
        best = min(verdicts, key=lambda r: (1.0 if _nan(r["p_value"]) else r["p_value"]))
        info.update({"ab_treatment_arm": best["arm"], "ab_lift_pct": best["lift_pct"], "ab_p_value": best["p_value"],
                     "ab_is_significant": bool(best["is_significant"]), "ab_recommendation": best["recommendation"] or "",
                     "ab_winner": best["winner"] or ""})
    return pd.DataFrame(rows), info


def markdown_summary(report: Dict[str, Any], *, highlight_level: str = "document", top_n: int = 5) -> Tuple[str, str]:
    """(title, body) in light markdown -- headings, bold and bullet lists only, which both static_site post bodies and Slack
    render (no tables)."""
    s = report["summary"]
    start, end = s["window_start"][:10], s["window_end"][:10]
    title = f"Context improvement report: {start} to {end}"
    lines = [f"**Answer quality.** {s['answers']} answers ({s['rated_answers']} rated), positive rate {_pct(s['positive_rate'])} "
             f"(previous {_pct(s['previous_positive_rate'])}, {_pts(s['positive_rate_change'])}), mean outcome "
             f"{'n/a' if _nan(s['mean_outcome']) else format(s['mean_outcome'], '.2f')} "
             f"(previous {'n/a' if _nan(s['previous_mean_outcome']) else format(s['previous_mean_outcome'], '.2f')})."]
    if _nan(s["cost_per_answer_usd"]):
        lines.append("**Cost.** Not recorded (receipts carry no cost; set cost_asset_key or model_cost_per_answer_usd).")
    else:
        lines.append(f"**Cost.** {_usd(s['cost_per_answer_usd'])} per answer (previous {_usd(s['previous_cost_per_answer_usd'])}), "
                     f"{_usd(s['cost_per_positive_answer_usd'])} per positive answer, cost known for {_pct(s['cost_coverage'])} of answers.")
    imp = report["improvement"]
    lv = imp[imp["level"] == highlight_level]
    label = {"source": "sources", "document": "documents", "chunk": "chunks"}[highlight_level]

    def name(r: Any) -> str:
        return str(r["item_id"] if highlight_level == "chunk" else (r["document_id"] if highlight_level == "document" else r["source_asset_key"]))

    for heading, trend, asc in ((f"Improved {label}", "improved", False), (f"Got worse ({label})", "worsened", True)):
        sel = lv[lv["trend"] == trend].sort_values("positive_rate_change", ascending=asc).head(top_n)
        lines.append(f"\n### {heading}")
        if len(sel) == 0:
            lines.append("- none")
        for _, r in sel.iterrows():
            lines.append(f"- `{name(r)}`: positive rate {_pct(r['prev_positive_rate'])} -> {_pct(r['positive_rate'])} "
                         f"({_pts(r['positive_rate_change'])}, {r['rated']} rated answers)")
    if s["quarantined_chunks"] or s["at_risk_chunks"]:
        chunks = imp[(imp["level"] == "chunk") & imp["status"].isin(["quarantined", "at_risk"])]
        lines.append("\n### Quarantined / at risk")
        lines.append(f"- {s['quarantined_chunks']} quarantined, {s['at_risk_chunks']} at risk of quarantine")
        for _, r in chunks.head(top_n).iterrows():
            lines.append(f"- `{r['item_id']}` ({r['status']}, mean outcome "
                         f"{'n/a' if _nan(r['mean_outcome']) else format(r['mean_outcome'], '.2f')})")
    if s.get("ab_treatment_arm"):
        lines.append(f"\n### A/B: {s['ab_treatment_arm']} vs {s['ab_control_arm']}")
        lines.append(f"- {s['ab_recommendation']} (lift {s['ab_lift_pct']:+.1f}%, p = {s['ab_p_value']:.4f})")
    return title, "\n".join(lines)


def _write_table(engine: Any, df: Any, table: str, schema: Optional[str], if_exists: str) -> int:
    out = df.copy()
    for col in out.columns:  # dict/list cells cannot be bound by every driver
        if out[col].dtype == object:
            out[col] = out[col].map(lambda v: json.dumps(v) if isinstance(v, (dict, list)) else v)
    out.to_sql(table, engine, schema=schema or None, if_exists=if_exists, index=False)
    return len(out)


# ── component ────────────────────────────────────────────────────────────────────────────────────────────────────────


class ContextImprovementReportComponent(dg.Component, dg.Model, dg.Resolvable):
    """Report what the context-receipt loop improved: per-source/document/chunk outcome deltas, cost per answer and per
    positive answer, the answer-quality trend and an A/B verdict, read from a context_receipt_store resource.

    Example:
        ```yaml
        type: dagster_community_components.ContextImprovementReportComponent
        attributes:
          asset_name: context_improvement_report
          store_resource_key: context_receipts
          window_days: 7
          knowledge_asset_keys: [support_kb]
          summary_asset_name: context_improvement_summary
        ```
    """

    asset_name: str = Field(default="context_improvement_report", description="Asset key of the report (the per-source / document / chunk improvement DataFrame).")
    store_resource_key: str = Field(
        default="context_receipts",
        description="Resource key of the ContextReceiptStore to read (the context_receipt_store component's resource_key). Its backend -- sqlite, sql (Postgres, MySQL, Snowflake, Databricks, DuckDB) or bigquery -- and connection settings are used as-is.",
    )
    window_days: float = Field(default=7.0, description="Length of the current window in days, ending at as_of; it is compared with the window_days just before it.")
    as_of: Optional[str] = Field(default=None, description="End of the current window (ISO-8601, UTC when no offset). Empty means now.")
    levels: List[str] = Field(default=["source", "document", "chunk"], description="Granularities in the report: any of source (source_asset_key), document (chunk id minus its last segment, see document_id_regex) and chunk (item_id).")
    document_id_regex: str = Field(
        default=DEFAULT_DOCUMENT_ID_REGEX,
        description="Regex turning a chunk id into its document id: the named group 'document' (or group 1). The default drops the last '_...' segment, which matches context_engineering_pipeline ids ({prefix}{source_id}_{n}). A chunk id that does not match is its own document.",
    )
    positive_above: float = Field(default=0.0, description="A rated answer whose effective outcome is above this counts as positive.")
    negative_below: float = Field(default=0.0, description="A rated answer whose effective outcome is below this counts as negative.")
    trend_metric: str = Field(default="positive_rate", description="Metric behind the trend label: positive_rate, mean_outcome or negative_rate (lower is better).")
    min_rated: int = Field(default=5, description="Rated answers needed in BOTH windows before a row is labeled improved / worsened / unchanged (otherwise insufficient_data).")
    min_change: float = Field(default=0.05, description="Smallest change of trend_metric labeled improved or worsened (0.05 = 5 points of positive rate).")
    trend_grain: str = Field(default="day", description="Bucket of the quality_trend table: day or week (weeks start on Monday).")
    knowledge_asset_keys: Optional[List[str]] = Field(
        default=None,
        description="context_engineering_pipeline assets whose latest receipts_feedback metadata lists the quarantined chunk ids (its first 50); those chunks get status quarantined. Added as lineage deps.",
    )
    quarantine_mean_outcome_below: float = Field(default=-0.3, description="A chunk with at least quarantine_min_retrievals answers and quarantine_min_outcomes rated ones in the current window, whose mean outcome is at or below this, gets status at_risk (context_engineering_pipeline's quarantine rule and defaults).")
    quarantine_min_retrievals: int = Field(default=5, description="Answers needed before a chunk can be at_risk.")
    quarantine_min_outcomes: int = Field(default=3, description="Rated answers needed before a chunk can be at_risk.")
    prompt_version_column: str = Field(default="policy_version", description="Receipt column reported as the prompt version in cost_by_model: policy_version (what rag_pipeline's receipts.policy_version stamps), context_version, purpose, context_name, ... or model.")
    cost_asset_key: Optional[str] = Field(
        default=None,
        description="Optional upstream DataFrame with per-answer cost, joined on the receipt id (receipts themselves record no cost or tokens). Several rows for one receipt are summed.",
    )
    cost_receipt_id_column: str = Field(default="receipt_id", description="cost_asset_key: column holding the receipt id.")
    cost_column: str = Field(default="cost_usd", description="cost_asset_key: column holding the answer's cost in USD.")
    tokens_column: Optional[str] = Field(default="tokens_total", description="cost_asset_key: optional column holding the answer's total tokens (ignored when absent).")
    model_cost_per_answer_usd: Optional[Dict[str, float]] = Field(
        default=None,
        description="Flat estimated cost per answer by model (the model on the receipt's output_attached event; '*' for any other), used for answers with no cost_asset_key row. Reported separately as cost_estimated_answers.",
    )
    ab_arm_source: Optional[str] = Field(
        default=None,
        description="Where a receipt's A/B arm comes from: shadow (rag_pipeline receipts.shadow: purpose 'shadow:<label>' vs live), column (the value of ab_arm_column) or hash (ab_treatments' assignment of ab_user_column under ab_experiment_id). Empty: no A/B summary.",
    )
    ab_arm_column: Optional[str] = Field(default=None, description="ab_arm_source column: receipt column holding the arm, e.g. policy_version, context_version, purpose, or model / model_version.")
    ab_control_arm: Optional[str] = Field(default=None, description="Label of the control arm. Empty: the first of control, A, baseline, live present (as ab_test_analysis picks it), else the first alphabetically.")
    ab_experiment_id: Optional[str] = Field(default=None, description="ab_arm_source hash: the experiment_id the ab_treatments component used.")
    ab_variants: List[str] = Field(default=["control", "treatment"], description="ab_arm_source hash: ab_treatments' variants, in the same order.")
    ab_weights: Optional[List[float]] = Field(default=None, description="ab_arm_source hash: ab_treatments' weights (equal split when empty).")
    ab_user_column: str = Field(default="caller_id", description="ab_arm_source hash: receipt column holding the user id ab_treatments hashed (with pseudonymize_callers on the store the caller id is a pseudonym, so assign on the same pseudonym or use ab_arm_source column).")
    ab_confidence_level: float = Field(default=0.95, description="Confidence level of the A/B test (0.90, 0.95 or 0.99, as ab_test_analysis).")
    ab_minimum_sample_size: int = Field(default=100, description="Rated answers needed per arm before the A/B test may recommend a winner.")
    ab_minimum_detectable_effect: float = Field(default=0.05, description="Minimum relative lift (0.05 = 5%) a significant A/B result needs to name a winner.")
    include_markdown_summary: bool = Field(default=True, description="Add the markdown_summary metadata entry (headings and bullet lists).")
    summary_asset_name: Optional[str] = Field(
        default=None,
        description="Also emit this asset: a one-row DataFrame (title, date, summary, body, headline numbers) that static_site (site_type: blog, upstream_asset_key) and slack_message_send (message_template: '{body}') consume as-is.",
    )
    top_n: int = Field(default=10, description="Rows in the top-improved / top-worsened metadata tables and the markdown summary lists.")
    highlight_level: str = Field(default="document", description="Level used for the top-improved / top-worsened lists: source, document or chunk.")
    read_batch_size: int = Field(default=5000, description="Receipts / events per read_since page.")
    output_connection_string_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a SQLAlchemy URL to write the report tables to (needs SQLAlchemy and that database's driver). Required when any output_*table is set.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    output_schema: Optional[str] = Field(default=None, description="Schema for the written tables (connection default when empty).")
    output_table: Optional[str] = Field(default=None, description="Write the per-source / document / chunk improvement table here.")
    output_cost_table: Optional[str] = Field(default=None, description="Write the cost_by_model table here.")
    output_trend_table: Optional[str] = Field(default=None, description="Write the quality_trend table here.")
    output_ab_table: Optional[str] = Field(default=None, description="Write the ab_summary table here.")
    output_if_exists: str = Field(default="replace", description="replace (keep only the latest report) or append (keep history; every row carries window_end).")
    include_preview_metadata: bool = Field(default=False, description="Include a preview of the output DataFrame in metadata (for builder UIs).")
    preview_rows: int = Field(default=25, description="Rows in the preview when include_preview_metadata=True.")
    cron_schedule: Optional[str] = Field(default=None, description="Optional cron expression; when set, a schedule materializes the report (e.g. '0 7 * * 1').")
    group_name: Optional[str] = Field(default="context_receipts", description="Asset group")
    description: Optional[str] = Field(default=None, description="Asset description")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners (team:name or emails)")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default: ['python', 'report'])")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags added to the asset")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (e.g. receipt_outcome_ingestion, so the report runs after new outcomes land).")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am).")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(default="exponential", description="Backoff strategy: 'fixed', 'linear' or 'exponential'.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds", "deps", "levels", "knowledge_asset_keys", "ab_variants"), tags=("asset_tags",))

    @model_validator(mode="after")
    def _check(self):
        name = type(self).__name__
        if self.window_days <= 0:
            raise ValueError(f"{name}: window_days must be positive")
        bad = set(self.levels) - set(LEVELS)
        if bad or not self.levels:
            raise ValueError(f"{name}: levels must be a non-empty subset of {list(LEVELS)}, got {self.levels}")
        if self.highlight_level not in LEVELS:
            raise ValueError(f"{name}: highlight_level must be one of {list(LEVELS)}")
        if self.trend_metric not in TREND_METRICS:
            raise ValueError(f"{name}: trend_metric must be one of {sorted(TREND_METRICS)}")
        if self.trend_grain not in ("day", "week"):
            raise ValueError(f"{name}: trend_grain must be day or week")
        if self.document_id_regex:
            re.compile(self.document_id_regex)
        if self.as_of and _to_dt(self.as_of) is None:
            raise ValueError(f"{name}: as_of must be an ISO-8601 timestamp, got {self.as_of!r}")
        if self.prompt_version_column not in RECEIPT_COLUMNS + ("model",):
            raise ValueError(f"{name}: prompt_version_column must be one of {list(RECEIPT_COLUMNS) + ['model']}")
        if self.ab_arm_source is not None:
            if self.ab_arm_source not in ARM_SOURCES:
                raise ValueError(f"{name}: ab_arm_source must be one of {list(ARM_SOURCES)}")
            if self.ab_arm_source == "column" and self.ab_arm_column not in RECEIPT_COLUMNS + ("model", "model_version"):
                raise ValueError(f"{name}: ab_arm_source column needs ab_arm_column, one of {list(RECEIPT_COLUMNS) + ['model', 'model_version']}")
            if self.ab_arm_source == "hash":
                if not self.ab_experiment_id or len(self.ab_variants) < 2:
                    raise ValueError(f"{name}: ab_arm_source hash needs ab_experiment_id and at least two ab_variants")
                if self.ab_weights is not None and (len(self.ab_weights) != len(self.ab_variants) or abs(sum(self.ab_weights) - 1) > 1e-6):
                    raise ValueError(f"{name}: ab_weights must have one weight per variant and sum to 1")
                if self.ab_user_column not in RECEIPT_COLUMNS:
                    raise ValueError(f"{name}: ab_user_column must be one of {list(RECEIPT_COLUMNS)}")
        if self.output_if_exists not in ("replace", "append"):
            raise ValueError(f"{name}: output_if_exists must be replace or append")
        if any((self.output_table, self.output_cost_table, self.output_trend_table, self.output_ab_table)) and not self.output_connection_string_env_var:
            raise ValueError(f"{name}: output_*table needs output_connection_string_env_var")
        if self.summary_asset_name and self.summary_asset_name == self.asset_name:
            raise ValueError(f"{name}: summary_asset_name must differ from asset_name")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Context Improvement Report", editable=True)

    # -- execution ---------------------------------------------------------

    def _quarantined_ids(self, context) -> List[str]:
        ids: List[str] = []
        for key in self.knowledge_asset_keys or []:
            event = context.instance.get_latest_materialization_event(dg.AssetKey.from_user_string(key))
            mat = getattr(event, "asset_materialization", None) if event is not None else None
            raw = (mat.metadata or {}).get("receipts_feedback") if mat is not None else None
            value = getattr(raw, "value", raw)
            if isinstance(value, str):
                try:
                    value = json.loads(value)
                except ValueError:
                    value = None
            if isinstance(value, dict):
                ids += [str(i) for i in value.get("quarantined_ids") or []]
            else:
                context.log.info(f"{key}: no receipts_feedback metadata on its latest materialization; quarantine status comes from the at_risk rule only")
        return ids

    def _cost_by_receipt(self, cost: Any) -> Dict[str, Dict[str, float]]:
        import pandas as pd

        if cost is None:
            return {}
        if not isinstance(cost, pd.DataFrame):
            cost = pd.DataFrame(cost)
        for col in (self.cost_receipt_id_column, self.cost_column):
            if col not in cost.columns:
                raise ValueError(f"cost_asset_key {self.cost_asset_key!r} has no column {col!r}; columns: {list(cost.columns)}")
        frame = pd.DataFrame({"rid": cost[self.cost_receipt_id_column].astype(str),
                              "cost_usd": pd.to_numeric(cost[self.cost_column], errors="coerce")})
        has_tokens = bool(self.tokens_column) and self.tokens_column in cost.columns
        if has_tokens:
            frame["tokens"] = pd.to_numeric(cost[self.tokens_column], errors="coerce")
        grouped = frame.groupby("rid").sum(min_count=1)
        return {rid: {"cost_usd": row["cost_usd"], "tokens": row["tokens"] if has_tokens else None} for rid, row in grouped.iterrows()}

    def run(self, context, cost: Any = None) -> Tuple[Any, Dict[str, Any], Any]:
        """Read, compute and (optionally) write the report. Returns (improvement DataFrame, metadata, summary DataFrame)."""
        import pandas as pd

        as_of = _to_dt(self.as_of) if self.as_of else datetime.now(timezone.utc)
        store = getattr(context.resources, self.store_resource_key)
        since = as_of - timedelta(days=2 * float(self.window_days))
        receipts, events = read_receipts(store, since, batch_size=self.read_batch_size)
        ab = None
        if self.ab_arm_source:
            ab = {"arm_source": self.ab_arm_source, "arm_column": self.ab_arm_column, "control_arm": self.ab_control_arm,
                  "experiment_id": self.ab_experiment_id, "variants": self.ab_variants, "weights": self.ab_weights,
                  "user_column": self.ab_user_column, "confidence_level": self.ab_confidence_level,
                  "minimum_sample_size": self.ab_minimum_sample_size, "minimum_detectable_effect": self.ab_minimum_detectable_effect}
        report = compute_report(
            receipts, events, as_of=as_of, window_days=self.window_days, levels=tuple(self.levels),
            document_id_regex=self.document_id_regex, positive_above=self.positive_above, negative_below=self.negative_below,
            trend_metric=self.trend_metric, min_rated=self.min_rated, min_change=self.min_change, trend_grain=self.trend_grain,
            prompt_version_column=self.prompt_version_column, cost_by_receipt=self._cost_by_receipt(cost),
            model_cost_per_answer_usd=self.model_cost_per_answer_usd, quarantined_ids=tuple(self._quarantined_ids(context)),
            quarantine_mean_outcome_below=self.quarantine_mean_outcome_below, quarantine_min_retrievals=self.quarantine_min_retrievals,
            quarantine_min_outcomes=self.quarantine_min_outcomes, ab=ab)
        s = report["summary"]
        window_end = s["window_end"]
        improvement = report["improvement"].assign(window_end=window_end)
        tables = {"improvement": improvement, "cost": report["cost"].assign(window_end=window_end),
                  "trend": report["trend"].assign(window_end=window_end)}
        if report["ab"] is not None and len(report["ab"]):
            tables["ab"] = report["ab"].assign(window_end=window_end)

        md: Dict[str, Any] = {}
        for k, v in s.items():
            v = v.item() if hasattr(v, "item") else v   # numpy scalars -> python
            if isinstance(v, bool):
                md[k] = dg.MetadataValue.bool(v)
            elif isinstance(v, int):
                md[k] = dg.MetadataValue.int(v)
            elif isinstance(v, float):
                if not math.isnan(v):
                    md[k] = dg.MetadataValue.float(v)
            elif v is not None:
                md[k] = dg.MetadataValue.text(str(v))
        lv = improvement[improvement["level"] == self.highlight_level]
        show = ["source_asset_key", "document_id", "item_id", "answers", "rated", "prev_positive_rate", "positive_rate",
                "positive_rate_change", "mean_outcome_change", "status"]
        show = [c for c in show if not (self.highlight_level == "source" and c in ("document_id", "item_id"))
                and not (self.highlight_level == "document" and c == "item_id")]
        md["top_improved"] = dg.MetadataValue.md(md_table(
            lv[lv["trend"] == "improved"].sort_values("positive_rate_change", ascending=False)[show], self.top_n))
        md["top_worsened"] = dg.MetadataValue.md(md_table(
            lv[lv["trend"] == "worsened"].sort_values("positive_rate_change")[show], self.top_n))
        md["cost_by_model"] = dg.MetadataValue.md(md_table(report["cost"], 50))
        md["quality_trend"] = dg.MetadataValue.md(md_table(report["trend"], 120))
        if "ab" in tables:
            md["ab_summary"] = dg.MetadataValue.md(md_table(report["ab"], 20))
        title, body = markdown_summary(report, highlight_level=self.highlight_level, top_n=min(self.top_n, 10))
        if self.include_markdown_summary:
            md["markdown_summary"] = dg.MetadataValue.md(f"## {title}\n\n{body}")
        md["receipts_read"] = dg.MetadataValue.int(len(receipts))
        md["dagster/row_count"] = dg.MetadataValue.int(len(improvement))
        md["dagster/column_schema"] = dg.MetadataValue.table_schema(dg.TableSchema(columns=[
            dg.TableColumn(name=str(c), type=str(improvement.dtypes[c])) for c in improvement.columns]))
        if self.include_preview_metadata and len(improvement):
            try:
                prev = improvement.sample(min(self.preview_rows, len(improvement))) if len(improvement) > self.preview_rows * 10 \
                    else improvement.head(self.preview_rows)
                md["preview"] = dg.MetadataValue.md(md_table(prev, self.preview_rows))
            except Exception as exc:  # a rendering bug must not fail the report
                context.log.warning(f"preview emission failed: {exc}")

        targets = {"improvement": self.output_table, "cost": self.output_cost_table, "trend": self.output_trend_table, "ab": self.output_ab_table}
        if any(targets.values()):
            from sqlalchemy import create_engine

            url = os.environ.get(self.output_connection_string_env_var or "")
            if not url:
                raise ValueError(f"env var {self.output_connection_string_env_var!r} (output_connection_string_env_var) is not set")
            engine = create_engine(url)
            try:
                for name, table in targets.items():
                    if table and name in tables:
                        n = _write_table(engine, tables[name], table, self.output_schema, self.output_if_exists)
                        md[f"written/{table}"] = dg.MetadataValue.int(n)
            finally:
                engine.dispose()

        summary_df = pd.DataFrame([{
            "title": title, "date": window_end[:10],
            "summary": (f"Positive rate {_pct(s['positive_rate'])} ({_pts(s['positive_rate_change'])} vs previous {self.window_days:g} days), "
                        f"{s['answers']} answers"),
            "body": body, **{k: v for k, v in s.items() if not isinstance(v, (dict, list))},
        }])
        return improvement, md, summary_df

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        key = dg.AssetKey.from_user_string(self.asset_name)
        tags = {**(self.asset_tags or {}), **{f"dagster/kind/{k}": "" for k in (self.kinds or ["python", "report"])}}
        ins = {"cost": dg.AssetIn(key=dg.AssetKey.from_user_string(self.cost_asset_key))} if self.cost_asset_key else {}
        deps = [dg.AssetKey.from_user_string(d) for d in (self.deps or []) + (self.knowledge_asset_keys or [])]
        kw: Dict[str, Any] = {}
        if self.freshness_max_lag_minutes is not None:
            kw["freshness_policy"] = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        if self.retry_policy_max_retries is not None:
            backoff = (self.retry_policy_backoff or "fixed").lower()
            kw["retry_policy"] = dg.RetryPolicy(max_retries=self.retry_policy_max_retries, delay=self.retry_policy_delay_seconds or 1,
                                                backoff=None if backoff == "fixed" else dg.Backoff[backoff.upper()])
        description = self.description or "What the context-receipt loop improved: outcome deltas per source / document / chunk, cost per answer, quality trend and A/B verdict."

        if self.summary_asset_name:
            summary_key = dg.AssetKey.from_user_string(self.summary_asset_name)

            @dg.multi_asset(
                name=re.sub(r"\W", "_", self.asset_name) + "_assets",
                outs={
                    "report": dg.AssetOut(key=key, group_name=self.group_name, owners=self.owners or None, tags=tags, description=description,
                                          **({"freshness_policy": kw["freshness_policy"]} if "freshness_policy" in kw else {})),
                    "summary": dg.AssetOut(key=summary_key, group_name=self.group_name, owners=self.owners or None, tags=tags,
                                           description="One-row summary of the context improvement report (title, date, summary, body).",
                                           **({"freshness_policy": kw["freshness_policy"]} if "freshness_policy" in kw else {})),
                },
                ins=ins, deps=deps or None, required_resource_keys={self.store_resource_key},
                **({"retry_policy": kw["retry_policy"]} if "retry_policy" in kw else {}),
            )
            def _report_assets(context: dg.AssetExecutionContext, **kwargs):
                df, md, summary = component.run(context, kwargs.get("cost"))
                yield dg.Output(df, output_name="report", metadata=md)
                yield dg.Output(summary, output_name="summary", metadata={"dagster/row_count": dg.MetadataValue.int(len(summary))})

            assets = [_report_assets]
        else:
            @dg.asset(key=key, group_name=self.group_name, owners=self.owners or None, tags=tags, description=description,
                      ins=ins, deps=deps or None, required_resource_keys={self.store_resource_key}, **kw)
            def _report(context: dg.AssetExecutionContext, **kwargs):
                df, md, _ = component.run(context, kwargs.get("cost"))
                context.add_output_metadata(md)
                return df

            assets = [_report]

        schedules = []
        if self.cron_schedule:
            safe_name = re.sub(r"\W", "_", self.asset_name)
            schedules.append(dg.ScheduleDefinition(name=f"{safe_name}_schedule", cron_schedule=self.cron_schedule,
                                                   target=dg.AssetSelection.assets(key)))
        return dg.Definitions(assets=assets, schedules=schedules)


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat
