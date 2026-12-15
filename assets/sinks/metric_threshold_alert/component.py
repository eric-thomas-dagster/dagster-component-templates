"""Metric threshold alert: an asset check over the rows a dashboard is built from. It computes one metric (an aggregate
of a column with filters, or a SQL expression), compares it with a condition, and notifies Slack, Microsoft Teams
and / or email when the condition is crossed, with a link to the dashboard filtered the same way.

When it is evaluated:

- with every run that materializes `asset_key` (Dagster runs an asset's checks with it), and
- on `cron_schedule`, if set (a job that runs only this check, reading the asset's stored value), and
- after any materialization of the asset made without its checks, with `evaluate_on_asset_update` (an automation
  condition; needs the default automation sensor on).

The metric:

- `agg` (count / count_distinct / sum / avg / min / max) of `value`, over rows matching `where` and the dashboard-style
  `filters` / `search` / `ranges`, or
- `sql`: one DuckDB SELECT over the rows as table `rows`, returning one value, e.g.
  `SELECT avg(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) FROM rows`.

With `time_column` + `period` the metric covers the last day / 7 / 30 / 90 days (ending now, or at the newest row with
`anchor: latest`), and the period before it is what `change_*` conditions compare with. Without a period, `change_*`
compare with the value this check recorded the last time it ran.

Conditions: `above` / `below` a threshold, `change_above` / `change_below` (absolute change), `pct_change_above` /
`pct_change_below` (percent change, e.g. -20 for a 20% drop), and `no_data` (no rows in the period, or a null metric).

The check fails (severity WARN or ERROR) while the condition holds. A notification goes out when it starts to hold,
then again only after `cooldown_minutes` while it still holds; `notify_on_recovery` also sends one when it clears.
The state (the last value, whether it was firing, when it last notified) is read back from this check's own earlier
results, so it survives fresh run containers (serverless) with no extra storage.

Every secret is an env var NAME read at run time. `dry_run: true` writes the would-be payloads to `output_dir`
and sends nothing.
"""
import json
import math
import os
import re
import smtplib
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple
from urllib.parse import quote, urlencode, urlsplit, urlunsplit

import dagster as dg
from pydantic import Field, model_validator


_PERIOD_DAYS = {"day": 1, "week": 7, "month": 30, "quarter": 90}


# ---------------------------------------------------------------------------- rows and the metric

def to_records(value: Any) -> List[Dict[str, Any]]:
    """A DataFrame (pandas / polars), a list of dicts, or {rows: [...]} -> list of dicts."""
    if value is None:
        return []
    if hasattr(value, "to_dicts"):
        return list(value.to_dicts())
    if hasattr(value, "to_dict") and hasattr(value, "columns"):
        return list(value.to_dict(orient="records"))
    if isinstance(value, dict):
        for k in ("rows", "records", "data", "items"):
            if isinstance(value.get(k), list):
                return [dict(r) for r in value[k] if isinstance(r, dict)]
        return [value]
    if isinstance(value, (list, tuple)):
        return [dict(r) for r in value if isinstance(r, dict)]
    raise TypeError(f"rows: expected a DataFrame or a list of dicts, got {type(value).__name__}")


def _is_null(v: Any) -> bool:
    return v is None or v == "" or (isinstance(v, float) and math.isnan(v)) or v.__class__.__name__ in ("NaTType", "NAType")


def parse_time(v: Any) -> Optional[datetime]:
    if _is_null(v):
        return None
    if hasattr(v, "to_pydatetime"):
        v = v.to_pydatetime()
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    if hasattr(v, "year") and hasattr(v, "month") and hasattr(v, "day"):
        return datetime(v.year, v.month, v.day, tzinfo=timezone.utc)
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v / 1000 if v > 1e12 else v, tz=timezone.utc)
    try:
        d = datetime.fromisoformat(str(v).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def _key(v: Any) -> str:
    return "(empty)" if _is_null(v) else str(v)


def _as_list(v: Any) -> List[Any]:
    if v is None:
        return []
    return list(v) if isinstance(v, (list, tuple, set)) else [v]


def filter_rows(rows: List[Dict[str, Any]], *, filters: Optional[Dict[str, Any]] = None, search: Optional[Dict[str, str]] = None,
                ranges: Optional[Dict[str, List[Optional[float]]]] = None) -> List[Dict[str, Any]]:
    """Dashboard filters: value lists ('(empty)' matches a blank), case-insensitive contains, inclusive numeric ranges."""
    fsets = {c: {_key(x) for x in _as_list(v)} for c, v in (filters or {}).items() if _as_list(v)}
    qs = {c: str(t).lower() for c, t in (search or {}).items() if t not in (None, "")}
    rs = {c: (_as_list(r) + [None, None])[:2] for c, r in (ranges or {}).items()}
    out = []
    for r in rows:
        if any(_key(r.get(c)) not in s for c, s in fsets.items()):
            continue
        if any(q not in ("" if _is_null(r.get(c)) else str(r.get(c))).lower() for c, q in qs.items()):
            continue
        ok = True
        for c, (a, b) in rs.items():
            try:
                x = float(r.get(c))
            except (TypeError, ValueError):
                ok = False
                break
            if math.isnan(x) or (a is not None and x < float(a)) or (b is not None and x > float(b)):
                ok = False
                break
        if ok:
            out.append(r)
    return out


def aggregate(rows: List[Dict[str, Any]], agg: str = "count", value: Optional[str] = None,
              where: Optional[Dict[str, Any]] = None) -> Optional[float]:
    sel = [r for r in rows if all(_key(r.get(c)) in {_key(x) for x in _as_list(v)} for c, v in (where or {}).items())]
    if agg == "count":
        return float(len(sel)) if value is None else float(sum(1 for r in sel if not _is_null(r.get(value))))
    if agg == "count_distinct":
        return float(len({_key(r.get(value)) for r in sel if not _is_null(r.get(value))}))
    nums = []
    for r in sel:
        try:
            x = float(r.get(value))
        except (TypeError, ValueError):
            continue
        if not math.isnan(x):
            nums.append(x)
    if agg == "sum":
        return float(sum(nums))
    if not nums:
        return None
    return {"avg": sum(nums) / len(nums), "min": min(nums), "max": max(nums)}[agg]


def sql_metric(rows: List[Dict[str, Any]], sql: str) -> Optional[float]:
    """Run one DuckDB SELECT over the rows as table `rows`; the first column of the first row is the metric."""
    try:
        import duckdb
        import pandas as pd
    except ImportError as e:  # pragma: no cover
        raise dg.Failure("sql metrics need duckdb and pandas: pip install duckdb pandas") from e
    con = duckdb.connect()
    try:
        con.register("rows", pd.DataFrame(rows))
        got = con.execute(sql).fetchone()
    finally:
        con.close()
    if not got or got[0] is None:
        return None
    try:
        v = float(got[0])
    except (TypeError, ValueError) as e:
        raise dg.Failure(f"sql returned {got[0]!r}, not a number") from e
    return None if math.isnan(v) else v


def period_windows(rows: List[Dict[str, Any]], time_column: str, period: str, anchor: str = "now",
                   now: Optional[datetime] = None) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    times = [(parse_time(r.get(time_column)), r) for r in rows]
    if anchor == "latest":
        known = [t for t, _ in times if t is not None]
        end = (max(known) if known else (now or datetime.now(timezone.utc))) + timedelta(microseconds=1)
    else:
        end = now or datetime.now(timezone.utc)
    span = timedelta(days=_PERIOD_DAYS[period])
    return ([r for t, r in times if t is not None and end - span <= t < end],
            [r for t, r in times if t is not None and end - 2 * span <= t < end - span])


def evaluate_condition(condition: str, threshold: Optional[float], value: Optional[float], previous: Optional[float],
                       row_count: int) -> Tuple[bool, Optional[float]]:
    """(crossed, change) for the condition. change is the absolute or percent change the change_* conditions use."""
    if condition == "no_data":
        return row_count == 0 or value is None, None
    if value is None:
        return False, None
    if condition == "above":
        return value > threshold, None
    if condition == "below":
        return value < threshold, None
    if previous is None:
        return False, None
    if condition in ("change_above", "change_below"):
        ch = value - previous
        return (ch > threshold if condition == "change_above" else ch < threshold), ch
    if previous == 0:
        return False, None
    pct = (value - previous) / abs(previous) * 100
    return (pct > threshold if condition == "pct_change_above" else pct < threshold), pct


def format_value(v: Optional[float], fmt: str = "number", currency: str = "USD") -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "–"
    if fmt == "percent":
        return f"{v * 100:.1f}%"
    if fmt == "duration":
        s = int(round(v))
        h, rem = divmod(s, 3600)
        m, sec = divmod(rem, 60)
        return f"{h}h {m}m" if h else (f"{m}m {sec}s" if m else f"{sec}s")
    if fmt == "compact":
        for div, suf in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
            if abs(v) >= div:
                return f"{v / div:.1f}{suf}"
    if fmt == "currency":
        sym = {"USD": "$", "EUR": "€", "GBP": "£", "JPY": "¥"}.get(currency.upper(), currency.upper() + " ")
        return f"{'-' if v < 0 else ''}{sym}{abs(v):,.2f}"
    return f"{v:,.0f}" if float(v).is_integer() else f"{v:,.2f}"


def dashboard_link(url: str, filters: Optional[Dict[str, Any]] = None, search: Optional[Dict[str, str]] = None,
                   ranges: Optional[Dict[str, List[Optional[float]]]] = None, date_from: Optional[str] = None) -> str:
    """url + the query string a static_site dashboard reads its filters from (f.<col>=a|b, q.<col>, r.<col>=lo~hi, from)."""
    p: List[Tuple[str, str]] = []
    for c, v in (filters or {}).items():
        if _as_list(v):
            p.append((f"f.{c}", "|".join("(empty)" if x is None else str(x) for x in _as_list(v))))
    for c, t in (search or {}).items():
        if t not in (None, ""):
            p.append((f"q.{c}", str(t)))
    num = lambda x: str(int(float(x))) if float(x).is_integer() else str(float(x))  # noqa: E731
    for c, r in (ranges or {}).items():
        a, b = (_as_list(r) + [None, None])[:2]
        if a is not None or b is not None:
            p.append((f"r.{c}", f"{'' if a is None else num(a)}~{'' if b is None else num(b)}"))
    if date_from:
        p.append(("from", date_from))
    parts = urlsplit(url)
    q = "&".join(x for x in (parts.query, urlencode(p, quote_via=quote, safe="|~()")) if x)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, q, parts.fragment))


# ---------------------------------------------------------------------------- earlier results of this check

def previous_results(instance: Any, check_key: dg.AssetCheckKey, limit: int = 25) -> List[Dict[str, Any]]:
    """Metadata of this check's earlier evaluations, newest first ({} for records without one). Empty when the instance
    can't say (an older Dagster, or a storage without check history)."""
    try:
        records = instance.event_log_storage.get_asset_check_execution_history(check_key, limit=limit)
    except Exception:  # noqa: BLE001
        return []
    out = []
    for rec in records:
        ev = getattr(rec, "event", None)
        de = getattr(ev, "dagster_event", None) if ev is not None else None
        data = getattr(de, "event_specific_data", None) if de is not None else None
        md = getattr(data, "metadata", None)
        if md and "alert_state" in md:
            out.append({k: getattr(v, "value", v) for k, v in md.items()})
    return out


def decide(crossed: bool, previous: Optional[Dict[str, Any]], now: datetime, cooldown_minutes: float,
           notify_on_recovery: bool) -> Tuple[str, Optional[str]]:
    """(state, notification) from this evaluation and the last one: state 'firing' / 'ok'; notification 'alert',
    'reminder', 'recovery' or None."""
    was_firing = bool(previous and previous.get("alert_state") == "firing")
    last = parse_time(previous.get("alert_last_notified_at")) if previous else None
    if crossed:
        if not was_firing:
            return "firing", "alert"
        if last is None or now - last >= timedelta(minutes=cooldown_minutes):
            return "firing", "reminder"
        return "firing", None
    return "ok", ("recovery" if was_firing and notify_on_recovery else None)


# ---------------------------------------------------------------------------- notifications

def _env(name: Optional[str], what: str) -> str:
    v = os.environ.get(name or "")
    if not v:
        raise dg.Failure(f"{what}: env var {name!r} is not set")
    return v


def _post_json(url: str, payload: Dict[str, Any], headers: Optional[Dict[str, str]] = None) -> Any:
    import requests
    r = requests.post(url, json=payload, headers=headers or {}, timeout=30)
    if r.status_code >= 400:
        raise dg.Failure(f"POST {urlsplit(url).netloc}{urlsplit(url).path} -> HTTP {r.status_code}: {r.text[:300]}")
    try:
        return r.json()
    except ValueError:
        return r.text


class EmailTarget(dg.Model):
    to: List[str] = Field(description="Recipients.")
    from_addr: str = Field(description="Sender address (a verified sender for resend / sendgrid).")
    provider: Literal["smtp", "resend", "sendgrid"] = Field(default="smtp", description="smtp, resend or sendgrid.")
    smtp_host: Optional[str] = Field(default=None, description="smtp: server host.")
    smtp_port: int = Field(default=587, description="smtp: port.")
    smtp_security: Literal["starttls", "ssl", "none"] = Field(default="starttls", description="smtp: connection security.")
    smtp_username_env_var: Optional[str] = Field(default=None, description="smtp: env var with the username (unset: no login).")
    smtp_password_env_var: Optional[str] = Field(default=None, description="smtp: env var with the password.")
    api_key_env_var: Optional[str] = Field(default=None, description="resend / sendgrid: env var with the API key (default RESEND_API_KEY / SENDGRID_API_KEY).")


class SlackTarget(dg.Model):
    webhook_url_env_var: Optional[str] = Field(default=None, description="Env var with an incoming-webhook URL.")
    bot_token_env_var: Optional[str] = Field(default=None, description="Or: env var with a bot token (chat:write) to post to channel.")
    channel: Optional[str] = Field(default=None, description="Bot token: channel ID.")
    mention: Optional[str] = Field(default=None, description="Prefix alerts with a mention, e.g. <!here> or <@U0123>.")


class TeamsTarget(dg.Model):
    webhook_url_env_var: str = Field(description="Env var with a Teams Workflows / incoming-webhook URL.")


def alert_text(kind: str, label: str, value_text: str, condition_text: str, link: Optional[str], detail: str) -> Tuple[str, str]:
    """(title, body) of a notification."""
    icon = {"alert": "🔴", "reminder": "🔴", "recovery": "✅"}[kind]
    verb = {"alert": "crossed", "reminder": "still crossed", "recovery": "back to normal"}[kind]
    title = f"{icon} {label}: {verb}"
    body = f"{label} is {value_text} ({condition_text})." + (f" {detail}" if detail else "")
    return title, body


def send_notifications(*, kind: str, title: str, body: str, facts: List[Tuple[str, str]], link: Optional[str], link_label: str,
                       email: Optional[EmailTarget], slack: Optional[SlackTarget], teams: Optional[TeamsTarget],
                       dry_run: bool, out_dir: Optional[str], log: Any) -> List[Dict[str, Any]]:
    sent: List[Dict[str, Any]] = []
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    def dump(name: str, obj: Any) -> str:
        os.makedirs(out_dir, exist_ok=True)
        path = os.path.abspath(os.path.join(out_dir, f"{stamp}_{name}"))
        if isinstance(obj, bytes):
            with open(path, "wb") as f:
                f.write(obj)
        else:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(obj, f, indent=2)
        return path

    def attempt(channel: str, fn: Callable[[], Dict[str, Any]]):
        try:
            sent.append({"channel": channel, "ok": True, "dry_run": dry_run, **(fn() or {})})
        except Exception as e:  # noqa: BLE001 - a failed notification must not hide the check result
            log.warning(f"{channel} notification failed: {e}")
            sent.append({"channel": channel, "ok": False, "error": str(e)[:500]})

    if slack:
        def _slack():
            prefix = f"{slack.mention} " if slack.mention and kind != "recovery" else ""
            blocks = [{"type": "section", "text": {"type": "mrkdwn", "text": f"{prefix}*{title}*\n{body}"}}]
            if facts:
                blocks.append({"type": "section", "fields": [{"type": "mrkdwn", "text": f"*{k}*\n{v}"} for k, v in facts[:10]]})
            if link:
                blocks.append({"type": "actions", "elements": [{"type": "button", "text": {"type": "plain_text", "text": link_label[:75]}, "url": link}]})
            use_bot = bool(slack.bot_token_env_var and slack.channel)
            payload = {"text": f"{prefix}{title}: {body}", "blocks": blocks, **({"channel": slack.channel} if use_bot else {})}
            if dry_run:
                return {"file": dump("slack.json", {"via": "chat.postMessage" if use_bot else "webhook", "payload": payload})}
            if use_bot:
                res = _post_json("https://slack.com/api/chat.postMessage", payload,
                                 {"Authorization": f"Bearer {_env(slack.bot_token_env_var, 'slack.bot_token_env_var')}"})
                if not res.get("ok"):
                    raise dg.Failure(f"Slack chat.postMessage: {res.get('error')}")
                return {"via": "bot"}
            _post_json(_env(slack.webhook_url_env_var, "slack.webhook_url_env_var"), payload)
            return {"via": "webhook"}
        attempt("slack", _slack)
    if teams:
        def _teams():
            card = {"$schema": "http://adaptivecards.io/schemas/adaptive-card.json", "type": "AdaptiveCard", "version": "1.4",
                    "body": [{"type": "TextBlock", "text": title, "size": "Large", "weight": "Bolder", "wrap": True,
                              "color": "Good" if kind == "recovery" else "Attention"},
                             {"type": "TextBlock", "text": body, "wrap": True}]
                    + ([{"type": "FactSet", "facts": [{"title": k, "value": v} for k, v in facts]}] if facts else [])}
            if link:
                card["actions"] = [{"type": "Action.OpenUrl", "title": link_label, "url": link}]
            payload = {"type": "message", "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "contentUrl": None, "content": card}]}
            if dry_run:
                return {"file": dump("teams.json", payload)}
            _post_json(_env(teams.webhook_url_env_var, "teams.webhook_url_env_var"), payload)
            return {"via": "webhook"}
        attempt("teams", _teams)
    if email:
        def _email():
            text = body + "\n\n" + "\n".join(f"{k}: {v}" for k, v in facts) + (f"\n\nOpen: {link}" if link else "")
            if email.provider == "smtp":
                msg = EmailMessage()
                msg["Subject"], msg["From"], msg["To"] = title, email.from_addr, ", ".join(email.to)
                msg.set_content(text)
                if dry_run:
                    return {"file": dump("email.eml", bytes(msg))}
                user = os.environ.get(email.smtp_username_env_var) if email.smtp_username_env_var else None
                pwd = _env(email.smtp_password_env_var, "email.smtp_password_env_var") if email.smtp_password_env_var else None
                cls = smtplib.SMTP_SSL if email.smtp_security == "ssl" else smtplib.SMTP
                with cls(email.smtp_host, email.smtp_port, timeout=60) as s:
                    if email.smtp_security == "starttls":
                        s.starttls()
                    if user:
                        s.login(user, pwd or "")
                    s.send_message(msg)
                return {"to": email.to}
            if email.provider == "resend":
                url, key_env = "https://api.resend.com/emails", email.api_key_env_var or "RESEND_API_KEY"
                payload = {"from": email.from_addr, "to": email.to, "subject": title, "text": text}
            else:
                url, key_env = "https://api.sendgrid.com/v3/mail/send", email.api_key_env_var or "SENDGRID_API_KEY"
                m = re.match(r"\s*(.*?)\s*<([^>]+)>\s*$", email.from_addr)
                payload = {"personalizations": [{"to": [{"email": x} for x in email.to]}],
                           "from": {"email": m.group(2), "name": m.group(1)} if m else {"email": email.from_addr},
                           "subject": title, "content": [{"type": "text/plain", "value": text}]}
            if dry_run:
                return {"file": dump(f"email.{email.provider}.json", {"url": url, "api_key_env_var": key_env, "body": payload})}
            _post_json(url, payload, {"Authorization": f"Bearer {_env(key_env, 'email.api_key_env_var')}"})
            return {"to": email.to}
        attempt("email", _email)
    return sent


# ---------------------------------------------------------------------------- the component

_COND_TEXT = {"above": "above {t}", "below": "below {t}", "change_above": "up more than {t}", "change_below": "down more than {t}",
              "pct_change_above": "up more than {t}%", "pct_change_below": "down more than {t}%", "no_data": "no data"}


class MetricThresholdAlertComponent(dg.Component, dg.Model, dg.Resolvable):
    """An asset check that alerts Slack, Teams or email when a metric over an asset's rows crosses a threshold, changes too much, or has no data."""

    check_name: str = Field(description="Name of the asset check, e.g. failure_rate_alert.")
    asset_key: str = Field(description="The rows the metric is computed from (the dashboard's upstream asset), e.g. runs or ops/runs.")
    label: Optional[str] = Field(default=None, description="Metric name in messages, e.g. 'Failure rate' (default: check_name).")
    value: Optional[str] = Field(default=None, description="Column to aggregate. Unset: count rows.")
    agg: Literal["count", "count_distinct", "sum", "avg", "min", "max"] = Field(default="count", description="Aggregate of value.")
    where: Optional[Dict[str, Any]] = Field(default=None, description="Only rows matching {column: value or [values]}.")
    sql: Optional[str] = Field(default=None, description="Instead of agg: one DuckDB SELECT over table `rows` returning one number "
                                                         "(applied after filters and the period).")
    filters: Optional[Dict[str, Any]] = Field(default=None, description="Dashboard value filters {column: value or [values]}; also put in the link.")
    search: Optional[Dict[str, str]] = Field(default=None, description="Dashboard contains filters {column: text}; also put in the link.")
    ranges: Optional[Dict[str, List[Optional[float]]]] = Field(default=None, description="Dashboard range filters {column: [low, high]}; also put in the link.")
    time_column: Optional[str] = Field(default=None, description="Date column for period.")
    period: Optional[Literal["day", "week", "month", "quarter"]] = Field(default=None, description="With time_column: the metric covers the last "
                                                                                                   "day / 7 / 30 / 90 days; change_* compare with the period before.")
    anchor: Literal["now", "latest"] = Field(default="now", description="Periods end now, or at the newest row (data that lags).")
    condition: Literal["above", "below", "change_above", "change_below", "pct_change_above", "pct_change_below", "no_data"] = Field(
        description="When to alert. change_*: absolute change; pct_change_*: percent change (pct_change_below -20 = a drop of more than 20%).")
    threshold: Optional[float] = Field(default=None, description="The value the condition compares with (not used by no_data).")
    format: Literal["number", "compact", "percent", "currency", "duration"] = Field(default="number", description="How the value is shown.")
    currency: str = Field(default="USD", description="Currency for format: currency.")
    severity: Literal["WARN", "ERROR"] = Field(default="WARN", description="Check severity while the condition holds.")
    blocking: bool = Field(default=False, description="A failing check blocks downstream assets in the same run.")
    cooldown_minutes: float = Field(default=360, description="While the condition keeps holding, notify again at most this often.")
    notify_on_recovery: bool = Field(default=False, description="Also notify when the condition stops holding.")
    dashboard_url: Optional[str] = Field(default=None, description="Dashboard to link to; the filters (and the period's start) are added to it.")
    link_label: str = Field(default="Open the dashboard", description="Link button text.")
    slack: Optional[SlackTarget] = Field(default=None, description="Notify Slack.")
    teams: Optional[TeamsTarget] = Field(default=None, description="Notify Microsoft Teams.")
    email: Optional[EmailTarget] = Field(default=None, description="Notify by email.")
    dry_run: bool = Field(default=False, description="Write the would-be notifications to output_dir instead of sending them.")
    output_dir: str = Field(default="out/metric_alerts", description="Folder for dry-run payloads.")
    cron_schedule: Optional[str] = Field(default=None, description="Also evaluate on this cron (a job running only the check), e.g. '*/30 * * * *'.")
    timezone: str = Field(default="UTC", description="Schedule timezone.")
    schedule_default_status: Literal["RUNNING", "STOPPED"] = Field(default="STOPPED", description="Whether the schedule starts on.")
    evaluate_on_asset_update: bool = Field(default=False, description="Evaluate after any materialization of the asset made without its checks "
                                                                      "(an automation condition; needs the automation sensor on).")
    description: Optional[str] = Field(default=None, description="Check description.")

    @model_validator(mode="after")
    def _check(self):
        if self.condition != "no_data" and self.threshold is None:
            raise ValueError(f"condition {self.condition} needs a threshold")
        if self.agg != "count" and not self.value and not self.sql:
            raise ValueError(f"agg {self.agg} needs value (the column)")
        if self.period and not self.time_column:
            raise ValueError("period needs time_column")
        if self.slack and not (self.slack.webhook_url_env_var or (self.slack.bot_token_env_var and self.slack.channel)):
            raise ValueError("slack: set webhook_url_env_var, or bot_token_env_var + channel")
        if self.email and self.email.provider == "smtp" and not self.email.smtp_host:
            raise ValueError("email provider smtp needs smtp_host")
        return self

    def compute(self, rows: List[Dict[str, Any]], now: Optional[datetime] = None) -> Dict[str, Any]:
        """The metric this period (and the period before, with a period): {value, previous, rows, previous_rows}."""
        rows = filter_rows(rows, filters=self.filters, search=self.search, ranges=self.ranges)
        cur, prev = rows, None
        if self.period and self.time_column:
            cur, prev = period_windows(rows, self.time_column, self.period, self.anchor, now)
        fn = (lambda rs: sql_metric(rs, self.sql) if rs else None) if self.sql else (lambda rs: aggregate(rs, self.agg, self.value, self.where))
        return {"value": fn(cur), "previous": fn(prev) if prev is not None else None, "rows": len(cur),
                "previous_rows": len(prev) if prev is not None else None}

    def evaluate(self, rows: List[Dict[str, Any]], history: List[Dict[str, Any]], log: Any,
                 now: Optional[datetime] = None) -> Tuple[bool, Dict[str, Any], str]:
        """(passed, metadata, description) for one evaluation; sends the notification it calls for."""
        now = now or datetime.now(timezone.utc)
        label = self.label or self.check_name
        m = self.compute(rows, now)
        last = history[0] if history else None
        previous = m["previous"]
        if previous is None and not self.period and last is not None:
            previous = last.get("alert_value")
        crossed, change = evaluate_condition(self.condition, self.threshold, m["value"], previous, m["rows"])
        state, note = decide(crossed, last, now, self.cooldown_minutes, self.notify_on_recovery)
        t = self.threshold
        cond = _COND_TEXT[self.condition].format(t=format_value(t, self.format, self.currency) if self.condition in ("above", "below") else (f"{t:g}" if t is not None else ""))
        value_text = "no data" if m["value"] is None else format_value(m["value"], self.format, self.currency)
        link = None
        if self.dashboard_url:
            start = (now - timedelta(days=_PERIOD_DAYS[self.period])).date().isoformat() if self.period and self.anchor == "now" else None
            link = dashboard_link(self.dashboard_url, self.filters, self.search, self.ranges, start)
        facts = [("Value", value_text)]
        if previous is not None:
            facts.append(("Previous" + (f" {self.period}" if self.period else ""), format_value(previous, self.format, self.currency)))
        if change is not None:
            facts.append(("Change", f"{change:+.1f}%" if self.condition.startswith("pct_") else format_value(change, self.format, self.currency)))
        facts.append(("Rows", f"{m['rows']:,}" + (f" (last {self.period})" if self.period else "")))
        flt = " · ".join(f"{c}: {', '.join(map(str, _as_list(v)))}" for c, v in (self.filters or {}).items())
        if flt:
            facts.append(("Filters", flt))
        sent: List[Dict[str, Any]] = []
        notified_at = last.get("alert_last_notified_at") if last else None
        if note:
            title, body = alert_text(note, label, value_text, cond, link, "")
            sent = send_notifications(kind=note, title=title, body=body, facts=facts, link=link, link_label=self.link_label,
                                      email=self.email, slack=self.slack, teams=self.teams, dry_run=self.dry_run,
                                      out_dir=self.output_dir, log=log)
            if any(s["ok"] for s in sent) or not sent:
                notified_at = now.isoformat()
        md = {
            "alert_state": state,
            "alert_value": m["value"],
            "alert_previous": previous,
            "alert_rows": m["rows"],
            "alert_condition": cond,
            "alert_notification": note or "none",
            "alert_last_notified_at": notified_at or "",
            "alert_channels": sent,
        }
        if link:
            md["dashboard"] = link
        desc = f"{label} = {value_text} ({cond}): " + ("crossed" if crossed else "ok")
        return (not crossed), md, desc

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        key = dg.AssetKey.from_user_string(self.asset_key)
        component = self
        extra = {}
        if self.evaluate_on_asset_update:
            extra["automation_condition"] = dg.AutomationCondition.any_deps_updated()

        @dg.asset_check(asset=key, name=self.check_name, blocking=self.blocking, **extra,
                        description=self.description or f"Alerts when {self.label or self.check_name} is {_COND_TEXT[self.condition].format(t=self.threshold)}.")
        def _alert(context: dg.AssetCheckExecutionContext, rows) -> dg.AssetCheckResult:
            check_key = dg.AssetCheckKey(key, component.check_name)
            history = previous_results(context.instance, check_key)
            passed, md, desc = component.evaluate(to_records(rows), history, context.log)
            meta = {k: (dg.MetadataValue.json(v) if isinstance(v, (list, dict)) else dg.MetadataValue.url(v) if k == "dashboard" else v)
                    for k, v in md.items() if v is not None}
            return dg.AssetCheckResult(passed=passed, severity=dg.AssetCheckSeverity(component.severity), metadata=meta, description=desc)

        jobs, schedules = [], []
        if self.cron_schedule:
            job = dg.define_asset_job(f"{self.check_name}_job", selection=dg.AssetSelection.checks(dg.AssetCheckKey(key, self.check_name)))
            jobs.append(job)
            schedules.append(dg.ScheduleDefinition(
                name=f"{self.check_name}_schedule", cron_schedule=self.cron_schedule, job=job, execution_timezone=self.timezone,
                default_status=dg.DefaultScheduleStatus.RUNNING if self.schedule_default_status == "RUNNING" else dg.DefaultScheduleStatus.STOPPED))
        return dg.Definitions(asset_checks=[_alert], jobs=jobs, schedules=schedules)
