"""Failure alert sensor: notifies Slack, Microsoft Teams and / or email when a watched asset fails to materialize or a
watched asset check fails, and optionally again when it recovers.

It is what the monitor sites' "Notify me" button writes: one small defs.yaml per subscription, opened as a pull request,
so who gets told about what is reviewed and lives in the repo. It works just as well written by hand.

How it decides, on each tick, from the runs that finished (SUCCESS or FAILURE) since its cursor, oldest first:

- an asset in `assets` **fails** when a failed run planned to materialize it and didn't; it **recovers** when a later run
  materializes it;
- a check in `checks` **fails** when an evaluation doesn't pass (WARN-severity ones only with `include_warnings`), or when a
  failed run planned to evaluate it and never did (the check errored); it **recovers** when a later evaluation passes.

One notification goes out when a target starts failing; a target that keeps failing doesn't send again until it has recovered
(`notify_on_recovery` sends that one too). Which targets are failing is kept in the sensor cursor. The first tick only sets the
cursor: runs from before the sensor started never alert.

The runs are read from the instance, so it sees every code location of the deployment (in Dagster+, the watched assets don't
have to be in the same code location as this sensor). Every secret is an env var NAME read at run time. `dry_run: true`
writes the would-be payloads to `output_dir` and sends nothing.
"""
import json
import os
import re
import smtplib
from datetime import datetime, timezone
from email.message import EmailMessage
from typing import Any, Callable, Dict, Iterable, List, Literal, Optional, Tuple
from urllib.parse import urlsplit

import dagster as dg
from pydantic import Field, model_validator

ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


# ---------------------------------------------------------------------------- notification targets
# Same field names as metric_threshold_alert and scheduled_report_delivery, so a channel block can be copied between them.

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


def _env(name: Optional[str], what: str) -> str:
    v = os.environ.get(name or "")
    if not v:
        raise RuntimeError(f"{what}: env var {name!r} is not set")
    return v


def _post_json(url: str, payload: Dict[str, Any], headers: Optional[Dict[str, str]] = None) -> Any:
    import requests
    r = requests.post(url, json=payload, headers=headers or {}, timeout=30)
    if r.status_code >= 400:
        raise RuntimeError(f"POST {urlsplit(url).netloc}{urlsplit(url).path} -> HTTP {r.status_code}: {r.text[:300]}")
    try:
        return r.json()
    except ValueError:
        return r.text


def send_notifications(*, kind: str, title: str, body: str, facts: List[Tuple[str, str]], link: Optional[str], link_label: str,
                       email: Optional[EmailTarget], slack: Optional[SlackTarget], teams: Optional[TeamsTarget],
                       dry_run: bool, out_dir: Optional[str], log: Any) -> List[Dict[str, Any]]:
    """Send one notification to every configured channel. A channel that fails is logged and reported, never raised."""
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
        except Exception as e:  # noqa: BLE001 - one channel failing must not stop the others or the sensor
            log.warning(f"{channel} notification failed: {e}")
            sent.append({"channel": channel, "ok": False, "error": str(e)[:500]})

    if slack:
        def _slack():
            prefix = f"{slack.mention} " if slack.mention and kind != "recovery" else ""
            blocks = [{"type": "section", "text": {"type": "mrkdwn", "text": f"{prefix}*{title}*\n{body}"}}]
            for i in range(0, len(facts), 10):   # Slack allows 10 fields per section
                blocks.append({"type": "section", "fields": [{"type": "mrkdwn", "text": f"*{k}*\n{v}"} for k, v in facts[i:i + 10]]})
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
                    raise RuntimeError(f"Slack chat.postMessage: {res.get('error')}")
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


# ---------------------------------------------------------------------------- what happened in a run

def launched_by(tags: Dict[str, str]) -> str:
    """What launched a run, in words, from its tags: a retry, a schedule, a sensor, a backfill, or a person."""
    if tags.get("dagster/parent_run_id"):
        return "retry of " + tags["dagster/parent_run_id"][:8]
    if tags.get("dagster/schedule_name"):
        return "schedule " + tags["dagster/schedule_name"]
    if tags.get("dagster/sensor_name"):
        return "sensor " + tags["dagster/sensor_name"]
    if tags.get("dagster/backfill"):
        return "backfill " + tags["dagster/backfill"]
    if tags.get("user"):
        return tags["user"]
    return "manual" if tags.get("dagster/from_ui") else "unknown"


def _short(value: Any, limit: int = 200) -> str:
    """A metadata value as one short line of text."""
    v = getattr(value, "value", value)
    if isinstance(v, (dict, list)):
        try:
            v = json.dumps(v, default=str, separators=(",", ":"))
        except (TypeError, ValueError):
            v = str(v)
    text = " ".join(str(v).split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def outcomes_of_run(status: str, events: Iterable[Any], assets: set, checks: set, include_warnings: bool,
                    details_max_metadata: Optional[int] = None, run_partition: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """{target: {"ok": bool, "why": str}} for the watched targets a finished run touched.

    `events` are the run's event log entries (anything with .dagster_event). Targets: asset keys as "a/b", checks as
    "a/b:check_name". `status` is the run's status name (SUCCESS / FAILURE).

    With `details_max_metadata` set (include_check_details), each outcome also gets "details": {"partition": key or None,
    "metadata": [(name, text), ...]} -- up to that many entries of the check evaluation's own metadata."""
    want_details = details_max_metadata is not None
    planned_assets, done_assets, planned_checks, evaluated = set(), set(), set(), {}
    check_details: Dict[str, Dict[str, Any]] = {}
    error = None
    for e in events:
        de = getattr(e, "dagster_event", None)
        if de is None:
            continue
        t = de.event_type_value
        data = de.event_specific_data
        if t == "ASSET_MATERIALIZATION_PLANNED":
            k = getattr(data, "asset_key", None)
            if k is not None:
                planned_assets.add(k.to_user_string())
        elif t == "ASSET_MATERIALIZATION":
            k = de.asset_key
            if k is not None:
                done_assets.add(k.to_user_string())
        elif t == "ASSET_CHECK_EVALUATION_PLANNED":
            k = getattr(data, "asset_check_key", None) or (dg.AssetCheckKey(data.asset_key, data.check_name) if data else None)
            if k is not None:
                planned_checks.add(f"{k.asset_key.to_user_string()}:{k.name}")
        elif t == "ASSET_CHECK_EVALUATION":
            target = f"{data.asset_key.to_user_string()}:{data.check_name}"
            sev = getattr(getattr(data, "severity", None), "value", None) or "ERROR"
            evaluated[target] = (bool(data.passed), sev)
            if want_details:
                meta = list((getattr(data, "metadata", None) or {}).items())[: max(0, details_max_metadata)]
                check_details[target] = {"partition": getattr(data, "partition", None) or run_partition,
                                         "metadata": [(str(k), _short(v)) for k, v in meta]}
        elif t in ("STEP_FAILURE", "RUN_FAILURE") and error is None:
            err = getattr(data, "error", None)
            while err is not None and getattr(err, "cause", None) is not None:   # the root cause, not the step wrapper
                err = err.cause
            msg = getattr(err, "message", None) if err is not None else None
            if msg:
                error = msg.strip().splitlines()[0][:300]
    out: Dict[str, Dict[str, Any]] = {}
    for a in assets:
        if a in done_assets:
            out[a] = {"ok": True, "why": "materialized"}
        elif a in planned_assets and status == "FAILURE":
            out[a] = {"ok": False, "why": error or "the run failed before materializing it"}
    for c in checks:
        if c in evaluated:
            passed, sev = evaluated[c]
            if passed:
                out[c] = {"ok": True, "why": "passed"}
            elif sev == "WARN" and not include_warnings:
                continue
            else:
                out[c] = {"ok": False, "why": f"failed ({sev})"}
        elif c in planned_checks and status == "FAILURE":
            out[c] = {"ok": False, "why": error or "the run failed before the check ran (errored)"}
    if want_details:
        for target, o in out.items():
            o["details"] = check_details.get(target) or {"partition": run_partition, "metadata": []}
    return out


def step(cursor: Dict[str, Any], runs: List[Dict[str, Any]], notify_on_recovery: bool) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Advance the cursor over finished runs (oldest first). Each run: {run_id, status, ts, tags, job, outcomes}.
    Returns (new cursor, notifications to send)."""
    failing = dict(cursor.get("failing") or {})
    after = float(cursor.get("after") or 0)
    notes: List[Dict[str, Any]] = []
    for r in runs:
        after = max(after, float(r["ts"]))
        for target, o in sorted(r["outcomes"].items()):
            if not o["ok"] and target not in failing:
                failing[target] = {"since": r["ts"], "run_id": r["run_id"]}
                notes.append({"kind": "alert", "target": target, "run": r, "why": o["why"],
                              **({"details": o["details"]} if o.get("details") else {})})
            elif o["ok"] and target in failing:
                began = failing.pop(target)
                if notify_on_recovery:
                    notes.append({"kind": "recovery", "target": target, "run": r, "why": o["why"], "since": began.get("since"),
                                  **({"details": o["details"]} if o.get("details") else {})})
    return {"after": after, "failing": failing}, notes


def _dur(seconds: float) -> str:
    s = int(max(0, seconds))
    if s < 3600:
        return f"{s // 60}m {s % 60}s"
    if s < 86400:
        return f"{s // 3600}h {(s % 3600) // 60}m"
    return f"{s // 86400}d {(s % 86400) // 3600}h"


def message(note: Dict[str, Any], ui_url: Optional[str], label: Optional[str]) -> Dict[str, Any]:
    r, target = note["run"], note["target"]
    is_check = ":" in target
    what = (f"check {target.split(':', 1)[1]} on {target.split(':', 1)[0]}" if is_check else f"asset {target}")
    name = label or what
    if note["kind"] == "alert":
        title = f"🔴 {name} failed"
        body = f"{what[0].upper() + what[1:]} failed in run {r['run_id'][:8]}: {note['why']}"
    else:
        took = f" after {_dur(float(r['ts']) - float(note['since']))}" if note.get("since") else ""
        title = f"✅ {name} recovered"
        body = f"{what[0].upper() + what[1:]} {note['why']} in run {r['run_id'][:8]}{took}."
    facts = [("Run", r["run_id"][:8]), ("Status", r["status"]), ("Launched by", launched_by(r.get("tags") or {}))]
    if r.get("job"):
        facts.insert(1, ("Job", r["job"]))
    details = note.get("details")
    if details:   # include_check_details
        if is_check:
            facts.append(("Check", target.split(":", 1)[1]))
        if details.get("partition"):
            facts.append(("Partition", str(details["partition"])))
        facts.extend((str(k), str(v)) for k, v in details.get("metadata") or [])
    link = f"{ui_url.rstrip('/')}/runs/{r['run_id']}" if ui_url else None
    return {"kind": note["kind"], "title": title, "body": body, "facts": facts, "link": link}


# ---------------------------------------------------------------------------- the component

class FailureAlertSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """A sensor that notifies Slack, Teams or email when watched assets fail to materialize or watched asset checks fail, and
    optionally when they recover. What the monitor sites' Notify me button writes."""

    sensor_name: str = Field(description="Unique sensor name, e.g. notify_orders_failures.")
    assets: Optional[List[str]] = Field(default=None, description="Asset keys to watch, slash-separated (e.g. raw/orders).")
    checks: Optional[List[str]] = Field(default=None, description="Asset checks to watch, as <asset key>:<check name> (e.g. raw/orders:not_null_id).")
    label: Optional[str] = Field(default=None, description="Name used in messages instead of the asset or check (e.g. Orders sync).")
    include_warnings: bool = Field(default=False, description="Also alert on checks that fail with WARN severity.")
    include_check_details: bool = Field(default=False, description="Add the check name, the partition key and the first "
                                        "check_details_max_metadata entries of the check evaluation's metadata to each message "
                                        "(assets get the partition key).")
    check_details_max_metadata: int = Field(default=5, ge=0, le=20, description="With include_check_details: how many metadata "
                                            "entries of the check evaluation to show.")
    notify_on_recovery: bool = Field(default=False, description="Also notify when a failing target succeeds again.")
    ui_url: Optional[str] = Field(default=None, description="Dagster UI base for run links, e.g. https://my-org.dagster.cloud/prod.")
    requested_by: Optional[str] = Field(default=None, description="Who asked for this subscription (shown in the sensor description).")
    email: Optional[EmailTarget] = Field(default=None, description="Send an email.")
    slack: Optional[SlackTarget] = Field(default=None, description="Post to Slack (webhook, or bot token + channel).")
    teams: Optional[TeamsTarget] = Field(default=None, description="Post to a Microsoft Teams channel.")
    dry_run: bool = Field(default=False, description="Write the payloads to output_dir instead of sending.")
    output_dir: Optional[str] = Field(default=None, description="Where dry_run writes payloads.")
    runs_per_tick: int = Field(default=50, ge=1, le=500, description="Finished runs read per tick (the rest are read on the next ticks).")
    minimum_interval_seconds: int = Field(default=60, ge=30, description="Seconds between ticks.")
    default_status: Literal["running", "stopped"] = Field(default="running", description="Whether the sensor starts running when deployed. "
                                                          "Running by default: merging the subscription is the opt-in.")

    @model_validator(mode="after")
    def _check(self):
        if not (self.assets or self.checks):
            raise ValueError("set assets and / or checks to watch")
        for c in self.checks or []:
            if ":" not in c or not c.split(":", 1)[1]:
                raise ValueError(f"checks: {c!r} must be <asset key>:<check name>")
        if not (self.email or self.slack or self.teams):
            raise ValueError("set at least one of email, slack, teams")
        if self.slack and not (self.slack.webhook_url_env_var or (self.slack.bot_token_env_var and self.slack.channel)):
            raise ValueError("slack: set webhook_url_env_var, or bot_token_env_var + channel")
        if self.email and self.email.provider == "smtp" and not self.email.smtp_host:
            raise ValueError("email: smtp needs smtp_host")
        for target in (self.email, self.slack, self.teams):
            for k, v in (target.model_dump() if target else {}).items():
                if k.endswith("_env_var") and v and not ENV_NAME.match(v):
                    raise ValueError(f"{k} must name an environment variable, not hold a secret")
        if self.dry_run and not self.output_dir:
            raise ValueError("dry_run needs output_dir")
        return self

    def _targets(self) -> Tuple[set, set]:
        assets = {dg.AssetKey.from_user_string(a).to_user_string() for a in (self.assets or [])}
        checks = set()
        for c in self.checks or []:
            a, n = c.rsplit(":", 1)
            checks.add(f"{dg.AssetKey.from_user_string(a).to_user_string()}:{n}")
        return assets, checks

    def tick(self, instance: Any, cursor: Optional[str], log: Any, now: Optional[float] = None) -> Tuple[str, List[Dict[str, Any]]]:
        """One sensor tick against an instance: (new cursor, [{message, sent}])."""
        now = now if now is not None else datetime.now(timezone.utc).timestamp()
        if not cursor:
            return json.dumps({"after": now, "failing": {}}), []
        cur = json.loads(cursor)
        records = instance.get_run_records(
            filters=dg.RunsFilter(statuses=[dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE],
                                  updated_after=datetime.fromtimestamp(float(cur.get("after") or 0), tz=timezone.utc)),
            limit=self.runs_per_tick, ascending=True)
        assets, checks = self._targets()
        runs = []
        for rec in records:
            run = rec.dagster_run
            ts = rec.update_timestamp.timestamp() if rec.update_timestamp else now
            if ts <= float(cur.get("after") or 0):
                continue
            events = instance.all_logs(run.run_id)
            outcomes = outcomes_of_run(run.status.value, events, assets, checks, self.include_warnings,
                                       details_max_metadata=self.check_details_max_metadata if self.include_check_details else None,
                                       run_partition=(run.tags or {}).get("dagster/partition"))
            runs.append({"run_id": run.run_id, "status": run.status.value, "ts": ts, "tags": dict(run.tags or {}),
                         "job": None if run.job_name.startswith("__ASSET_JOB") else run.job_name, "outcomes": outcomes})
        new_cur, notes = step(cur, runs, self.notify_on_recovery)
        results = []
        for n in notes:
            m = message(n, self.ui_url, self.label)
            sent = send_notifications(kind=m["kind"], title=m["title"], body=m["body"], facts=m["facts"], link=m["link"],
                                      link_label="Open the run", email=self.email, slack=self.slack, teams=self.teams,
                                      dry_run=self.dry_run, out_dir=self.output_dir, log=log)
            log.info(f"{m['title']}: {', '.join(s['channel'] + (' ok' if s['ok'] else ' failed') for s in sent)}")
            results.append({"message": m, "sent": sent})
        return json.dumps(new_cur), results

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        watched = ", ".join((self.assets or []) + (self.checks or []))
        desc = f"Notifies when {watched} fails" + (" or recovers" if self.notify_on_recovery else "") + \
               (f". Requested by {self.requested_by}." if self.requested_by else ".")

        @dg.sensor(name=self.sensor_name, minimum_interval_seconds=self.minimum_interval_seconds, description=desc,
                   default_status=dg.DefaultSensorStatus.RUNNING if self.default_status == "running" else dg.DefaultSensorStatus.STOPPED)
        def _sensor(context: dg.SensorEvaluationContext):
            new_cursor, results = component.tick(context.instance, context.cursor, context.log)
            if not results:
                return dg.SensorResult(cursor=new_cursor, skip_reason=dg.SkipReason("no new failures or recoveries"))
            return dg.SensorResult(cursor=new_cursor)

        return dg.Definitions(sensors=[_sensor])
