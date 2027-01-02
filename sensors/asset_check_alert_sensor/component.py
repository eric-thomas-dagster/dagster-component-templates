"""AssetCheckAlertSensorComponent: alert on INDIVIDUAL asset checks, by name.

Dagster+ alert policies target assets (all / one key / a selection) and then alert on every check of those assets, so a
team can't page on just the one check that matters (a revenue reconciliation, say) without the noise of the asset's other
checks. This sensor is that missing filter: `rules` pick checks by `<asset key>:<check name>` (globs allowed, e.g.
`orders:revenue_*` or `*:not_null_*`) and route them to Slack, Microsoft Teams, PagerDuty (Events v2) or a generic webhook.

How it reads: ASSET_CHECK_EVALUATION and ASSET_CHECK_EVALUATION_PLANNED events from the instance's event log, incrementally,
after a storage-id cursor (two indexed queries per tick, whatever the number of checks -- no per-check polling). Both
streams are processed in storage-id order up to a common horizon, so a partial batch never reorders them.

  - failed_error / failed_warn: an evaluation that did not pass, by its severity.
  - execution_failure: a check that was planned in a run that then FAILED without evaluating it (the check raised, or
    its asset step failed first) -- the same rule Dagster uses for an "Execution failed" check. A planned check is held
    in the cursor until its run finishes. Each tick reads planned events, then the status of the runs involved (one
    query), then evaluations: a run already finished when its status is read wrote every evaluation before that, so an
    evaluation written just before the run finished is never mistaken for a failure.
  - passed (or a failed severity the rule doesn't alert on): the check is OK -- a recovery when it was failing.

Noise control (state kept in the JSON cursor, bounded by `max_tracked_failures`): one alert when a check starts failing,
optionally again every `realert_after_minutes` while failing evaluations keep arriving, optionally a recovery notice, and
partitions either tracked one by one (`per_partition`) or rolled up into one alert per check (`rollup`). PagerDuty
triggers with dedup_key `dagster-check:<asset>:<check>[:<partition>]` and resolves on recovery.

The first tick only sets the cursor: evaluations from before the sensor started never alert. Every secret is an env var
NAME, read when a message is sent; build_defs needs none of them. `dry_run` logs the would-be payloads and sends nothing.
"""
import fnmatch
import hashlib
import json
import os
import re
import time
from typing import Any, Dict, List, Literal, Optional, Tuple
from urllib.parse import quote, urlparse, urlsplit

import dagster as dg
from pydantic import Field, model_validator

ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
CONDITIONS = ("failed_error", "failed_warn", "execution_failure")
_DEPLOYMENT_ENV = "DAGSTER_CLOUD_DEPLOYMENT_NAME"
_MAX_ROLLUP_PARTITIONS = 50
_CURSOR_VERSION = 1


def _now() -> float:
    """Current time (a function so tests can move the clock)."""
    return time.time()


# ---------------------------------------------------------------------------- destinations
# Slack / Teams blocks use the same field names as failure_alert_sensor, metric_threshold_alert and
# scheduled_report_delivery, so a channel block can be copied between them.

class SlackTarget(dg.Model):
    webhook_url_env_var: Optional[str] = Field(default=None, description="Env var with an incoming-webhook URL.",
                                               json_schema_extra={"ui:widget": "env_var"})
    bot_token_env_var: Optional[str] = Field(default=None, description="Or: env var with a bot token (chat:write) to post to channel.",
                                             json_schema_extra={"ui:widget": "env_var"})
    channel: Optional[str] = Field(default=None, description="Bot token: channel ID.")
    mention: Optional[str] = Field(default=None, description="Prefix alerts (not recoveries) with a mention, e.g. <!here> or <@U0123>.")


class TeamsTarget(dg.Model):
    webhook_url_env_var: Optional[str] = Field(default=None, description="Env var with a Teams Workflows / incoming-webhook URL.",
                                     json_schema_extra={"ui:widget": "env_var"})


class PagerDutyTarget(dg.Model):
    routing_key_env_var: str = Field(description="Env var with the PagerDuty Events API v2 routing (integration) key.",
                                     json_schema_extra={"ui:widget": "env_var"})
    severity: Optional[Literal["critical", "error", "warning", "info"]] = Field(
        default=None, description="PagerDuty severity. Unset: error for ERROR failures and execution failures, warning for WARN failures.")
    resolve_on_recovery: bool = Field(default=True, description="Resolve the incident (same dedup_key) when the check passes again.")
    source: str = Field(default="dagster", description="The payload's source field.")


class WebhookTarget(dg.Model):
    url_env_var: str = Field(description="Env var with the URL to POST a JSON event to.", json_schema_extra={"ui:widget": "env_var"})
    authorization_env_var: Optional[str] = Field(default=None, description="Env var whose value is sent as the Authorization header (e.g. 'Bearer ...').",
                                                 json_schema_extra={"ui:widget": "env_var"})


class CheckAlertRule(dg.Model):
    name: Optional[str] = Field(default=None, description="Rule name, shown in messages. Also keys the rule's state in the cursor: "
                                "unset uses a hash of `checks`, so editing `checks` of an unnamed rule starts its state over.")
    checks: List[str] = Field(description="Check selectors, <asset key>:<check name>, globs allowed: raw/orders:revenue_reconciliation, "
                              "orders:revenue_*, *:not_null_*. The asset key is slash-separated.")
    exclude_checks: Optional[List[str]] = Field(default=None, description="Selectors to leave out of this rule (e.g. a catch-all rule that "
                                                "skips the checks another rule pages on).")
    alert_on: List[Literal["failed_error", "failed_warn", "execution_failure"]] = Field(
        default_factory=lambda: ["failed_error", "execution_failure"],
        description="What counts as failing: failed_error (failed, severity ERROR), failed_warn (failed, severity WARN), "
                    "execution_failure (planned in a run that failed without evaluating it). Anything else is OK.")
    partition_mode: Literal["per_partition", "rollup"] = Field(
        default="per_partition", description="per_partition: each partition fails, alerts and recovers on its own (PagerDuty dedup_key "
        "per partition). rollup: one alert per check while any partition fails; recovers when all failing partitions pass.")
    notify_on_recovery: bool = Field(default=False, description="Send a recovery message to Slack / Teams / webhook when a failing check "
                                     "passes again. (PagerDuty resolves per its own resolve_on_recovery.)")
    realert_after_minutes: Optional[float] = Field(default=None, description="While a check keeps failing, alert again on the next "
                                                   "failing evaluation once this many minutes passed since the last alert. Unset: alert once.")
    slack: Optional[SlackTarget] = Field(default=None, description="Post to Slack (webhook, or bot token + channel).")
    teams: Optional[TeamsTarget] = Field(default=None, description="Post to a Microsoft Teams channel.")
    pagerduty: Optional[PagerDutyTarget] = Field(default=None, description="Trigger (and resolve) PagerDuty incidents via Events API v2.")
    webhook: Optional[WebhookTarget] = Field(default=None, description="POST a JSON event to a URL.")


# ---------------------------------------------------------------------------- helpers

def _env(name: Optional[str], what: str) -> str:
    v = os.environ.get(name or "")
    if not v:
        raise RuntimeError(f"{what}: env var {name!r} is not set")
    return v


def _post_json(url: str, payload: Dict[str, Any], headers: Optional[Dict[str, str]] = None) -> Any:
    import requests
    r = requests.post(url, json=payload, headers=headers or {}, timeout=30)
    if r.status_code >= 400:
        # Never echo the URL's query string (webhook URLs carry their secret in the path/query): host + path only.
        raise RuntimeError(f"POST {urlsplit(url).netloc} -> HTTP {r.status_code}: {str(getattr(r, 'text', ''))[:300]}")
    try:
        return r.json()
    except ValueError:
        return getattr(r, "text", "")


def _short(value: Any, limit: int = 200) -> str:
    """A metadata value as one short line of text."""
    v = getattr(value, "value", value)
    if isinstance(v, (dict, list)):
        try:
            v = json.dumps(v, default=str, separators=(",", ":"))
        except (TypeError, ValueError):
            v = str(v)
    text = " ".join(str(v).split())
    return text if len(text) <= limit else text[: max(1, limit - 1)] + "…"


def _split_selector(sel: str) -> Tuple[str, str]:
    asset, _, check = sel.strip().rpartition(":")
    return asset.strip(), check.strip()


def _matches(target_asset: str, check_name: str, selectors: List[str]) -> bool:
    for sel in selectors:
        a, c = _split_selector(sel)
        if fnmatch.fnmatchcase(target_asset, a) and fnmatch.fnmatchcase(check_name, c):
            return True
    return False


def _load_cursor(raw: Optional[str]) -> Dict[str, Any]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) and data.get("v") == _CURSOR_VERSION else {}


def _dedup_key(asset: str, check: str, partition: Optional[str]) -> str:
    key = f"dagster-check:{asset}:{check}" + (f":{partition}" if partition else "")
    if len(key) > 255:   # PagerDuty's limit
        key = key[:230] + ":" + hashlib.sha256(key.encode()).hexdigest()[:24]
    return key


def _resolve_ui_url(value: Optional[str], instance: Any) -> Optional[str]:
    """`auto` -> https://<org>[.<region>].dagster.cloud/<deployment> when running in Dagster+ (DAGSTER_CLOUD_DEPLOYMENT_NAME +
    instance.dagit_url, as dagster_discovery_tools / insights_custom_metrics_sync resolve it); None when that is unavailable.
    Any other value is used as given."""
    if not value:
        return None
    if value.strip().lower() != "auto":
        return value.rstrip("/")
    deployment = (os.environ.get(_DEPLOYMENT_ENV) or "").strip()
    if not deployment:
        return None
    try:
        u = urlparse(str(instance.dagit_url or ""))
    except Exception:  # noqa: BLE001 - OSS instance / token without an org: no link, not an error
        return None
    if u.scheme != "https" or not u.hostname:
        return None
    return f"https://{u.netloc}/{deployment}"


def check_url(base: Optional[str], asset: str, check: str) -> Optional[str]:
    if not base:
        return None
    return f"{base}/assets/{asset}?view=checks&checkDetail={quote(check, safe='')}"


# ---------------------------------------------------------------------------- state machine (pure)

def rule_id(rule: CheckAlertRule) -> str:
    return rule.name or ("r" + hashlib.sha256(json.dumps(sorted(rule.checks)).encode()).hexdigest()[:8])


def transition(rule: CheckAlertRule, rid: str, ev: Dict[str, Any], failing: Dict[str, Any], now: float) -> Optional[Dict[str, Any]]:
    """Apply one observation `ev` ({target, partition, condition, ...}) to a rule's failing-state; return a note
    ({kind: alert | realert | recovery, ...}) when something should be sent, else None. `failing` is mutated."""
    is_fail = ev["condition"] in rule.alert_on
    part = ev.get("partition") or ""
    if rule.partition_mode == "per_partition":
        key = f"{rid}|{ev['target']}|{part}"
        st = failing.get(key)
        if is_fail:
            if st is None:
                failing[key] = {"since": now, "last": now}
                return {"kind": "alert", "ev": ev, "partitions": [part] if part else []}
            if rule.realert_after_minutes and now - float(st.get("last", 0)) >= rule.realert_after_minutes * 60:
                st["last"] = now
                return {"kind": "realert", "ev": ev, "since": st.get("since"), "partitions": [part] if part else []}
            return None
        if st is not None:
            failing.pop(key)
            return {"kind": "recovery", "ev": ev, "since": st.get("since"), "partitions": [part] if part else []}
        return None
    # rollup: one state per check, holding the failing partitions
    key = f"{rid}|{ev['target']}"
    st = failing.get(key)
    if is_fail:
        if st is None:
            failing[key] = {"since": now, "last": now, "parts": [part]}
            return {"kind": "alert", "ev": ev, "partitions": [part] if part else []}
        parts = st.setdefault("parts", [])
        if part not in parts and len(parts) < _MAX_ROLLUP_PARTITIONS:
            parts.append(part)
        if rule.realert_after_minutes and now - float(st.get("last", 0)) >= rule.realert_after_minutes * 60:
            st["last"] = now
            return {"kind": "realert", "ev": ev, "since": st.get("since"), "partitions": [p for p in parts if p]}
        return None
    if st is None:
        return None
    parts = st.get("parts") or []
    if part in parts:
        parts.remove(part)
    elif not part:   # an unpartitioned pass clears the check
        parts.clear()
    if parts:
        return None
    failing.pop(key)
    return {"kind": "recovery", "ev": ev, "since": st.get("since"), "partitions": [part] if part else []}


def _dur(seconds: float) -> str:
    s = int(max(0, seconds))
    if s < 3600:
        return f"{s // 60}m {s % 60}s"
    if s < 86400:
        return f"{s // 3600}h {(s % 3600) // 60}m"
    return f"{s // 86400}d {(s % 86400) // 3600}h"


def build_message(rule: CheckAlertRule, rid: str, note: Dict[str, Any], ui_url: Optional[str], now: float) -> Dict[str, Any]:
    ev, kind = note["ev"], note["kind"]
    asset, check = ev["asset"], ev["check"]
    parts = note.get("partitions") or []
    where = f" [{', '.join(parts[:5])}{' +' + str(len(parts) - 5) if len(parts) > 5 else ''}]" if parts else ""
    run = (ev.get("run_id") or "")[:8]
    if kind == "recovery":
        took = f" after {_dur(now - float(note['since']))}" if note.get("since") else ""
        title = f"✅ Asset check recovered: {asset}:{check}{where}"
        body = f"Check {check} on {asset} passes again{took}."
    else:
        prefix = "🔴 Asset check still failing" if kind == "realert" else "🔴 Asset check failed"
        title = f"{prefix}: {asset}:{check}{where}"
        if ev["condition"] == "execution_failure":
            body = f"Check {check} on {asset} failed to execute: run {run} failed before the check produced a result."
        else:
            body = f"Check {check} on {asset} failed with severity {ev.get('severity') or 'ERROR'}."
        if ev.get("description"):
            body += f" {ev['description']}"
        if kind == "realert" and note.get("since"):
            body += f" Failing for {_dur(now - float(note['since']))}."
    facts: List[Tuple[str, str]] = [("Asset", asset), ("Check", check)]
    if kind != "recovery":
        facts.append(("Severity", "execution failure" if ev["condition"] == "execution_failure" else str(ev.get("severity") or "ERROR")))
    if parts:
        facts.append(("Partition" if len(parts) == 1 else "Partitions", ", ".join(parts[:10]) + (" ..." if len(parts) > 10 else "")))
    if run:
        facts.append(("Run", run))
    facts.append(("Rule", rule.name or rid))
    facts.extend((str(k), str(v)) for k, v in ev.get("metadata") or [])
    return {"kind": kind, "title": title[:300], "body": body[:3000], "facts": facts, "link": check_url(ui_url, asset, check),
            "asset": asset, "check": check, "partitions": parts, "condition": ev["condition"], "severity": ev.get("severity"),
            "run_id": ev.get("run_id") or None, "description": ev.get("description"), "metadata": dict(ev.get("metadata") or []),
            "rule": rule.name or rid}


def build_payloads(rule: CheckAlertRule, msg: Dict[str, Any]) -> List[Tuple[str, Dict[str, Any]]]:
    """[(destination, payload)] for one message -- no secrets in them (resolved when sending)."""
    kind, title, body, facts, link = msg["kind"], msg["title"], msg["body"], msg["facts"], msg["link"]
    out: List[Tuple[str, Dict[str, Any]]] = []
    chat = kind != "recovery" or rule.notify_on_recovery
    if rule.slack and chat:
        prefix = f"{rule.slack.mention} " if rule.slack.mention and kind != "recovery" else ""
        blocks: List[Dict[str, Any]] = [{"type": "section", "text": {"type": "mrkdwn", "text": f"{prefix}*{title}*\n{body}"}}]
        for i in range(0, len(facts), 10):   # Slack allows 10 fields per section
            blocks.append({"type": "section", "fields": [{"type": "mrkdwn", "text": f"*{k}*\n{v}"} for k, v in facts[i:i + 10]]})
        if link:
            blocks.append({"type": "actions", "elements": [{"type": "button", "text": {"type": "plain_text", "text": "Open the check"}, "url": link}]})
        use_bot = bool(rule.slack.bot_token_env_var and rule.slack.channel)
        out.append(("slack", {"text": f"{prefix}{title}: {body}", "blocks": blocks, **({"channel": rule.slack.channel} if use_bot else {})}))
    if rule.teams and chat:
        card: Dict[str, Any] = {
            "$schema": "http://adaptivecards.io/schemas/adaptive-card.json", "type": "AdaptiveCard", "version": "1.4",
            "body": [{"type": "TextBlock", "text": title, "size": "Large", "weight": "Bolder", "wrap": True,
                      "color": "Good" if kind == "recovery" else "Attention"},
                     {"type": "TextBlock", "text": body, "wrap": True}]
            + ([{"type": "FactSet", "facts": [{"title": k, "value": v} for k, v in facts]}] if facts else [])}
        if link:
            card["actions"] = [{"type": "Action.OpenUrl", "title": "Open the check", "url": link}]
        out.append(("teams", {"type": "message", "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "contentUrl": None, "content": card}]}))
    if rule.pagerduty and (kind != "recovery" or rule.pagerduty.resolve_on_recovery):
        dedup = _dedup_key(msg["asset"], msg["check"], msg["partitions"][0] if rule.partition_mode == "per_partition" and msg["partitions"] else None)
        if kind == "recovery":
            out.append(("pagerduty", {"event_action": "resolve", "dedup_key": dedup}))
        else:
            sev = rule.pagerduty.severity or ("warning" if msg["condition"] == "failed_warn" else "error")
            pd: Dict[str, Any] = {
                "event_action": "trigger", "dedup_key": dedup,
                "payload": {"summary": f"{title}: {body}"[:1024], "source": rule.pagerduty.source, "severity": sev,
                            "component": msg["asset"], "group": msg["check"], "class": "asset_check",
                            "custom_details": {k: v for k, v in facts}}}
            if link:
                pd["links"] = [{"href": link, "text": "Open the check in Dagster"}]
            out.append(("pagerduty", pd))
    if rule.webhook and chat:
        event = {"recovery": "asset_check.recovered", "realert": "asset_check.still_failing"}.get(kind, "asset_check.failed")
        out.append(("webhook", {"event": event, "rule": msg["rule"], "asset_key": msg["asset"], "check_name": msg["check"],
                                "condition": msg["condition"], "severity": msg["severity"], "partitions": msg["partitions"],
                                "run_id": msg["run_id"], "description": msg["description"], "metadata": msg["metadata"],
                                "title": title, "text": body, "url": link, "timestamp": _now()}))
    return out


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


# BEGIN slack functions (inlined per component; keep copies identical, see tests/test_slack_functions.py)
class SlackError(RuntimeError):
    """Slack refused a call. `error` is Slack's own word for why, such as "channel_not_found"."""

    def __init__(self, method: str, error: str, detail: str = ""):
        self.method, self.error = method, error
        super().__init__(f"Slack {method} failed: {error}{detail}")


class SlackRateLimited(SlackError):
    """Slack asked for a longer pause than the caller is willing to wait. `retry_after` is in seconds."""

    def __init__(self, method: str, retry_after: float):
        self.retry_after = retry_after
        super().__init__(method, "ratelimited", f" (retry after {retry_after:g}s)")


class SlackFunctions:
    """What a pipeline does with Slack, the same everywhere: the Slack connection offers these, and each Slack step uses them.

    They raise SlackError when Slack says no. When Slack asks for a pause of up to `longest_wait` seconds they wait and
    try once more; for a longer one they raise SlackRateLimited. Anything else Slack's API takes can be given by name."""

    longest_wait = 30
    # Slack posts to a channel by its name, but for these it only takes the id.
    _by_id = frozenset({"conversations_history", "conversations_replies", "reactions_add", "reactions_get", "reactions_remove", "chat_update", "files_upload_v2"})
    _known_channels = {}

    def get_client(self):
        raise NotImplementedError

    def call(self, method: str, **arguments) -> dict:
        """Any method of slack_sdk's WebClient, by name."""
        import time

        arguments = {k: v for k, v in arguments.items() if v is not None}
        if method in self._by_id and arguments.get("channel"):
            arguments["channel"] = self.channel_id(arguments["channel"])
        for k in ("oldest", "latest"):
            if len(str(arguments.get(k, "")).partition(".")[2]) > 6:   # Slack finds nothing, and doesn't say why
                arguments[k] = f"{float(arguments[k]):.6f}"
        client = self.get_client()
        for attempt in (1, 2):
            headers, answer = {}, {}
            try:
                response = getattr(client, method)(**arguments)
                data = getattr(response, "data", None)
                answer = data if isinstance(data, dict) else (response or {})
                if answer.get("ok", True) and not answer.get("error"):
                    return answer
                headers = getattr(response, "headers", None) or {}
                error = answer.get("error") or "no reason given"
            except Exception as e:  # noqa: BLE001 -- slack_sdk raises for any answer that isn't ok; the answer is on the exception
                refused = getattr(e, "response", None)
                if refused is None:
                    raise
                data = getattr(refused, "data", None)
                answer = data if isinstance(data, dict) else refused if isinstance(refused, dict) else {}
                headers = getattr(refused, "headers", None) or {}
                error = "ratelimited" if getattr(refused, "status_code", None) == 429 else answer.get("error") or str(e)
            if error != "ratelimited":
                needed = answer.get("needed")
                raise SlackError(method, error, f" (the app needs the {needed} scope)" if needed else "")
            try:
                pause = float(headers.get("Retry-After") or (answer.get("response_metadata") or {}).get("retry_after") or 1)
            except (TypeError, ValueError):
                pause = 1.0
            if attempt == 2 or pause > self.longest_wait:
                raise SlackRateLimited(method, pause)
            time.sleep(pause)

    def channel_id(self, channel: str) -> str:
        """The id of a channel given by its name. An id is returned as it is. Only channels the app is in are looked at: it can't read others."""
        import re

        name = str(channel).strip().lstrip("#")
        if re.fullmatch(r"[CDGUW][A-Z0-9]*", name):
            return name
        known = (getattr(self.get_client(), "token", None), name.lower())
        if known not in self._known_channels:
            unread, cursor = "", None
            types = "public_channel,private_channel"
            while True:
                try:
                    answer = self.call("users_conversations", types=types, exclude_archived=True, limit=200, cursor=cursor)
                except SlackError as e:
                    if e.error != "missing_scope":
                        raise
                    if types == "public_channel":
                        raise SlackError("users_conversations", "missing_scope", f": to find {channel} by its name, the app needs the channels:read scope (groups:read for a private channel). Or give the channel's id.") from e
                    types, cursor, unread = "public_channel", None, " For a private channel, the app also needs the groups:read scope."
                    continue
                for c in answer.get("channels") or []:
                    if c.get("name"):
                        self._known_channels[(known[0], c["name"].lower())] = c["id"]
                cursor = (answer.get("response_metadata") or {}).get("next_cursor")
                if known in self._known_channels or not cursor:
                    break
            if known not in self._known_channels:
                raise SlackError("users_conversations", "channel_not_found", f": the app isn't in a channel called {channel}. Invite it there, or give the channel's id.{unread}")
        return self._known_channels[known]

    def same_channel(self, one: str, other: str) -> bool:
        """Whether both are the same channel, each by its name or its id."""
        try:
            return bool(one and other) and (one == other or self.channel_id(one) == self.channel_id(other))
        except SlackError:
            return False

    def post_message(self, channel: str, text: str = None, **more) -> dict:
        """Returns Slack's answer: `ts` identifies the message and `channel` is the channel's id."""
        return self.call("chat_postMessage", channel=channel, text=text, **more)

    def reply(self, channel: str, thread_ts: str, text: str = None, **more) -> dict:
        """Post in a message's thread."""
        return self.post_message(channel, text, thread_ts=thread_ts, **more)

    def update_message(self, channel: str, ts: str, text: str = None, **more) -> dict:
        return self.call("chat_update", channel=channel, ts=ts, text=text, **more)

    def iter_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = None, **more):
        """A channel's own messages (no thread replies), newest first, asking Slack for the next page only when it is needed.
        `oldest` leaves out that message and any before it. `limit` is per page."""
        page, cursor = 0, None
        while max_pages is None or page < max(max_pages, 1):
            answer = self.call("conversations_history", channel=channel, oldest=oldest, limit=min(max(limit, 1), 200), cursor=cursor, **more)
            yield from answer.get("messages") or []
            page, cursor = page + 1, (answer.get("response_metadata") or {}).get("next_cursor")
            if not cursor:
                return

    def read_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = 10, **more) -> list:
        """The same as iter_channel, as a list of at most `max_pages` pages."""
        return list(self.iter_channel(channel, oldest, limit, max_pages, **more))

    def read_thread(self, channel: str, thread_ts: str, oldest: str = None, limit: int = 200, **more) -> list:
        """One page of a thread, oldest first. Slack always includes the message the thread started from."""
        return self.call("conversations_replies", channel=channel, ts=thread_ts, oldest=oldest, limit=min(max(limit, 1), 200), **more).get("messages") or []

    def read_message(self, channel: str, ts: str, thread_ts: str = None):
        """One message, or None when it is gone. A reply also needs the `thread_ts` it is in."""
        if thread_ts and thread_ts != ts:
            found = self.read_thread(channel, thread_ts, oldest=ts, limit=2, latest=ts, inclusive=True)
        else:
            found = self.read_channel(channel, oldest=ts, limit=1, max_pages=1, latest=ts, inclusive=True)
        return next((m for m in found if m.get("ts") == ts), None)

    def add_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot already reacted with it."""
        try:
            self.call("reactions_add", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "already_reacted":
                raise

    def remove_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot hadn't reacted with it."""
        try:
            self.call("reactions_remove", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "no_reaction":
                raise

    def reactions(self, channel: str, ts: str) -> dict:
        """{emoji: [user id, ...]} on one message."""
        message = self.call("reactions_get", channel=channel, timestamp=ts, full=True).get("message") or {}
        return {r["name"]: r.get("users") or [] for r in message.get("reactions") or []}

    def user(self, user_id: str) -> dict:
        return self.call("users_info", user=user_id).get("user") or {}

    def user_email(self, user_id: str):
        """None when it can't be had, for instance without the users:read.email scope."""
        try:
            return (self.user(user_id).get("profile") or {}).get("email")
        except Exception:  # noqa: BLE001
            return None

    def user_name(self, user_id: str) -> str:
        """The name people see in Slack, or the id when it can't be had."""
        try:
            profile = self.user(user_id).get("profile") or {}
            return profile.get("display_name") or profile.get("real_name") or user_id
        except Exception:  # noqa: BLE001
            return user_id

    def find_user(self, email: str):
        """The id of the person with this email address, or None."""
        try:
            return (self.call("users_lookupByEmail", email=email).get("user") or {}).get("id")
        except SlackError as e:
            if e.error != "users_not_found":
                raise
            return None

    def bot_user_id(self):
        """This bot's own user id, or None when it can't be had."""
        try:
            return self.call("auth_test").get("user_id")
        except Exception:  # noqa: BLE001
            return None

    def upload_file(self, channel: str, path: str, name: str = None, thread_ts: str = None, comment: str = None, **more) -> dict:
        """`channel` has to be the channel's id: Slack doesn't take a name here."""
        return self.call("files_upload_v2", channel=channel, file=path, filename=name, thread_ts=thread_ts, initial_comment=comment, **more)
# END slack functions


# BEGIN slack login (inlined per component; keep copies identical, see tests/test_slack_functions.py)
def _get_slack_client(bot_token_env_var: str):
    import os

    try:
        from slack_sdk import WebClient
    except ImportError as e:
        raise ImportError("Slack steps need slack_sdk: pip install 'slack_sdk>=3.0'") from e
    token = os.environ.get(bot_token_env_var)
    if not token:
        raise RuntimeError(
            f"Slack bot token env var {bot_token_env_var!r} not set. Create an app at https://api.slack.com/apps with the scopes "
            "this component's README lists, install it to your workspace, invite it to the channel, and put its `xoxb-...` token there."
        )
    return WebClient(token=token)


def _slack(bot_token_env_var: str, longest_wait: float = 30) -> SlackFunctions:
    """The connection's functions, signed in with the token in this variable. A sensor has a minute per tick, so it waits less."""
    signed_in = _get_slack_client(bot_token_env_var)
    slack = SlackFunctions()
    slack.longest_wait, slack.get_client = longest_wait, lambda: signed_in
    return slack
# END slack login


# BEGIN slack alert (inlined per component; keep copies identical, see tests/test_slack_functions.py)
def _slack_target(target, connection, context, where="slack"):
    """The `slack` settings, signed in through the connection `slack_resource_key` names unless they have a login of their own."""
    class Login(dg.Model):
        slack_resource_key: Optional[str] = None
        bot_token_env_var: Optional[str] = None
        webhook_url_env_var: Optional[str] = None

    if connection and not (target.bot_token_env_var or target.webhook_url_env_var):
        login = _use_connection(Login(slack_resource_key=connection), context,
                                {"bot_token_env_var": "token_env_var", "webhook_url_env_var": "webhook_url_env_var"}, key="slack_resource_key")
        target = target.model_copy(update={"bot_token_env_var": login.bot_token_env_var, "webhook_url_env_var": login.webhook_url_env_var})
    if not (target.webhook_url_env_var or (target.bot_token_env_var and target.channel)):
        raise ValueError(f"{where}: set channel, to say where the bot posts." if target.bot_token_env_var else
                         f"{where}: the connection {connection!r} has neither a bot token nor a webhook.")
    return target


def _post_to_slack(target, text: str, blocks: list, longest_wait: float = 30) -> dict:
    """Post with the bot token. An alert must not get lost over a missing package, so without slack_sdk it's a plain request."""
    try:
        slack = _slack(target.bot_token_env_var, longest_wait)
    except ImportError:
        import os

        import requests
        token = os.environ.get(target.bot_token_env_var)
        if not token:
            raise RuntimeError(f"Slack bot token env var {target.bot_token_env_var!r} not set.") from None
        answer = requests.post("https://slack.com/api/chat.postMessage", json={"channel": target.channel, "text": text, "blocks": blocks},
                               headers={"Authorization": f"Bearer {token}"}, timeout=30).json()
        if not answer.get("ok"):
            raise RuntimeError(f"Slack chat.postMessage: {answer.get('error')}") from None
        return answer
    return slack.post_message(target.channel, text, blocks=blocks)
# END slack alert


# BEGIN teams alert (inlined per component; keep copies identical, see tests/test_teams_functions.py)
def _teams_target(target, connection, context, where="teams"):
    """The `teams` settings, with the webhook of the connection `teams_resource_key` names unless they have one of their own."""
    class Login(dg.Model):
        teams_resource_key: Optional[str] = None
        webhook_url_env_var: str = "MSTEAMS_WEBHOOK_URL"  # what the connection goes by when it doesn't say

    if target.webhook_url_env_var:
        return target
    if not connection:
        raise ValueError(f"{where}: set webhook_url_env_var, or teams_resource_key to a Teams connection.")
    login = _use_connection(Login(teams_resource_key=connection), context, {"webhook_url_env_var": "webhook_url_env_var"}, key="teams_resource_key")
    return target.model_copy(update={"webhook_url_env_var": login.webhook_url_env_var})
# END teams alert


def send(rule: CheckAlertRule, destination: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    if destination == "slack":
        s = rule.slack
        assert s is not None
        if s.bot_token_env_var and s.channel:
            _post_to_slack(s, payload["text"], payload["blocks"], longest_wait=5)
            return {"via": "bot"}
        _post_json(_env(s.webhook_url_env_var, "slack.webhook_url_env_var"), payload)
        return {"via": "webhook"}
    if destination == "teams":
        assert rule.teams is not None
        _post_json(_env(rule.teams.webhook_url_env_var, "teams.webhook_url_env_var"), payload)
        return {"via": "webhook"}
    if destination == "pagerduty":
        assert rule.pagerduty is not None
        body = {"routing_key": _env(rule.pagerduty.routing_key_env_var, "pagerduty.routing_key_env_var"), **payload}
        _post_json("https://events.pagerduty.com/v2/enqueue", body)
        return {"event_action": payload["event_action"]}
    if destination == "webhook":
        w = rule.webhook
        assert w is not None
        headers = {"Authorization": _env(w.authorization_env_var, "webhook.authorization_env_var")} if w.authorization_env_var else {}
        _post_json(_env(w.url_env_var, "webhook.url_env_var"), payload, headers)
        return {"via": "webhook"}
    raise ValueError(destination)


# ---------------------------------------------------------------------------- the component

class AssetCheckAlertSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """A sensor that alerts on individual asset checks, picked by name (globs allowed), routing each rule's checks to Slack,
    Microsoft Teams, PagerDuty or a webhook -- with state-change dedupe, optional re-alerts and recoveries, and
    per-partition or rolled-up handling. Fills the gap left by asset-level alert policies."""

    sensor_name: str = Field(description="Unique sensor name, e.g. page_on_revenue_reconciliation.")
    rules: List[CheckAlertRule] = Field(description="Alert rules. Each picks checks by <asset key>:<check name> (globs allowed), says what "
                                        "counts as failing, and where to send. A check matching several rules alerts once per rule.")
    slack_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). Each rule's `slack` signs in with it unless it has a login of its own, so it only needs a channel.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection in this project (a msteams_resource component). Each rule's `teams` posts to its webhook unless it has one of its own, so it can be left empty: {}.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    ui_url: Optional[str] = Field(default="auto", description="Dagster UI base URL for links to the check, e.g. https://my-org.dagster.cloud/prod. "
                                  "'auto' derives it in Dagster+ (DAGSTER_CLOUD_DEPLOYMENT_NAME + the instance's organization); "
                                  "elsewhere 'auto' means no link.")
    metadata_max_entries: int = Field(default=5, ge=0, le=20, description="How many entries of the check evaluation's metadata to put in each message.")
    metadata_max_chars: int = Field(default=200, ge=20, le=2000, description="Each metadata value is truncated to this many characters.")
    max_events_per_tick: int = Field(default=1000, ge=10, le=10000, description="Most check events read per tick, per event type; the rest on the next ticks.")
    max_tracked_failures: int = Field(default=2000, ge=10, le=20000, description="Bound on the failing checks / partitions (and pending planned "
                                      "checks) kept in the cursor; the oldest are dropped beyond it.")
    dry_run: bool = Field(default=False, description="Log what would be sent (payloads without secrets) and send nothing. The cursor still advances.")
    minimum_interval_seconds: int = Field(default=60, ge=30, description="Seconds between sensor evaluations.")
    default_status: Literal["running", "stopped"] = Field(default="stopped", description="Whether the sensor starts running when deployed.")

    @model_validator(mode="after")
    def _validate(self):
        name = type(self).__name__
        if not self.rules:
            raise ValueError(f"{name}: `rules` needs at least one rule.")
        seen = set()
        for i, r in enumerate(self.rules):
            where = f"{name}: rules[{i}]" + (f" ({r.name})" if r.name else "")
            if not r.checks:
                raise ValueError(f"{where}: `checks` needs at least one selector.")
            for sel in list(r.checks) + list(r.exclude_checks or []):
                a, c = _split_selector(sel)
                if ":" not in sel or not a or not c:
                    raise ValueError(f"{where}: selector {sel!r} must be <asset key>:<check name> (globs allowed, e.g. *:not_null_*).")
            if not r.alert_on:
                raise ValueError(f"{where}: `alert_on` needs at least one of {', '.join(CONDITIONS)}.")
            if not (r.slack or r.teams or r.pagerduty or r.webhook):
                raise ValueError(f"{where}: set at least one destination (slack, teams, pagerduty, webhook).")
            if r.slack and not self.slack_resource_key and not (r.slack.webhook_url_env_var or (r.slack.bot_token_env_var and r.slack.channel)):
                raise ValueError(f"{where}: slack needs webhook_url_env_var, or bot_token_env_var + channel.")
            if r.teams and not (r.teams.webhook_url_env_var or self.teams_resource_key):
                raise ValueError(f"{where}: teams needs webhook_url_env_var, or teams_resource_key next to rules.")
            if r.realert_after_minutes is not None and r.realert_after_minutes <= 0:
                raise ValueError(f"{where}: realert_after_minutes must be > 0.")
            for target in (r.slack, r.teams, r.pagerduty, r.webhook):
                for k, v in (target.model_dump() if target else {}).items():
                    if k.endswith("_env_var") and v and not ENV_NAME.match(v):
                        raise ValueError(f"{where}: {k} must name an environment variable, not hold a secret.")
            rid = rule_id(r)
            if rid in seen:
                raise ValueError(f"{where}: two rules share the name/selectors {rid!r}; give them distinct `name`s.")
            seen.add(rid)
        return self

    # ------------------------------------------------------------------ reading

    def _rules_for(self, asset: str, check: str) -> List[Tuple[CheckAlertRule, str]]:
        return [(r, rule_id(r)) for r in self.rules
                if _matches(asset, check, r.checks) and not _matches(asset, check, r.exclude_checks or [])]

    @staticmethod
    def _latest_storage_id(instance: Any, event_type: Any) -> int:
        recs = instance.event_log_storage.get_event_records(dg.EventRecordsFilter(event_type=event_type), limit=1, ascending=False)
        return int(recs[0].storage_id) if recs else 0

    def _evaluation(self, rec: Any, run_partitions: Dict[str, Optional[str]]) -> Dict[str, Any]:
        entry = rec.event_log_entry
        data = entry.dagster_event.event_specific_data
        asset = data.asset_key.to_user_string()
        # A check without its own partitions_def evaluates with partition=None even in a partitioned run: use the run's.
        partition = getattr(data, "partition", None) or run_partitions.get(entry.run_id or "")
        sev = getattr(getattr(data, "severity", None), "value", None) or "ERROR"
        meta = list((getattr(data, "metadata", None) or {}).items())[: self.metadata_max_entries]
        return {"asset": asset, "check": data.check_name, "target": f"{asset}:{data.check_name}", "partition": partition,
                "condition": "passed" if data.passed else ("failed_warn" if sev == "WARN" else "failed_error"), "severity": sev,
                "description": getattr(data, "description", None), "run_id": entry.run_id or None,
                "metadata": [(str(k), _short(v, self.metadata_max_chars)) for k, v in meta]}

    @staticmethod
    def _planned_partitions(data: Any) -> Optional[List[str]]:
        subset = getattr(data, "partitions_subset", None)
        if subset is None:
            return None
        try:
            return sorted(str(k) for k in subset.get_partition_keys())[:_MAX_ROLLUP_PARTITIONS]
        except Exception:  # noqa: BLE001 - a subset that can't list its keys: track the check as a whole
            return None

    def evaluate(self, instance: Any, raw_cursor: Optional[str], log: Any) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
        """One tick: (new cursor, [{"message", "sent"}])."""
        from dagster._core.events import DagsterEventType
        EVAL, PLANNED = DagsterEventType.ASSET_CHECK_EVALUATION, DagsterEventType.ASSET_CHECK_EVALUATION_PLANNED
        now = _now()
        cur = _load_cursor(raw_cursor)
        if not cur:   # first tick: start at the end of the event log
            return {"v": _CURSOR_VERSION, "eval_id": self._latest_storage_id(instance, EVAL),
                    "planned_id": self._latest_storage_id(instance, PLANNED), "failing": {}, "pending": {}}, []
        failing: Dict[str, Any] = dict(cur.get("failing") or {})
        pending: Dict[str, Any] = dict(cur.get("pending") or {})
        eval_id, planned_id = int(cur.get("eval_id") or 0), int(cur.get("planned_id") or 0)

        n = self.max_events_per_tick
        # Order matters: planned events, then run statuses, then evaluations. A run that is finished when its status is
        # read wrote all its evaluations before that, so they are in the evaluation batch read after it (see docstring).
        planned = list(instance.event_log_storage.get_event_records(dg.EventRecordsFilter(event_type=PLANNED, after_cursor=planned_id), limit=n, ascending=True))
        finished: Dict[str, str] = {}
        cursor_runs = {k.split("|", 1)[0] for k in pending}
        run_ids = sorted(cursor_runs | {r.event_log_entry.run_id for r in planned if r.event_log_entry.run_id})
        if run_ids:
            present = set()
            for run in instance.get_runs(filters=dg.RunsFilter(run_ids=run_ids)):
                present.add(run.run_id)
                if run.status in (dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE, dg.DagsterRunStatus.CANCELED):
                    finished[run.run_id] = run.status.value
            for k in [k for k in pending if k.split("|", 1)[0] not in present]:
                pending.pop(k)   # a run deleted from storage will never finish: forget it
        evals = list(instance.event_log_storage.get_event_records(dg.EventRecordsFilter(event_type=EVAL, after_cursor=eval_id), limit=n, ascending=True))
        horizon = float("inf")
        for batch in (evals, planned):
            if len(batch) >= n:
                horizon = min(horizon, batch[-1].storage_id)
        drained = horizon == float("inf")
        items = sorted([(r.storage_id, 0, r) for r in evals if r.storage_id <= horizon]
                       + [(r.storage_id, 1, r) for r in planned if r.storage_id <= horizon], key=lambda t: t[0])

        # Partition of the runs whose evaluations carry none (one query for the whole batch).
        need = set()
        for _, kind, rec in items:
            data = rec.event_log_entry.dagster_event.event_specific_data
            if kind == 0 and rec.event_log_entry.run_id and getattr(data, "partition", None) is None \
                    and self._rules_for(data.asset_key.to_user_string(), data.check_name):
                need.add(rec.event_log_entry.run_id)
        run_partitions: Dict[str, Optional[str]] = {}
        if need:
            for run in instance.get_runs(filters=dg.RunsFilter(run_ids=sorted(need))):
                run_partitions[run.run_id] = (run.tags or {}).get("dagster/partition")

        notes: List[Tuple[CheckAlertRule, str, Dict[str, Any]]] = []

        def observe(ev: Dict[str, Any]) -> None:
            for rule, rid in self._rules_for(ev["asset"], ev["check"]):
                note = transition(rule, rid, ev, failing, now)
                if note:
                    notes.append((rule, rid, note))

        def exec_failure(run_id: str, target: str, partitions: Optional[List[str]]) -> None:
            asset, _, check = target.rpartition(":")
            for part in partitions or [None]:
                observe({"asset": asset, "check": check, "target": target, "partition": part, "condition": "execution_failure",
                         "severity": None, "description": None, "run_id": run_id, "metadata": []})

        by_target: Dict[str, set] = {}
        for k in pending:
            by_target.setdefault(k.split("|", 1)[1], set()).add(k)

        for sid, kind, rec in items:
            if kind == 0:
                eval_id = max(eval_id, sid)
                ev = self._evaluation(rec, run_partitions)
                own = f"{ev['run_id']}|{ev['target']}"
                for pkey in sorted(by_target.get(ev["target"], set())):
                    info = pending.get(pkey)
                    if info is None:
                        continue
                    parts = info.get("p")
                    if parts and ev["partition"] and ev["partition"] not in parts:
                        continue
                    other_run = pkey.split("|", 1)[0]
                    if pkey != own:
                        if other_run not in finished:
                            continue   # still running: it may evaluate (or fail) later, after this evaluation
                        if finished[other_run] == dg.DagsterRunStatus.FAILURE.value:
                            # An earlier run that failed without evaluating this check: its execution failure comes first.
                            exec_failure(other_run, ev["target"], [ev["partition"]] if parts and ev["partition"] else parts)
                    # Evaluated (own run) or superseded by a newer evaluation of a finished run's check: no longer pending.
                    if parts and ev["partition"]:
                        parts.remove(ev["partition"])
                    if not parts or not ev["partition"]:
                        pending.pop(pkey)
                        by_target[ev["target"]].discard(pkey)
                observe(ev)
            else:
                planned_id = max(planned_id, sid)
                entry = rec.event_log_entry
                data = entry.dagster_event.event_specific_data
                asset = data.asset_key.to_user_string()
                rules = self._rules_for(asset, data.check_name)
                if entry.run_id and any("execution_failure" in r.alert_on for r, _ in rules):
                    pkey = f"{entry.run_id}|{asset}:{data.check_name}"
                    pending[pkey] = {"p": self._planned_partitions(data), "ts": now}
                    by_target.setdefault(f"{asset}:{data.check_name}", set()).add(pkey)

        if drained:   # every evaluation of the runs that were finished when their status was read has been processed
            for pkey in [k for k in pending if k.split("|", 1)[0] in finished]:
                info = pending.pop(pkey)
                run_id, target = pkey.split("|", 1)
                if finished[run_id] == dg.DagsterRunStatus.FAILURE.value:
                    exec_failure(run_id, target, info.get("p"))
                # SUCCESS / CANCELED without an evaluation: skipped, not failed

        # Bound the cursor.
        cap = self.max_tracked_failures
        if len(failing) > cap:
            drop = sorted(failing, key=lambda k: float(failing[k].get("since", 0)))[: len(failing) - cap]
            log.warning(f"{self.sensor_name}: tracking more than {cap} failing checks; forgetting the {len(drop)} oldest")
            for k in drop:
                failing.pop(k)
        if len(pending) > cap:
            for k in sorted(pending, key=lambda k: float(pending[k].get("ts", 0)))[: len(pending) - cap]:
                pending.pop(k)

        ui_url = _resolve_ui_url(self.ui_url, instance) if notes else None
        results = []
        for rule, rid, note in notes:
            msg = build_message(rule, rid, note, ui_url, now)
            sent = []
            for dest, payload in build_payloads(rule, msg):
                if self.dry_run:
                    log.info(f"[dry_run] {msg['title']} -> {dest}: {json.dumps(payload, default=str)[:2000]}")
                    sent.append({"destination": dest, "ok": True, "dry_run": True, "payload": payload})
                    continue
                try:
                    sent.append({"destination": dest, "ok": True, **send(rule, dest, payload)})
                except Exception as e:  # noqa: BLE001 - one destination failing must not stop the others or the sensor
                    log.warning(f"{self.sensor_name}: {dest} notification for {msg['asset']}:{msg['check']} failed: {e}")
                    sent.append({"destination": dest, "ok": False, "error": str(e)[:500]})
            if sent:
                log.info(f"{msg['title']}: " + ", ".join(s["destination"] + (" ok" if s["ok"] else " failed") for s in sent))
            results.append({"message": msg, "sent": sent})
        new_cur = {"v": _CURSOR_VERSION, "eval_id": eval_id, "planned_id": planned_id, "failing": failing, "pending": pending}
        return new_cur, results

    # ------------------------------------------------------------------ defs

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        rules = [r.model_copy(update={"slack": _slack_target(r.slack, self.slack_resource_key, context, f"rules[{i}].slack")}) if r.slack else r
                 for i, r in enumerate(self.rules)]
        rules = [r.model_copy(update={"teams": _teams_target(r.teams, self.teams_resource_key, context, f"rules[{i}].teams")}) if r.teams else r
                 for i, r in enumerate(rules)]
        self = self.model_copy(update={"rules": rules})
        component = self
        selectors = sorted({s for r in self.rules for s in r.checks})
        desc = (f"Alerts on asset checks {', '.join(selectors[:10])}{' ...' if len(selectors) > 10 else ''} "
                f"({len(self.rules)} rule{'s' if len(self.rules) != 1 else ''})" + (" [dry run]" if self.dry_run else "") + ".")

        @dg.sensor(name=self.sensor_name, minimum_interval_seconds=self.minimum_interval_seconds, description=desc,
                   default_status=dg.DefaultSensorStatus.RUNNING if self.default_status == "running" else dg.DefaultSensorStatus.STOPPED)
        def _asset_check_alert_sensor(context: dg.SensorEvaluationContext):
            new_cursor, results = component.evaluate(context.instance, context.cursor, context.log)
            cursor = json.dumps(new_cursor, sort_keys=True, separators=(",", ":"))
            if not results:
                return dg.SensorResult(cursor=cursor, skip_reason=dg.SkipReason("no new check failures or recoveries"))
            kinds = [r["message"]["kind"] for r in results]
            summary = ", ".join(f"{kinds.count(k)} {k}" for k in ("alert", "realert", "recovery") if k in kinds)
            return dg.SensorResult(cursor=cursor, skip_reason=dg.SkipReason(("[dry run] " if component.dry_run else "") + f"sent {summary}"))

        return dg.Definitions(sensors=[_asset_check_alert_sensor])
