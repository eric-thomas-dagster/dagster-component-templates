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
    webhook_url_env_var: Optional[str] = Field(default=None, description="Env var with a Teams Workflows / incoming-webhook URL.")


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


SMALL_PRINT = ("Asset", "Check", "Job", "Run", "Launched by")   # one quiet line under a Slack message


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
            clean = lambda s: str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")  # noqa: E731 -- Slack reads these as markup
            blocks = [{"type": "header", "text": {"type": "plain_text", "text": title[:150], "emoji": True}},
                      {"type": "section", "text": {"type": "mrkdwn", "text": f"{prefix}{clean(body)}"[:3000]}}]
            small = [(k, v) for k, v in facts if k in SMALL_PRINT and v != "unknown"]
            rest = [(k, v) for k, v in facts if k not in SMALL_PRINT and k != "Status"]   # the title says how it went
            for i in range(0, len(rest), 10):   # Slack allows 10 fields per section
                blocks.append({"type": "section", "fields": [{"type": "mrkdwn", "text": f"*{clean(k)}*\n{clean(v)}"[:2000]} for k, v in rest[i:i + 10]]})
            if small:
                blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": "  ·  ".join(f"{k}: {clean(v)}" for k, v in small)[:3000]}]})
            if link:
                blocks.append({"type": "actions", "elements": [{"type": "button", "text": {"type": "plain_text", "text": link_label[:75]}, "url": link}]})
            use_bot = bool(slack.bot_token_env_var and slack.channel)
            payload = {"text": f"{prefix}{title}: {clean(body)}", "blocks": blocks, **({"channel": slack.channel} if use_bot else {})}
            if dry_run:
                return {"file": dump("slack.json", {"via": "chat.postMessage" if use_bot else "webhook", "payload": payload})}
            if use_bot:
                _post_to_slack(slack, payload["text"], blocks, longest_wait=5)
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
            said = getattr(data, "description", None)
            evaluated[target] = (bool(data.passed), sev, f": {_short(said, 300)}" if said else "")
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
            passed, sev, said = evaluated[c]
            if passed:
                out[c] = {"ok": True, "why": "passed"}
            elif sev == "WARN" and not include_warnings:
                continue
            else:
                out[c] = {"ok": False, "why": f"failed ({sev}){said}"}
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


def plain_reason(why: str) -> str:
    """An error as a person would want to read it: what the service said, without the exception names and JSON around it."""
    text = why.strip()
    said = re.search(r'"message"\s*:\s*"((?:[^"\\]|\\.)+)"', text)
    if said:
        kind = re.search(r'"type"\s*:\s*"(?!error")([a-z_]+)"', text)
        words = kind.group(1).replace("_", " ").capitalize() + ": " if kind else ""
        text = words + said.group(1).replace('\\"', '"').replace("\\n", " ")
    else:
        text = re.sub(r"^(?:[A-Za-z_][\w]*\.)*[A-Z]\w*(?:Error|Exception|Failure|Timeout):\s+(?=\S+\s)", "", text)
    return text[:1].upper() + text[1:]


def run_base(ui_url: Optional[str], instance: Any) -> Optional[str]:
    """Where runs open: `ui_url`, or on Dagster+ the deployment this runs in."""
    if ui_url:
        return ui_url
    deployment = (os.environ.get("DAGSTER_CLOUD_DEPLOYMENT_NAME") or "").strip()
    try:
        site = str(instance.dagit_url or "").rstrip("/") if deployment else ""
    except Exception:  # noqa: BLE001 -- a message without a link is better than none
        return None
    if not site.startswith("https://"):
        return None
    return site if site.endswith(f"/{deployment}") else f"{site}/{deployment}"


def message(note: Dict[str, Any], ui_url: Optional[str], label: Optional[str]) -> Dict[str, Any]:
    r, target = note["run"], note["target"]
    is_check = ":" in target
    what = (f"check {target.split(':', 1)[1]} on {target.split(':', 1)[0]}" if is_check else f"asset {target}")
    # A label names what is watched. When a check fails, that thing itself may well have worked, so say which check it was.
    name = f"{label}: check {target.split(':', 1)[1]}" if label and is_check else label or what
    if note["kind"] == "alert":
        title = f"🔴 {name} failed"
        check = re.fullmatch(r"failed \((?:ERROR|WARN)\)(?:: (.+))?", note["why"], re.S) if is_check else None
        body = (check.group(1) or "The check didn't pass.") if check else plain_reason(note["why"])
    else:
        took = f" after {_dur(float(r['ts']) - float(note['since']))}" if note.get("since") else ""
        title = f"✅ {name} recovered"
        body = f"It works again{took}."
    facts = [("Asset", target.split(":", 1)[0]), ("Run", r["run_id"][:8]), ("Status", r["status"]),
             ("Launched by", launched_by(r.get("tags") or {}))]
    if is_check:
        facts.insert(1, ("Check", target.split(":", 1)[1]))
    if r.get("job"):
        facts.insert(-2, ("Job", r["job"]))
    details = note.get("details")
    if details:   # include_check_details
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
    include_check_details: bool = Field(default=False, description="Add the partition key and the first "
                                        "check_details_max_metadata entries of the check evaluation's metadata to each message "
                                        "(assets get the partition key).")
    check_details_max_metadata: int = Field(default=5, ge=0, le=20, description="With include_check_details: how many metadata "
                                            "entries of the check evaluation to show.")
    notify_on_recovery: bool = Field(default=False, description="Also notify when a failing target succeeds again.")
    ui_url: Optional[str] = Field(default=None, description="Dagster UI base for run links, e.g. https://my-org.dagster.cloud/prod. On Dagster+ it's found by itself.")
    requested_by: Optional[str] = Field(default=None, description="Who asked for this subscription (shown in the sensor description).")
    email: Optional[EmailTarget] = Field(default=None, description="Send an email.")
    slack: Optional[SlackTarget] = Field(default=None, description="Post to Slack (webhook, or bot token + channel).")
    slack_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). `slack` signs in with it unless it has a login of its own, so it only needs a channel.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams: Optional[TeamsTarget] = Field(default=None, description="Post to a Microsoft Teams channel.")
    teams_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection in this project (a msteams_resource component). Alerts go to its webhook, unless `teams` has one of its own.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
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
        if not (self.email or self.slack or self.slack_resource_key or self.teams or self.teams_resource_key):
            raise ValueError("set at least one of email, slack, teams")
        if self.slack and not self.slack_resource_key and not (self.slack.webhook_url_env_var or (self.slack.bot_token_env_var and self.slack.channel)):
            raise ValueError("slack: set webhook_url_env_var, or bot_token_env_var + channel")
        if self.teams and not (self.teams.webhook_url_env_var or self.teams_resource_key):
            raise ValueError("teams: set webhook_url_env_var, or teams_resource_key")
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
            m = message(n, run_base(self.ui_url, instance), self.label)
            sent = send_notifications(kind=m["kind"], title=m["title"], body=m["body"], facts=m["facts"], link=m["link"],
                                      link_label="Open the run", email=self.email, slack=self.slack, teams=self.teams,
                                      dry_run=self.dry_run, out_dir=self.output_dir, log=log)
            log.info(f"{m['title']}: {', '.join(s['channel'] + (' ok' if s['ok'] else ' failed') for s in sent)}")
            results.append({"message": m, "sent": sent})
        return json.dumps(new_cur), results

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.slack or self.slack_resource_key:
            self = self.model_copy(update={"slack": _slack_target(self.slack or SlackTarget(), self.slack_resource_key, context)})
        if self.teams or self.teams_resource_key:
            self = self.model_copy(update={"teams": _teams_target(self.teams or TeamsTarget(), self.teams_resource_key, context)})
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
