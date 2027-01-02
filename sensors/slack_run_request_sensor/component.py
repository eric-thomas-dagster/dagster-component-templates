"""SlackRunRequestSensorComponent.

Slack analog of `teams_run_request_sensor` -- replaces the person who reads a Slack
channel for "can you run X" messages and manually launches the job. No shared code with
the Teams version (per this repo's no-shared-helper-files convention), but the same
design decisions: deterministic phrase matching (not an LLM) and a requester must already
be a listed owner of the target before anything launches.

## Why authorization is load-bearing, not optional

Anyone can post to a Slack channel. Without a real check, this component would let any
channel member launch production jobs by typing a sentence. Every match is checked
against the TARGET'S OWN `owners` catalog metadata before a RunRequest is ever created:

- An `asset_selection` trigger's owners are read LIVE from the matched asset(s)' own
  `owners` field (the same `owners:` every asset in this repo already declares -- team
  names or email addresses).
- A `job_name` trigger has no asset metadata to check, so it requires an explicit
  `owners:` list on the trigger itself instead -- there is no implicit "anyone can run
  this" default for either shape.

## Command matching is deterministic, not an LLM

Each trigger lists plain-text `phrases`. A message matches a trigger when any of its
phrases appears (case-insensitively by default) anywhere in the message text. No
intent-classification model is used on purpose -- a sentence that silently launches a job
either matches a configured phrase exactly or it doesn't.

## Auth -- a bot token, much simpler than the Teams version

Unlike Microsoft Graph (where sending/reading a channel message has no working app-only
permission and needs a one-time delegated OAuth consent -- see `teams_run_request_sensor`
and `teams_approval_gate`), Slack's own bot-token model just works: install an app to the
workspace, grant it scopes, export its `xoxb-...` token. No refresh dance, nothing to
persist between polls.

**One-time setup:**
1. Create a Slack app at https://api.slack.com/apps (or reuse the one `slack_approval_gate`
   / `slack_message_send` already uses in this workspace).
2. Under OAuth & Permissions, add Bot Token Scopes: `channels:history` (public channel) or
   `groups:history` (private channel), `chat:write` (unless `post_acknowledgement: false`),
   and `users:read.email` (unless `resolve_requester_email: false`).
3. Install the app to the workspace and invite the bot to the target channel (a bot token
   can only read conversations it's a member of).
4. Export `export SLACK_BOT_TOKEN=xoxb-...` (or your own configured env var name).

## What this does NOT do

- **Verify `team:`-prefixed owners.** An asset's `owners:` may list `"team:analytics"` --
  there is no Slack-side group-membership check here. Only an exact email or literal
  Slack user id (`U0123ABCD`) in an owners list can ever authorize a chat-triggered run;
  a `team:`-only owners list means no one can trigger that target from chat (fails closed).
- **Replay channel history.** `process_backlog_on_first_run: false` (the default) seeds
  the cursor to "now" the first time this sensor ever ticks.
- **React to thread replies or bot/system messages.** `conversations.history` returns
  channel root messages only (thread replies -- including this sensor's own
  acknowledgement replies -- are excluded by default), and any message carrying a
  `subtype` or a `bot_id` is skipped, so this sensor can't re-trigger on its own posts.
"""
import os
import random
import re
import time
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


# BEGIN sibling defs (skip self)
def _build_sibling_defs(context, search_path):
    """Build the components in `search_path` except the one being built now (and any folder that
    contains it). `context.build_defs(parent)` would build this component again from inside its
    own build and recurse until RecursionError, which surfaced only as "matched no assets"."""
    from pathlib import Path as _P
    import dagster as _dg
    import logging as _logging
    search_path = _P(search_path)
    if not search_path.is_dir():
        return context.build_defs(search_path)
    own = _P(context.path).resolve()
    # Components that look around them build each other. Dagster keeps what it has built, but not what it is still building, so
    # those are left out; the list is on the project's own tree, where every component of this kind sees it.
    tree = getattr(context, "component_tree", None)
    building = vars(tree).setdefault("_looking_at_siblings", []) if hasattr(tree, "__dict__") else []
    parts = []
    for child in sorted(search_path.iterdir()):
        if child.name.startswith(("_", ".")) or child.name in ("defs.yaml", "component.yaml"):
            continue
        if not (child.is_dir() or child.suffix in (".py", ".yaml", ".yml")):
            continue
        r = child.resolve()
        if any(r == one or r in one.parents for one in (own, *building)):
            continue
        building.append(own)
        try:
            d = context.build_defs(child)
        except Exception as _exc:  # one broken sibling must not hide the others
            _logging.getLogger(__name__).warning(f"Skipping sibling {child.name} during asset discovery ({type(_exc).__name__}: {_exc})")
            continue
        finally:
            building.pop()
        if d is not None:
            parts.append(d)
    return _dg.Definitions.merge(*parts) if parts else None
# END sibling defs (skip self)


def _now_slack_ts() -> str:
    """Slack timestamps are decimal-seconds strings ('1700000000.123456');
    this is a synthetic cursor seed, not a real message ts."""
    return f"{time.time():.6f}"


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


# ── Dagster UI link recognition -- so "can someone run this: <link>" works as well as a
# typed phrase. Same regexes as teams_run_request_sensor's own copy (inlined fresh, not
# shared) -- extracted directly from dagster-webserver's own real route/link-building
# source, not guessed: an asset's link is `/assets/<key-path-segments, each
# encodeURIComponent'd>` (assetDetailsPathForKey.tsx, no location prefix -- the global
# asset catalog); a job's link is `/locations/<repoPath>/jobs/<jobName>` or the legacy
# `/pipelines/<jobName>` (workspacePath.ts's workspacePipelinePath). The excluded-char set
# also stops at '|' and '>', which is what makes this work against Slack's own link
# markup too: a pasted URL is auto-wrapped as '<https://.../assets/nightly/etl|label>'.
_ASSET_LINK_RE = re.compile(r"/assets/([^\s?\"'<>|)]+)")
_JOB_LINK_RE = re.compile(r"/locations/[^/\s]+/(?:jobs|pipelines)/([^/\s?\"'<>|)]+)")


def _extract_dagster_link_targets(text: str) -> List["tuple[str, str]"]:
    """Returns [(\"asset\", \"nightly/etl\"), (\"job\", \"nightly_etl_job\"), ...] for every
    Dagster UI asset/job link found in `text`, in the order they appear."""
    from urllib.parse import unquote

    out: List["tuple[str, str]"] = []
    for m in _ASSET_LINK_RE.finditer(text or ""):
        segs = [unquote(s) for s in m.group(1).split("/") if s]
        if segs:
            out.append(("asset", "/".join(segs)))
    for m in _JOB_LINK_RE.finditer(text or ""):
        out.append(("job", unquote(m.group(1))))
    return out


def _render_template(template: Union[str, List[str]], **kwargs: Any) -> str:
    """A list picks one entry at random each call, so a reply doesn't feel copy-pasted;
    a bare string renders every time, unchanged."""
    tpl = random.choice(template) if isinstance(template, list) else template
    return tpl.format(**kwargs)


# ── Sibling-asset discovery + selection DSL resolution -- same shape as
# asset_to_job_trigger_sensor's / teams_run_request_sensor's own copies (inlined fresh per
# DCC's no-shared-helper convention, not imported). ──
def _discover_sibling_assets(context):
    keys: List[str] = []
    sibling_defs: Optional[dg.Definitions] = None
    try:
        parent_path = context.path.parent if hasattr(context, "path") and hasattr(context.path, "parent") else None
        if parent_path:
            sibling_defs = _build_sibling_defs(context, parent_path)
            if sibling_defs and sibling_defs.assets:
                for assets_def in sibling_defs.assets:
                    for key in assets_def.keys:
                        keys.append(key.to_user_string())
    except Exception as _exc:
        import logging
        logging.getLogger(__name__).warning(f"Could not discover sibling assets; asset_selection triggers will match nothing ({type(_exc).__name__}: {_exc})")
    return keys, sibling_defs


def _resolve_selection(selection: Union[str, List[str]], discovered_keys: List[str], sibling_defs: Optional[dg.Definitions]) -> List[str]:
    import fnmatch

    if isinstance(selection, list):
        return selection
    # Plain asset keys ("a", "a,b", "prefix/a, b") are an explicit list: use them as-is. Discovery
    # only sees assets in this component's own folder, so it can't resolve keys defined elsewhere.
    import re as _re_sel
    if _re_sel.fullmatch(r"\s*[A-Za-z0-9_][\w/\-]*(\s*,\s*[A-Za-z0-9_][\w/\-]*)*\s*", selection):
        return [s.strip() for s in selection.split(",")]
    if not discovered_keys:
        return []
    if selection == "*":
        return list(discovered_keys)
    if sibling_defs is not None:
        try:
            graph = sibling_defs.resolve_asset_graph()
            matched = dg.AssetSelection.from_string(selection).resolve(graph)
            if matched:
                return sorted(k.to_user_string() for k in matched)
        except Exception as _exc:
            import logging
            logging.getLogger(__name__).warning(f"Could not resolve the asset selection; falling back to key matching ({type(_exc).__name__}: {_exc})")
    return [k for k in discovered_keys if fnmatch.fnmatch(k, selection)]


def _owners_by_key(sibling_defs: Optional[dg.Definitions]) -> Dict[str, List[str]]:
    """{asset key string: that asset's own `owners` catalog metadata} -- the live source
    of truth an asset_selection trigger is authorized against."""
    owners_map: Dict[str, List[str]] = {}
    if sibling_defs is None:
        return owners_map
    try:
        for assets_def in sibling_defs.assets:
            for spec in assets_def.specs:
                owners_map[spec.key.to_user_string()] = list(spec.owners or [])
    except Exception:  # noqa: BLE001 -- a malformed sibling def just yields no owners, not a crash
        pass
    return owners_map


class TriggerSpec(dg.Model, dg.Resolvable):
    """One phrase-to-target mapping this sensor recognizes in a channel message."""

    phrases: List[str] = Field(
        description=(
            "Case-insensitive substrings (unless case_sensitive_phrases=true) that identify "
            "this trigger in a message's text, e.g. ['run the nightly etl', 'kick off nightly']. "
            "The first trigger (in list order) with a phrase appearing anywhere in the message "
            "wins -- list more specific triggers first if phrases could overlap."
        )
    )
    asset_selection: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Materialize this asset selection when matched: explicit key list, the Dagster "
            "selection DSL (tag:/group:/kind:/boolean composition), '*', or a bare fnmatch "
            "glob -- resolved against sibling assets in the same defs folder. Owners are read "
            "LIVE from the matched assets' own `owners` catalog metadata; do not also set "
            "`owners` on this trigger."
        ),
    )
    job_name: Optional[str] = Field(
        default=None,
        description=(
            "Run this named job when matched, instead of an asset_selection -- for job-shaped "
            "targets with no asset metadata of their own. Requires `owners` below: a bare job "
            "has no Dagster metadata to authorize against."
        ),
    )
    owners: Optional[List[str]] = Field(
        default=None,
        description=(
            "Email addresses (or literal Slack user ids, e.g. 'U0123ABCD') allowed to trigger "
            "`job_name` from chat. Required when job_name is set -- there is no implicit "
            "default. Ignored for asset_selection triggers, whose owners come from the matched "
            "assets' own catalog metadata instead."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_shapes(cls, data):
        if not isinstance(data, dict):
            return data
        out = dict(data)
        for k in ("phrases", "owners"):
            v = out.get(k)
            if isinstance(v, str):
                out[k] = [v]
        return out

    @model_validator(mode="after")
    def _check_shape(self):
        if bool(self.asset_selection) == bool(self.job_name):
            raise ValueError(f"TriggerSpec {self.phrases!r}: set exactly one of asset_selection or job_name.")
        if self.job_name and not self.owners:
            raise ValueError(
                f"TriggerSpec {self.phrases!r}: job_name requires a non-empty owners list "
                f"(no asset metadata exists to authorize a bare job against)."
            )
        return self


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


class SlackRunRequestSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Polls a Slack channel for chat-requested job runs and launches them for authorized
    owners only. See this module's docstring for the full design rationale."""

    sensor_name: str = Field(description="Unique sensor name.")
    slack_channel_id: str = Field(
        description=(
            "Channel ID to poll (e.g. 'C0123ABCDEF') -- NOT a '#channel-name'; "
            "conversations.history requires the real id. Find it via the channel's "
            "'View channel details' panel in Slack."
        ),
    )
    triggers: List[TriggerSpec] = Field(description="Phrase-to-target mappings this sensor recognizes. At least one required.")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    slack_bot_token_env_var: str = Field(
        default="SLACK_BOT_TOKEN",
        description="Env var holding the bot's 'xoxb-...' token. Needs channels:history (or groups:history) + chat:write + users:read.email scopes -- see this file's module docstring, 'Auth'.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    require_owner_authorization: bool = Field(
        default=True,
        description=(
            "Require the message sender to be a listed owner of the matched target before "
            "launching it. THIS IS THE SAFETY CHECK THIS COMPONENT EXISTS TO ENFORCE -- setting "
            "it to false means ANY channel member can launch ANY configured trigger's target. "
            "Only disable it for a channel where every member is already trusted with every "
            "configured target."
        ),
    )
    resolve_requester_email: bool = Field(
        default=True,
        description=(
            "Resolve the message sender's Slack user id to an email address via users.info "
            "(needs users:read.email) before checking owners -- most owners: lists use emails, "
            "not Slack user ids. When false, only a literal Slack user id in an owners list can "
            "ever match."
        ),
    )
    require_all_owners: bool = Field(
        default=False,
        description=(
            "For an asset_selection trigger matching MULTIPLE assets with different owners: "
            "false (default) authorizes the requester if they own ANY matched asset; true "
            "requires them to own EVERY matched asset. Ignored for job_name triggers."
        ),
    )
    case_sensitive_phrases: bool = Field(default=False, description="Match trigger phrases case-sensitively. Default: case-insensitive.")
    match_dagster_links: bool = Field(
        default=True,
        description=(
            "Also match a message that contains a link straight to the target asset or job in "
            "the Dagster UI (e.g. pasted via 'Copy link'), not just a typed phrase -- same "
            "owners-authorization gate either way. Recognizes the real dagster-webserver URL "
            "shapes: an asset's '/assets/<key-path>' (no location prefix needed) and a job's "
            "'/locations/<repoPath>/jobs/<name>' (or legacy '/pipelines/<name>'). Matching is by "
            "URL PATH SHAPE only -- it does not verify the link points at this Dagster instance, "
            "so a same-named target on a different deployment would also match; the owners gate "
            "still applies regardless."
        ),
    )

    messages_per_poll: int = Field(default=200, description="Messages to request per Slack page (Slack's own recommended max is 200).")
    max_pages_per_poll: int = Field(default=3, description="Follow at most this many pagination cursors per poll -- bounds how far back a single tick can catch up after an outage.")
    process_backlog_on_first_run: bool = Field(
        default=False,
        description="If false (default), the first-ever tick seeds the cursor to 'now' and processes nothing -- activating this sensor never replays a channel's past run requests. Set true only if that replay is actually wanted.",
    )

    post_acknowledgement: bool = Field(default=True, description="Reply in-thread when a match is authorized and launched, and (per on_unauthorized) when it's rejected. Needs chat:write.")
    on_unauthorized: Literal["skip", "reply"] = Field(default="reply", description="'reply' (default) posts unauthorized_message_template as a threaded reply; 'skip' just logs it. Ignored when post_acknowledgement is false.")
    ack_message_template: Union[str, List[str]] = Field(
        default="✅ Got it — launching *{target}* for you.",
        description="Threaded reply posted on an authorized match. Placeholders: {target}, {requester}, {phrase}. Give a list instead of a single string to have one chosen at random each time, so replies don't feel copy-pasted.",
    )
    unauthorized_message_template: Union[str, List[str]] = Field(
        default="⚠️ Sorry, you're not listed as an owner of *{target}*, so I can't launch it from chat. Ask an owner to run it, or ask to be added as one.",
        description="Threaded reply posted on an unauthorized match (on_unauthorized: reply). Placeholders: {target}, {requester}, {phrase}. Also accepts a list for a randomly-chosen reply, same as ack_message_template.",
    )

    minimum_interval_seconds: int = Field(default=30, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED' -- initial status of the sensor.")
    skip_in_branch_deployments: bool = Field(
        default=True,
        description=(
            "Skip every tick while running inside a Dagster+ branch deployment "
            "(DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT=1). A branch deployment runs its own copy of every sensor "
            "alongside the full deployment's -- without this, a branch deployment double-acknowledges the "
            "same message and double-launches the matched job/asset selection."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Slack Run Request Sensor", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"slack_bot_token_env_var": "token_env_var"})
        if not self.triggers:
            raise ValueError(f"SlackRunRequestSensorComponent {self.sensor_name!r}: triggers must be non-empty.")
        if self.default_status.upper() not in ("RUNNING", "STOPPED"):
            raise ValueError(f"SlackRunRequestSensorComponent {self.sensor_name!r}: default_status must be 'RUNNING' or 'STOPPED'.")

        discovered_keys, sibling_defs = _discover_sibling_assets(context)
        owners_by_key = _owners_by_key(sibling_defs)

        resolved_triggers: List[Dict[str, Any]] = []
        all_asset_keys: List[str] = []
        for t in self.triggers:
            phrases = t.phrases if self.case_sensitive_phrases else [p.lower() for p in t.phrases]
            if t.asset_selection is not None:
                keys = _resolve_selection(t.asset_selection, discovered_keys, sibling_defs)
                if not keys:
                    raise ValueError(
                        f"SlackRunRequestSensorComponent {self.sensor_name!r}: trigger {t.phrases!r}'s "
                        f"asset_selection {t.asset_selection!r} matched no assets (discovered "
                        f"{len(discovered_keys)} sibling asset(s))."
                    )
                all_asset_keys.extend(keys)
                resolved_triggers.append({
                    "phrases": phrases,
                    "mode": "asset",
                    "keys": keys,
                    "owner_sets": [set(owners_by_key.get(k, [])) for k in keys],
                    "label": t.asset_selection if isinstance(t.asset_selection, str) else "/".join(keys),
                })
            else:
                resolved_triggers.append({
                    "phrases": phrases,
                    "mode": "job",
                    "job_name": t.job_name,
                    "owner_sets": [set(t.owners or [])],
                    "label": t.job_name,
                })

        sensor_name = self.sensor_name
        channel_id = self.slack_channel_id
        bot_token_env_var = self.slack_bot_token_env_var
        require_owner_authorization = self.require_owner_authorization
        resolve_requester_email = self.resolve_requester_email
        require_all_owners = self.require_all_owners
        case_sensitive = self.case_sensitive_phrases
        match_dagster_links = self.match_dagster_links
        messages_per_poll = self.messages_per_poll
        max_pages_per_poll = self.max_pages_per_poll
        process_backlog_on_first_run = self.process_backlog_on_first_run
        post_acknowledgement = self.post_acknowledgement
        on_unauthorized = self.on_unauthorized
        ack_template = self.ack_message_template
        unauthorized_template = self.unauthorized_message_template
        skip_in_branch_deployments = self.skip_in_branch_deployments
        default_status = dg.DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else dg.DefaultSensorStatus.STOPPED
        sensor_asset_selection = [dg.AssetKey(k.split("/")) for k in sorted(set(all_asset_keys))] or None

        def _match_trigger_or_link(text_lower: str, link_text: str) -> "tuple[Optional[Dict[str, Any]], str]":
            for tr in resolved_triggers:
                if any(p in text_lower for p in tr["phrases"]):
                    return tr, next(p for p in tr["phrases"] if p in text_lower)
            if match_dagster_links:
                targets = _extract_dagster_link_targets(link_text)
                if targets:
                    for tr in resolved_triggers:
                        for kind, ident in targets:
                            if (tr["mode"] == "asset" and kind == "asset" and ident in tr["keys"]) or (
                                tr["mode"] == "job" and kind == "job" and ident == tr["job_name"]
                            ):
                                return tr, f"(linked: {ident})"
            return None, ""

        def _is_authorized(tr: Dict[str, Any], sender_id: str, slack, email_cache: Dict[str, Optional[str]]) -> bool:
            identity = {sender_id.lower()} if sender_id else set()
            if resolve_requester_email and sender_id:
                if sender_id not in email_cache:
                    email_cache[sender_id] = slack.user_email(sender_id)
                email = email_cache[sender_id]
                if email:
                    identity.add(email.lower())
            owner_sets = tr["owner_sets"]
            checks = (identity & {o.lower() for o in s} for s in owner_sets)
            return all(checks) if require_all_owners else any(checks)

        def sensor_fn(context: dg.SensorEvaluationContext):
            if skip_in_branch_deployments and os.environ.get("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1":
                return dg.SkipReason("branch deployment -- skipping (skip_in_branch_deployments=True)")
            try:
                slack = _slack(bot_token_env_var, longest_wait=2)
            except Exception as e:  # noqa: BLE001 -- surfaced as a skip, not a sensor crash
                return dg.SkipReason(f"Slack auth failed: {e}")

            if not context.cursor:
                if not process_backlog_on_first_run:
                    return dg.SensorResult(cursor=_now_slack_ts(), skip_reason="First tick: seeding cursor to now (process_backlog_on_first_run=false) -- no channel history processed.")
                last_ts = "0"
            else:
                last_ts = context.cursor

            try:
                messages = slack.read_channel(channel_id, last_ts, messages_per_poll, max_pages_per_poll)
            except Exception as e:  # noqa: BLE001
                return dg.SkipReason(f"Could not read the channel: {e}")

            if not messages:
                return dg.SensorResult(cursor=last_ts, skip_reason="No new channel messages since last poll.")

            candidates = sorted(
                (m for m in messages if m.get("user") and not m.get("subtype") and not m.get("bot_id")),
                key=lambda m: float(m["ts"]),
            )
            new_cursor = max([m["ts"] for m in messages] + [last_ts], key=float)

            if not candidates:
                return dg.SensorResult(cursor=new_cursor, skip_reason="No new human-authored channel messages since last poll.")

            run_requests: List[dg.RunRequest] = []
            notes: List[str] = []
            email_cache: Dict[str, Optional[str]] = {}

            for m in candidates:
                text = m.get("text") or ""
                haystack = text if case_sensitive else text.lower()
                tr, phrase = _match_trigger_or_link(haystack, text)
                if tr is None:
                    continue

                sender_id = m.get("user") or ""

                if require_owner_authorization and not _is_authorized(tr, sender_id, slack, email_cache):
                    notes.append(f"message {m.get('ts')}: sender {sender_id or '?'} is not an authorized owner of {tr['label']!r} -- skipped.")
                    if post_acknowledgement and on_unauthorized == "reply":
                        try:
                            slack.reply(channel_id, m["ts"], _render_template(
                                unauthorized_template, target=tr["label"], requester=email_cache.get(sender_id) or sender_id, phrase=phrase,
                            ))
                        except Exception as e:  # noqa: BLE001 -- a failed courtesy reply must never block the gate
                            notes.append(f"message {m.get('ts')}: unauthorized-reply post failed: {e}")
                    continue

                run_key = f"{sensor_name}:{m.get('ts')}"
                if tr["mode"] == "job":
                    run_requests.append(dg.RunRequest(run_key=run_key, job_name=tr["job_name"]))
                else:
                    run_requests.append(dg.RunRequest(run_key=run_key, asset_selection=[dg.AssetKey(k.split("/")) for k in tr["keys"]]))

                if post_acknowledgement:
                    try:
                        slack.reply(channel_id, m["ts"], _render_template(
                            ack_template, target=tr["label"], requester=email_cache.get(sender_id) or sender_id, phrase=phrase,
                        ))
                    except Exception as e:  # noqa: BLE001 -- a failed courtesy reply must never block the launch
                        notes.append(f"message {m.get('ts')}: ack-reply post failed: {e}")

            for n in notes:
                context.log.info(n)

            if not run_requests:
                return dg.SensorResult(cursor=new_cursor, skip_reason="; ".join(notes) or "No authorized matches this poll.")
            return dg.SensorResult(run_requests=run_requests, cursor=new_cursor)

        # The sensor must declare what its RunRequests target, or Dagster refuses them at tick time
        # ("RunRequest for a sensor lacking a specified target"). Asset triggers -> asset_selection;
        # job triggers -> job_name, which Dagster allows for a single job only.
        trigger_job_names = sorted({tr["job_name"] for tr in resolved_triggers if tr["mode"] == "job"})
        sensor_target: Dict[str, Any] = {"asset_selection": sensor_asset_selection}
        if trigger_job_names and sensor_asset_selection is None and len(trigger_job_names) == 1:
            sensor_target = {"job_name": trigger_job_names[0]}
        elif trigger_job_names:
            import logging as _logging

            _logging.getLogger(__name__).warning(
                f"SlackRunRequestSensorComponent {sensor_name!r}: job triggers {trigger_job_names} cannot be targeted by name "
                "alongside asset triggers or another job (Dagster sensors accept one job_name); those "
                "RunRequests will not launch the named job. Use one sensor per job, or asset_selection triggers."
            )

        sensor = dg.sensor(
            name=sensor_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=default_status,
            **sensor_target,
        )(sensor_fn)

        return dg.Definitions(sensors=[sensor])
