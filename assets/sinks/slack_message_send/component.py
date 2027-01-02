"""SlackMessageSendComponent — post business-data-driven alerts to Slack.

Renders a templated message using upstream-row fields and posts it to a
Slack channel (or user, for a DM) — one message per row, or one digest
message summarizing the whole DataFrame.

Common use:
  - "Customer health score crossed threshold" -> ping #customer-success
  - "New high-value lead created" -> ping a sales channel with details
  - Daily digest: aggregated anomalies -> one summary message per run

Auth: reuse an existing `slack_resource` (SlackResourceComponent) via
`resource_key`, or authenticate directly with `token_env_var` (a Slack
bot token, xoxb-...). The bot needs the `chat:write` scope and must be
invited to the target channel (or share the IM with the target user).

!! Scope: business-data-driven alerts only, NOT run-status notifications !!
This component posts messages driven by WAREHOUSE DATA CONDITIONS
evaluated on an upstream asset's rows (e.g. "which customers just
crossed a health-score threshold") — it has no awareness of Dagster run
status, asset materialization success/failure, or freshness violations.

It is explicitly NOT a reimplementation of Dagster's own pipeline-health
notifications. For "this job failed" / "this asset failed to
materialize" / "this asset is stale" alerts, do NOT use this component —
instead pair the `slack_resource` (SlackResourceComponent) with a
Dagster run-status sensor or hook (`run_failure_sensor`,
`make_slack_on_run_failure_sensor`, etc.), or — if you're on Dagster+ —
use its built-in alert policies, which already cover run/check/freshness
events with zero code. Those two notification paths (run-health vs.
data-driven) are deliberately kept separate so teams don't confuse
"the pipeline broke" messages with "the data says something" messages.
"""
import re
from typing import Any, Dict, List, Optional, Literal

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


def _render(template: str, row: Dict[str, Any]) -> str:
    """Render `{column}` placeholders against a dict. Missing keys and
    pandas NaN (a float column of all-None values decays to NaN, not
    None) both yield empty string -- otherwise a NaN channel would render
    as the literal text "nan" and slip past a blank-channel check."""
    def sub(m):
        key = m.group(1)
        v = row.get(key)
        if v is None:
            return ""
        if isinstance(v, float) and pd.isna(v):
            return ""
        return str(v)
    return re.sub(r"\{(\w+)\}", sub, template)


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


def _post_slack_message(slack: SlackFunctions, channel: str, text: str, thread_ts: Optional[str] = None, **more: Any) -> Dict[str, Any]:
    """The one call that leaves this step, so tests can replace it."""
    return slack.post_message(channel, text, thread_ts=thread_ts, **more)


# BEGIN slack markdown (inlined per component; keep copies identical, see tests/test_slack_functions.py)
_CODE_FENCE_RE = re.compile(r"```.*?```", re.DOTALL)
_INLINE_CODE_RE = re.compile(r"`[^`\n]+`")
_TABLE_ROW_RE = re.compile(r"^[ \t]*\|(.+)\|[ \t]*$")
_TABLE_SEP_RE = re.compile(r"^[ \t]*\|?[\s:|-]+\|?[ \t]*$")


def _convert_markdown_tables(text: str) -> str:
    """Markdown tables (a header row, a `|---|---|`-shaped separator row, then data rows) become
    an aligned plain-text table wrapped in a code block -- Slack has no native table rendering."""
    lines = text.split("\n")
    out: List[str] = []
    i = 0
    while i < len(lines):
        if (
            _TABLE_ROW_RE.match(lines[i])
            and i + 1 < len(lines)
            and _TABLE_SEP_RE.match(lines[i + 1])
            and "-" in lines[i + 1]
        ):
            block = [lines[i]]
            i += 2  # header row consumed; separator row dropped entirely
            while i < len(lines) and _TABLE_ROW_RE.match(lines[i]):
                block.append(lines[i])
                i += 1
            rows = [[c.strip() for c in _TABLE_ROW_RE.match(ln).group(1).split("|")] for ln in block]
            width = max(len(r) for r in rows)
            widths = [max((len(r[c]) for r in rows if c < len(r)), default=0) for c in range(width)]
            rendered = "\n".join(
                " | ".join((r[c] if c < len(r) else "").ljust(widths[c]) for c in range(width)) for r in rows
            )
            out.append("```\n" + rendered + "\n```")
        else:
            out.append(lines[i])
            i += 1
    return "\n".join(out)


def _convert_markdown_to_mrkdwn(text: str) -> str:
    """Converts common LLM-written markdown to Slack's mrkdwn dialect -- Slack shows
    **bold**/[text](url)/# Heading/markdown tables as literal characters, not rendered; a model
    can be told to write mrkdwn instead, but a prompt can't be relied on. Code fences and inline
    code spans are protected before any other substitution runs (via placeholder swap, restored
    at the end) so a model's own code/examples are never rewritten."""
    if not text:
        return text

    placeholders: List[str] = []

    def _stash(m):
        placeholders.append(m.group(0))
        return f"\x00{len(placeholders) - 1}\x00"

    protected = _CODE_FENCE_RE.sub(_stash, text)
    protected = _INLINE_CODE_RE.sub(_stash, protected)

    protected = _convert_markdown_tables(protected)

    out_lines = []
    for line in protected.split("\n"):
        m = re.match(r"^(#{1,6})\s+(.*)$", line)
        if m:
            out_lines.append(f"*{m.group(2).strip()}*")
            continue
        m = re.match(r"^(\s*)[*-]\s+(.*)$", line)
        if m:
            out_lines.append(f"{m.group(1)}• {m.group(2)}")
            continue
        out_lines.append(line)
    protected = "\n".join(out_lines)

    protected = re.sub(r"\[([^\]]+)\]\((https?://[^\s)]+)\)", r"<\2|\1>", protected)
    protected = re.sub(r"\*\*(.+?)\*\*", r"*\1*", protected)
    protected = re.sub(r"__(.+?)__", r"*\1*", protected)

    return re.sub(r"\x00(\d+)\x00", lambda m: placeholders[int(m.group(1))], protected)
# END slack markdown


def _in_pieces(text: str, longest: int) -> List[str]:
    """The text in pieces of at most this many characters, between lines where that can be."""
    pieces: List[str] = []
    for line in text.split("\n"):
        while len(line) > longest:
            pieces.append(line[:longest])
            line = line[longest:]
        if pieces and len(pieces[-1]) + 1 + len(line) <= longest:
            pieces[-1] += "\n" + line
        else:
            pieces.append(line)
    return [p for p in pieces if p.strip()]


_CODE_RE = re.compile(r"(```.*?```|`[^`\n]*`)", re.S)
_DEAD_LINK_RE = re.compile(r"\[([^\]\n]+)\]\((?!(?:https?://|mailto:)[^)\s])[^)\n]*\)")


def _without_dead_links(text: str) -> str:
    """An AI sometimes makes a link with no address, such as [price](#). Its name stays; code is left alone."""
    return "".join(part if i % 2 else _DEAD_LINK_RE.sub(r"\1", part) for i, part in enumerate(_CODE_RE.split(text)))


def _layout(title: str, text: str, markdown: bool, footer: str) -> tuple:
    """(the message as plain text, its blocks). The text is what a notification shows, and what is sent if Slack refuses the blocks."""
    if markdown:
        # What an AI wrote can hold anything. "<!channel>" in it would wake everybody.
        text = re.sub(r"<([!@#])", "<\u200b\\1", text)
        text = _without_dead_links(text)
        plain = _convert_markdown_to_mrkdwn(text)
    else:
        plain = text
    said = "\n".join(x for x in (f"*{title}*" if title else "", plain) if x)
    if not (title or footer or markdown):
        return said, None
    blocks: List[Dict[str, Any]] = []
    if title:
        blocks.append({"type": "header", "text": {"type": "plain_text", "text": title if len(title) <= 150 else title[:149] + "\u2026"}})
    if markdown and text.strip() and len(text) <= 12000:   # Slack's limit
        blocks.append({"type": "markdown", "text": re.sub(r"(?m)^(\s*)\u2022\s+", r"\1- ", text)})
    else:
        blocks += [{"type": "section", "text": {"type": "mrkdwn", "text": p}} for p in _in_pieces(plain, 3000)[:47]]
    if footer:
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": footer[:3000]}]})
    return said, blocks


def _send(slack: SlackFunctions, log: Any, channel: str, text: str, thread_ts: Optional[str], blocks: Optional[List[Dict[str, Any]]]) -> None:
    if not blocks:
        _post_slack_message(slack, channel=channel, text=text, thread_ts=thread_ts)
        return
    try:
        _post_slack_message(slack, channel=channel, text=text, thread_ts=thread_ts, blocks=blocks, unfurl_links=False, unfurl_media=False)
    except Exception as e:  # noqa: BLE001
        if "block" not in str(getattr(e, "error", "")):
            raise
        log.warning(f"Slack refused the layout ({e}), so the message goes out as text.")
        _post_slack_message(slack, channel=channel, text=text, thread_ts=thread_ts)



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


# BEGIN partition date rows (inlined per component; keep copies identical, see tests/test_partition_date_rows.py)
def _in_partition_dates(context, values, date_key):
    """True for each date that falls inside the partition `date_key`: a day, hour, week or month (or a cron period).

    A date without a time zone counts as the partitions' own time zone."""
    import pandas as pd

    dates = pd.to_datetime(values, errors="coerce")
    missed = dates.isna() & values.notna()
    if missed.any() or dates.dtype == object:  # dates written in different ways in one column
        dates = pd.to_datetime(values, errors="coerce", format="mixed", utc=dates.dtype == object)
    try:
        partitions = context.assets_def.partitions_def
        for dimension in getattr(partitions, "partitions_defs", None) or ():
            if dimension.name == "date":
                partitions = dimension.partitions_def
        window = partitions.time_window_for_partition_key(str(date_key))
    except Exception:  # not a time partition: the key may still be a day, otherwise dates say nothing about it
        if pd.isna(pd.to_datetime(str(date_key), errors="coerce")):
            return dates.isna() | dates.notna()
        return dates.dt.strftime("%Y-%m-%d") == str(date_key)
    start, end = pd.Timestamp(window.start), pd.Timestamp(window.end)
    if dates.dt.tz is None:
        start, end = start.tz_localize(None), end.tz_localize(None)
    return (dates >= start) & (dates < end)
# END partition date rows


class SlackMessageSendComponent(Component, Model, Resolvable):
    """Post templated Slack messages, one per upstream DataFrame row (or one digest)."""

    asset_name: str = Field(description="Output asset name (summary row).")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key.")

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Resource key registered by a SlackResourceComponent. Takes priority "
            "over token_env_var when both are set."
        ),
    )
    token_env_var: Optional[str] = Field(
        default=None,
        description="Env var with a Slack bot token (xoxb-...). Used when resource_key is not set.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    mode: str = Field(
        default="per_row",
        description=(
            "'per_row': one Slack message per upstream row, using row fields in templates. "
            "'summary': one message per run, with all rows rendered in the body via summary_template."
        ),
    )

    channel_template: str = Field(
        description=(
            "Target channel/user template — `{column}` placeholders against upstream row. "
            "Example: '#customer-success' (literal) or '{slack_channel}' (per-row routing). "
            "Accepts a channel ID, a '#name', or a user ID for a DM."
        ),
    )
    message_template: str = Field(
        default="",
        description="Message text, with `{column}` placeholders. Supports Slack mrkdwn formatting.",
    )
    summary_template: Optional[str] = Field(
        default=None,
        description="For mode='summary', a template rendered against the whole DataFrame's row "
                    "summary (use `{row_count}` / `{table_md}`, a markdown table of up to 50 rows).",
    )
    title_template: Optional[str] = Field(
        default=None,
        description="Heading above the message, with `{column}` placeholders. At most 150 characters are shown.",
    )
    text_format: Literal["slack", "markdown"] = Field(
        default="slack",
        description=(
            "How the message is written. 'slack': Slack's own signs, such as *bold* and _italic_. "
            "'markdown': ordinary Markdown, as an AI writes it, with **bold**, [links](https://example.com), lists, > quotes, code and tables."
        ),
    )
    footer_template: Optional[str] = Field(
        default=None,
        description="Small grey line under the message, with `{column}` placeholders. For example 'From the morning report'.",
    )
    include_run_link: bool = Field(
        default=False,
        description="Add a link to the Dagster run under the message. Works by itself on Dagster+; elsewhere it needs webserver_base_url.",
    )
    webserver_base_url: Optional[str] = Field(
        default=None,
        description="Address of your Dagster, for the link to the run, such as 'https://dagster.example.com'. Not needed on Dagster+.",
    )
    thread_ts_column: Optional[str] = Field(
        default=None,
        description="Optional upstream column holding a thread_ts to reply in an existing thread, per row.",
    )

    dry_run: bool = Field(
        default=False,
        description="If True, render and log every message but don't post to Slack. Use for staging.",
    )
    max_send: Optional[int] = Field(
        default=None,
        description="Hard cap on messages sent per run. None = no limit.",
    )

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "fires one write covering the whole backfill range (the partition "
            "tokens reflect the full range, comma-joined for partition_key) "
            "rather than one write per partition. 'multi_run' launches one run "
            "per partition (optionally capped via backfill_policy_max_partitions_per_run). "
            "Leave unset for Dagster's default (one run per partition, uncapped). "
            "Ignored when partition_type is not set. 'single_run' requires a "
            "partition-range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager cannot "
            "persist a single_run output spanning multiple partitions and will "
            "raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key (e.g. 'customer_id').",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Slack Message Send', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if not self.resource_key and not self.token_env_var:
            raise ValueError(
                "SlackMessageSendComponent: supply resource_key (a registered "
                "SlackResourceComponent) OR token_env_var."
            )

        partitions_def = None
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _values = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _values:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_values)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        asset_name = self.asset_name
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key)
        resource_key = self.resource_key
        token_env = self.token_env_var
        mode = self.mode
        chan_t = self.channel_template
        msg_t = self.message_template
        summ_t = self.summary_template
        thread_col = self.thread_ts_column
        dry = self.dry_run
        cap = self.max_send
        title_t = self.title_template or ""
        markdown = self.text_format == "markdown"
        footer_t = self.footer_template or ""
        run_link, own_url = self.include_run_link, self.webserver_base_url

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Slack message send (mode={mode}).",
            group_name=self.group_name,
            kinds={"slack"},
            tags=self.tags or None,
            owners=self.owners or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            required_resource_keys={resource_key} if resource_key else set(),
            retry_policy=retry_policy,
            backfill_policy=backfill_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext, upstream: Any):
            # Defensive Output/MaterializeResult unwrap — see smtp_send_asset
            # for the rationale. Tolerates upstream authors who annotate
            # `-> Output` or return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned asset
            # consumes a partitioned upstream, Dagster's IO manager loads
            # ALL partitions as a dict; concat to a single DataFrame first.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                # One filter pass per partition key: a normal tick gives exactly one,
                # a single_run backfill gives the whole range. Rows are selected by
                # position so keys that match overlapping rows never duplicate them.
                _pk_base = upstream
                _pk_pos = _pk_base.reset_index(drop=True) if hasattr(_pk_base, 'reset_index') else _pk_base
                _pk_keep = set()
                _pk_filtered = False
                for _pk_iter in context.partition_keys:
                    upstream = _pk_pos
                    _pk = _pk_iter
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        upstream = upstream[_in_dates]
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        upstream = upstream[upstream[partition_static_column].astype(str) == _static_key]
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        upstream = upstream[upstream[partition_static_column].astype(str) == str(_pk)]
                    if upstream is not _pk_pos:
                        _pk_filtered = True
                        _pk_keep.update(upstream.index)
                upstream = _pk_base.iloc[sorted(_pk_keep)] if _pk_filtered else _pk_base

            if resource_key:
                _res = getattr(context.resources, resource_key)
                signed_in = _res.get_client()
                slack = SlackFunctions()  # also when the connection is dagster_slack's, which has only a client
                slack.get_client = lambda: signed_in
            else:
                slack = _slack(token_env)

            dagster_url = (own_url or getattr(context.instance, "dagit_url", None) or "").rstrip("/") if run_link else ""

            def laid_out(text: str, row: Dict[str, Any]) -> tuple:
                link = f"<{dagster_url}/runs/{context.run_id}|See the run>" if dagster_url else ""
                return _layout(_render(title_t, row).strip(), text, markdown, "  \u00b7  ".join(x for x in (_render(footer_t, row).strip(), link) if x))

            messages_built: List[Any] = []
            if mode == "per_row":
                for _, src in upstream.iterrows():
                    row = src.to_dict()
                    channel = _render(chan_t, row)
                    text = _render(msg_t, row) if msg_t else ""
                    thread_ts = None
                    if thread_col and row.get(thread_col) not in (None, ""):
                        thread_ts = str(row.get(thread_col))
                    messages_built.append((channel, *laid_out(text, row), thread_ts))
                    if cap is not None and len(messages_built) >= cap:
                        break
            elif mode == "summary":
                row = {"row_count": len(upstream)}
                if summ_t:
                    table_md = upstream.head(50).to_markdown(index=False) if not upstream.empty else "(empty)"
                    row["table_md"] = table_md
                channel = _render(chan_t, row)
                text = _render(msg_t, row) if msg_t else (summ_t or "")
                text = _render(text, row)
                messages_built.append((channel, *laid_out(text, row), None))
            else:
                raise ValueError(f"unknown mode={mode!r} (must be 'per_row' or 'summary')")

            sent, failed = 0, 0
            errors: List[str] = []
            if dry:
                for channel, text, _blocks, thread_ts in messages_built:
                    context.log.info(
                        f"[DRY-RUN] channel={channel!r} text={text!r} thread_ts={thread_ts}"
                    )
                sent = len(messages_built)
            else:
                for channel, text, blocks, thread_ts in messages_built:
                    if not channel:
                        failed += 1
                        errors.append("missing channel after template render")
                        continue
                    try:
                        _send(slack, context.log, channel, text, thread_ts, blocks)
                        sent += 1
                    except Exception as e:
                        failed += 1
                        errors.append(f"channel={channel}: {e}")
                        context.log.warning(f"Slack post failed channel={channel!r}: {e}")

            refused = [e for e in errors if e.startswith("channel=")]
            if refused and not sent:
                raise RuntimeError(f"Slack took none of the {failed} message(s). {refused[0]}")

            # Emit a one-row summary
            summary = pd.DataFrame([{
                "mode": mode,
                "messages_sent": sent,
                "messages_failed": failed,
                "dry_run": dry,
            }])
            metadata: Dict[str, Any] = {
                "messages_sent": MetadataValue.int(sent),
                "messages_failed": MetadataValue.int(failed),
                "dry_run": MetadataValue.bool(dry),
            }
            if errors:
                metadata["first_errors"] = MetadataValue.json(errors[:5])
            return Output(value=summary, metadata=metadata)

        return Definitions(assets=[_asset])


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
