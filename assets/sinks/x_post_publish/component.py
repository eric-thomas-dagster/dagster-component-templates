"""XPostPublishComponent -- publish posts (and threads) to X from an upstream asset.

The upstream asset can be:
  * a DataFrame        -- one post per row, from `text_column`
  * a string           -- e.g. an agentic_pipeline step's text; split into several posts on `post_separator`
  * a list of strings  -- one post each
  * a dict             -- its `text` (or `output`) key, then as a string

Safe by default:
  * dry_run is ON until you turn it off: every post is validated and logged, nothing is sent.
  * max_posts_per_run (default 1) caps what one run can publish; extra posts are reported as `skipped_cap`.
  * Every post is length-checked (X's weighted count: URLs count 23, most emoji/CJK count 2) BEFORE anything is
    sent, so a too-long post fails the run without publishing half a batch.
  * ledger_path (optional) records a hash of everything published; a retry, re-run or backfill skips posts that
    already went out instead of double-posting.

Threads: set `thread_separator` (e.g. "\n\n") and each post is split into parts published as a reply chain.

Auth (user context, so posts come from your account):
  * auth_mode=oauth1 (recommended): X_API_KEY, X_API_SECRET, X_ACCESS_TOKEN, X_ACCESS_TOKEN_SECRET env vars from
    the app's "Keys and tokens" page. These do not expire.
  * auth_mode=oauth2: a user access token (OAuth 2.0 PKCE, scopes tweet.write tweet.read users.read) in
    X_USER_ACCESS_TOKEN. These expire after 2 hours, so something else must refresh it.
"""
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
import pandas as pd
from pydantic import Field, model_validator

X_API_URL = "https://api.x.com/2/tweets"
_URL_RE = re.compile(r"https?://\S+")


def x_weighted_length(text: str) -> int:
    """X's weighted character count (twitter-text v3): URLs count 23; code points in Latin/punctuation ranges
    count 1, everything else (CJK, most emoji) counts 2."""
    total = 0
    for part in _URL_RE.split(text):
        for ch in part:
            cp = ord(ch)
            light = cp <= 4351 or 8192 <= cp <= 8205 or 8208 <= cp <= 8223 or 8242 <= cp <= 8247
            total += 1 if light else 2
    return total + 23 * len(_URL_RE.findall(text))


# BEGIN social-post input helpers (inlined per component; keep copies identical in x_post_publish / linkedin_post_publish)
def extract_post_texts(upstream: Any, *, text_column: Optional[str], post_separator: Optional[str]) -> List[str]:
    """Normalize what an upstream asset returns into a list of post texts (blank ones dropped)."""
    if hasattr(upstream, "value") and hasattr(upstream, "metadata"):  # an Output/MaterializeResult wrapper
        upstream = upstream.value
    if isinstance(upstream, pd.DataFrame):
        if not text_column:
            raise ValueError("upstream is a DataFrame: set text_column to the column holding the post text")
        if text_column not in upstream.columns:
            raise ValueError(f"text_column {text_column!r} not in upstream columns {list(upstream.columns)}")
        items = [v for v in upstream[text_column].tolist() if isinstance(v, str)]
    elif isinstance(upstream, dict):
        key = text_column if text_column and text_column in upstream else next(
            (k for k in ("text", "output", "content") if k in upstream), None)
        if key is None:
            raise ValueError(f"upstream is a dict without a text key; set text_column (keys: {sorted(upstream)})")
        return extract_post_texts(upstream[key], text_column=None, post_separator=post_separator)
    elif isinstance(upstream, (list, tuple)):
        items = [str(v) for v in upstream if v is not None]
    elif isinstance(upstream, str):
        items = [upstream]
    else:
        raise ValueError(f"unsupported upstream type {type(upstream).__name__}: expected DataFrame, str, list or dict")
    if post_separator:
        items = [part for item in items for part in item.split(post_separator)]
    return [t.strip() for t in items if t and t.strip()]


def post_hash(text: str) -> str:
    return hashlib.sha256(" ".join(text.split()).encode("utf-8")).hexdigest()[:16]


def read_ledger(path: Optional[str]) -> set:
    if not path or not os.path.exists(path):
        return set()
    seen = set()
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                seen.add(json.loads(line)["hash"])
            except (ValueError, KeyError):
                continue
    return seen


def append_ledger(path: Optional[str], entry: Dict[str, Any]) -> None:
    if not path:
        return
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")
# END social-post input helpers


def _http_post(url: str, *, json_body: Dict[str, Any], auth: Any = None, headers: Optional[Dict[str, str]] = None):
    """The one network call -- tests monkeypatch this."""
    import requests
    return requests.post(url, json=json_body, auth=auth, headers=headers or {}, timeout=30)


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


class XPostPublishComponent(dg.Component, dg.Model, dg.Resolvable):
    """Publish posts or threads to X from an upstream asset (DataFrame rows, agent text, or a list)."""

    asset_name: str = Field(description="Name of the asset this component creates (one row per post: status, id, url).")
    upstream_asset_key: Union[str, List[str]] = Field(description="Asset holding the posts: a DataFrame, a string (e.g. an agentic_pipeline step), a list of strings, or a dict.")
    text_column: Optional[str] = Field(default=None, description="DataFrame upstream: the column with the post text. Dict upstream: the key (default: text/output/content).")
    post_separator: Optional[str] = Field(
        default=None,
        description="Split upstream text into several posts on this string, e.g. '\\n---\\n' when an agent writes 5 posts in one answer.")
    thread_separator: Optional[str] = Field(
        default=None, description="If set, each post is split on this string and published as a thread (each part a reply to the previous).")
    dry_run: bool = Field(default=True, description="Validate and log every post but send nothing. On by default: set false to publish.")
    max_posts_per_run: int = Field(default=1, description="Most posts (threads count once) one run may publish. Extra posts are reported as skipped_cap.")
    max_chars: int = Field(default=280, description="Weighted length limit per post. 280 for standard accounts; Premium accounts may raise it.")
    ledger_path: Optional[str] = Field(
        default=None,
        description="JSONL file recording everything published. Posts already in it are skipped, so retries and re-runs never double-post.")
    fail_on_error: bool = Field(default=True, description="Fail the run if any post fails to publish (after trying the rest).")
    auth_mode: Literal["oauth1", "oauth2"] = Field(default="oauth1", description="oauth1: four app/user keys (don't expire). oauth2: a user access token (expires in 2 hours).")
    api_key_env_var: str = Field(default="X_API_KEY", description="oauth1: env var with the app's API key (consumer key).", json_schema_extra={"ui:widget": "env_var"})
    api_secret_env_var: str = Field(default="X_API_SECRET", description="oauth1: env var with the app's API key secret.", json_schema_extra={"ui:widget": "env_var"})
    access_token_env_var: str = Field(default="X_ACCESS_TOKEN", description="oauth1: env var with the user's access token.", json_schema_extra={"ui:widget": "env_var"})
    access_token_secret_env_var: str = Field(default="X_ACCESS_TOKEN_SECRET", description="oauth1: env var with the user's access token secret.", json_schema_extra={"ui:widget": "env_var"})
    oauth2_token_env_var: str = Field(default="X_USER_ACCESS_TOKEN", description="oauth2: env var with an OAuth 2.0 user access token (tweet.write scope).", json_schema_extra={"ui:widget": "env_var"})
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _check(self):
        if self.max_posts_per_run < 1:
            raise ValueError("max_posts_per_run must be at least 1")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="X Post Publish", editable=True)

    def _auth(self):
        if self.auth_mode == "oauth2":
            token = os.environ.get(self.oauth2_token_env_var)
            if not token:
                raise RuntimeError(f"auth_mode=oauth2 needs a user access token in {self.oauth2_token_env_var}")
            return None, {"Authorization": f"Bearer {token}"}
        names = [self.api_key_env_var, self.api_secret_env_var, self.access_token_env_var, self.access_token_secret_env_var]
        values = [os.environ.get(n) for n in names]
        missing = [n for n, v in zip(names, values) if not v]
        if missing:
            raise RuntimeError(f"auth_mode=oauth1 needs env vars {missing}")
        try:
            from requests_oauthlib import OAuth1
        except ImportError as exc:
            raise ImportError("auth_mode=oauth1 needs requests-oauthlib: pip install requests-oauthlib") from exc
        return OAuth1(*values), {}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or "Publishes posts to X.",
            kinds={"x", "python"},
        )
        def _publish(context: dg.AssetExecutionContext, upstream: Any):
            return component._run(context, upstream)

        return dg.Definitions(assets=[_publish])

    def _run(self, context, upstream):
        posts = extract_post_texts(upstream, text_column=self.text_column, post_separator=self.post_separator)
        threads = [[p.strip() for p in t.split(self.thread_separator) if p.strip()] if self.thread_separator else [t]
                   for t in posts]
        too_long = [(i, j, x_weighted_length(part)) for i, th in enumerate(threads) for j, part in enumerate(th)
                    if x_weighted_length(part) > self.max_chars]
        if too_long:  # checked for EVERY post before any is sent
            detail = "; ".join(f"post {i + 1} part {j + 1}: {n} chars" for i, j, n in too_long[:5])
            raise ValueError(f"{len(too_long)} post part(s) over max_chars={self.max_chars} (weighted): {detail}")

        seen = read_ledger(self.ledger_path)
        auth, headers = (None, {}) if self.dry_run else self._auth()
        rows, published, errors = [], 0, []
        for i, thread in enumerate(threads):
            text = (self.thread_separator or "").join(thread) if self.thread_separator else thread[0]
            h = post_hash(text)
            row = {"post_index": i, "text": text, "parts": len(thread), "hash": h, "status": None, "post_id": None,
                   "url": None, "error": None}
            if h in seen:
                row["status"] = "skipped_duplicate"
            elif published >= self.max_posts_per_run:
                row["status"] = "skipped_cap"
            elif self.dry_run:
                row["status"] = "dry_run"
                published += 1
                context.log.info(f"[DRY-RUN] X post {i + 1} ({len(thread)} part(s)):\n" + "\n---\n".join(thread))
            else:
                ids: List[str] = []
                try:
                    for part in thread:
                        body: Dict[str, Any] = {"text": part}
                        if ids:
                            body["reply"] = {"in_reply_to_tweet_id": ids[-1]}
                        resp = _http_post(X_API_URL, json_body=body, auth=auth, headers=headers)
                        if resp.status_code >= 400:
                            raise RuntimeError(_x_error(resp))
                        ids.append(str(resp.json()["data"]["id"]))
                    row.update(status="published", post_id=ids[0], url=f"https://x.com/i/web/status/{ids[0]}")
                    published += 1
                    seen.add(h)
                    append_ledger(self.ledger_path, {"hash": h, "post_id": ids[0], "thread_ids": ids, "platform": "x",
                                                     "at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
                except Exception as e:  # keep going; a partial thread is reported with what got out
                    row.update(status="failed" if not ids else "partial_thread", post_id=ids[0] if ids else None,
                               url=f"https://x.com/i/web/status/{ids[0]}" if ids else None, error=str(e))
                    errors.append(f"post {i + 1}: {e}")
                    if ids:  # never re-post the parts that went out
                        append_ledger(self.ledger_path, {"hash": h, "post_id": ids[0], "thread_ids": ids, "platform": "x", "partial": True,
                                                         "at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
            rows.append(row)

        df = pd.DataFrame(rows, columns=["post_index", "text", "parts", "hash", "status", "post_id", "url", "error"])
        counts = df["status"].value_counts().to_dict() if len(df) else {}
        context.add_output_metadata({
            "dry_run": self.dry_run, "posts_in": len(threads), "status_counts": dg.MetadataValue.json(counts),
            "urls": dg.MetadataValue.json([u for u in df["url"].tolist() if u]),
        })
        if errors and self.fail_on_error:
            raise RuntimeError(f"{len(errors)} X post(s) failed: " + "; ".join(errors[:5]))
        return df


def _x_error(resp) -> str:
    try:
        body = resp.json()
        detail = body.get("detail") or body.get("title") or json.dumps(body)[:300]
    except Exception:
        detail = getattr(resp, "text", "")[:300]
    hints = {401: " (check the keys/token)", 403: " (app needs Read and Write permission, or this is a duplicate post)",
             429: " (rate limit or plan quota reached)"}
    return f"X API HTTP {resp.status_code}: {detail}{hints.get(resp.status_code, '')}"
