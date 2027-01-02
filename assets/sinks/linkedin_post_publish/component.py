"""LinkedInPostPublishComponent -- publish posts to a LinkedIn member profile or company page from an upstream asset.

The upstream asset can be:
  * a DataFrame        -- one post per row, from `text_column` (optionally a link per row from `link_column`)
  * a string           -- e.g. an agentic_pipeline step's text; split into several posts on `post_separator`
  * a list of strings  -- one post each
  * a dict             -- its `text` (or `output`) key, then as a string

Safe by default:
  * dry_run is ON until you turn it off: every post is validated and logged, nothing is sent.
  * max_posts_per_run (default 1) caps what one run can publish; extra posts are reported as `skipped_cap`.
  * Every post is length-checked (3,000 characters) BEFORE anything is sent.
  * ledger_path (optional) records a hash of everything published, so a retry, re-run or backfill never
    double-posts.

Text is converted to LinkedIn's "little text" format: reserved characters are escaped (an unescaped `(` or `@`
truncates the post or gets it rejected), and `#hashtags` become real hashtags.

Auth: a 3-legged OAuth access token in LINKEDIN_ACCESS_TOKEN, with scope w_member_social (posting as a member,
author urn:li:person:...) or w_organization_social (posting as a page you administer, author
urn:li:organization:...). LinkedIn tokens last 60 days.
"""
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
import pandas as pd
from pydantic import Field, model_validator

LINKEDIN_POSTS_URL = "https://api.linkedin.com/rest/posts"
MAX_COMMENTARY_CHARS = 3000
_RESERVED = set("\\|{}@[]()<>#*_~")
_HASHTAG_RE = re.compile(r"(?<!\w)#(\w+)")


def _escape(text: str) -> str:
    return "".join("\\" + ch if ch in _RESERVED else ch for ch in text)


def to_little_text(text: str, convert_hashtags: bool = True) -> str:
    """Escape LinkedIn little-text reserved characters; turn #word into a hashtag element. Hashtags are found in
    the raw text first, so a tag like #data_eng keeps its underscore."""
    if not convert_hashtags:
        return _escape(text)
    out, pos = [], 0
    for m in _HASHTAG_RE.finditer(text):
        out.append(_escape(text[pos:m.start()]))
        out.append("{hashtag|\\#|" + m.group(1) + "}")
        pos = m.end()
    out.append(_escape(text[pos:]))
    return "".join(out)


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


def _http_post(url: str, *, json_body: Dict[str, Any], headers: Dict[str, str]):
    """The one network call -- tests monkeypatch this."""
    import requests
    return requests.post(url, json=json_body, headers=headers, timeout=30)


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


class LinkedInPostPublishComponent(dg.Component, dg.Model, dg.Resolvable):
    """Publish posts to a LinkedIn profile or company page from an upstream asset (DataFrame rows, agent text, or a list)."""

    asset_name: str = Field(description="Name of the asset this component creates (one row per post: status, urn, url).")
    upstream_asset_key: Union[str, List[str]] = Field(description="Asset holding the posts: a DataFrame, a string (e.g. an agentic_pipeline step), a list of strings, or a dict.")
    author_urn: Optional[str] = Field(
        default=None, description="Who posts: urn:li:person:<id> (needs w_member_social) or urn:li:organization:<id> (needs w_organization_social).")
    author_urn_env_var: Optional[str] = Field(default=None, description="Alternative to author_urn: env var holding it.", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a LinkedIn login in this project (a service_login_resource component). It fills in whichever of these are left empty: access_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    access_token_env_var: str = Field(default="LINKEDIN_ACCESS_TOKEN", description="Env var with a LinkedIn OAuth access token.", json_schema_extra={"ui:widget": "env_var"})
    text_column: Optional[str] = Field(default=None, description="DataFrame upstream: the column with the post text. Dict upstream: the key (default: text/output/content).")
    post_separator: Optional[str] = Field(
        default=None, description="Split upstream text into several posts on this string, e.g. '\\n---\\n' when an agent writes 5 posts in one answer.")
    link_column: Optional[str] = Field(default=None, description="DataFrame upstream: column with a URL to attach to each post as an article link.")
    link_title_column: Optional[str] = Field(default=None, description="DataFrame upstream: column with the link's title (default: the URL).")
    link_url: Optional[str] = Field(default=None, description="A URL attached to every post (when there is no link_column).")
    link_title: Optional[str] = Field(default=None, description="Title for link_url (default: the URL).")
    visibility: Literal["PUBLIC", "CONNECTIONS"] = Field(default="PUBLIC", description="PUBLIC, or CONNECTIONS (member posts only).")
    convert_hashtags: bool = Field(default=True, description="Turn #word into a LinkedIn hashtag. Off: '#' is posted as plain text.")
    dry_run: bool = Field(default=True, description="Validate and log every post but send nothing. On by default: set false to publish.")
    max_posts_per_run: int = Field(default=1, description="Most posts one run may publish. Extra posts are reported as skipped_cap.")
    ledger_path: Optional[str] = Field(
        default=None, description="JSONL file recording everything published. Posts already in it are skipped, so retries and re-runs never double-post.")
    fail_on_error: bool = Field(default=True, description="Fail the run if any post fails to publish (after trying the rest).")
    linkedin_version: str = Field(
        default="202610", description="LinkedIn-Version header (YYYYMM). LinkedIn retires versions after about a year; if it answers HTTP 426, set a newer month.")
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
        if self.author_urn and not re.match(r"^urn:li:(person|organization):\S+$", self.author_urn):
            raise ValueError("author_urn must look like urn:li:person:<id> or urn:li:organization:<id>")
        if not re.fullmatch(r"\d{6}", self.linkedin_version):
            raise ValueError("linkedin_version must be YYYYMM, e.g. 202610")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="LinkedIn Post Publish", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"access_token_env_var": "secret_env_var"}, service="LinkedIn")
        component = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or "Publishes posts to LinkedIn.",
            kinds={"linkedin", "python"},
        )
        def _publish(context: dg.AssetExecutionContext, upstream: Any):
            return component._run(context, upstream)

        return dg.Definitions(assets=[_publish])

    def _posts(self, upstream: Any) -> List[Tuple[str, Optional[str], Optional[str]]]:
        """(text, link, link_title) per post."""
        value = upstream.value if hasattr(upstream, "value") and hasattr(upstream, "metadata") else upstream
        if isinstance(value, pd.DataFrame) and self.link_column:
            if self.post_separator:
                raise ValueError("link_column and post_separator can't be combined: a row's link would be ambiguous")
            texts = extract_post_texts(value, text_column=self.text_column, post_separator=None)
            out = []
            for _, row in value.iterrows():
                text = row.get(self.text_column)
                if not isinstance(text, str) or not text.strip():
                    continue
                link = row.get(self.link_column)
                link = link if isinstance(link, str) and link.strip() else None
                title = row.get(self.link_title_column) if self.link_title_column else None
                out.append((text.strip(), link, title if isinstance(title, str) and title.strip() else None))
            assert len(out) == len(texts)
            return out
        return [(t, self.link_url, self.link_title) for t in
                extract_post_texts(value, text_column=self.text_column, post_separator=self.post_separator)]

    def _run(self, context, upstream):
        posts = self._posts(upstream)
        too_long = [(i, len(t)) for i, (t, _, _) in enumerate(posts) if len(t) > MAX_COMMENTARY_CHARS]
        if too_long:
            detail = "; ".join(f"post {i + 1}: {n} chars" for i, n in too_long[:5])
            raise ValueError(f"{len(too_long)} post(s) over LinkedIn's {MAX_COMMENTARY_CHARS} characters: {detail}")

        author = self.author_urn or (os.environ.get(self.author_urn_env_var) if self.author_urn_env_var else None)
        headers: Dict[str, str] = {}
        if not self.dry_run:
            if not author:
                raise RuntimeError("set author_urn (or author_urn_env_var) to urn:li:person:<id> or urn:li:organization:<id>")
            token = os.environ.get(self.access_token_env_var)
            if not token:
                raise RuntimeError(f"no LinkedIn access token in {self.access_token_env_var}")
            headers = {"Authorization": f"Bearer {token}", "LinkedIn-Version": self.linkedin_version,
                       "X-Restli-Protocol-Version": "2.0.0", "Content-Type": "application/json"}

        seen = read_ledger(self.ledger_path)
        rows, published, errors = [], 0, []
        for i, (text, link, title) in enumerate(posts):
            h = post_hash(text + "|" + (link or ""))
            row = {"post_index": i, "text": text, "link": link, "hash": h, "status": None, "post_urn": None, "url": None, "error": None}
            if h in seen:
                row["status"] = "skipped_duplicate"
            elif published >= self.max_posts_per_run:
                row["status"] = "skipped_cap"
            elif self.dry_run:
                row["status"] = "dry_run"
                published += 1
                context.log.info(f"[DRY-RUN] LinkedIn post {i + 1} as {author or '<author_urn not set>'}"
                                 f"{' with link ' + link if link else ''}:\n{text}")
            else:
                body: Dict[str, Any] = {
                    "author": author, "commentary": to_little_text(text, self.convert_hashtags), "visibility": self.visibility,
                    "distribution": {"feedDistribution": "MAIN_FEED", "targetEntities": [], "thirdPartyDistributionChannels": []},
                    "lifecycleState": "PUBLISHED", "isReshareDisabledByAuthor": False,
                }
                if link:
                    body["content"] = {"article": {"source": link, "title": title or link}}
                try:
                    resp = _http_post(LINKEDIN_POSTS_URL, json_body=body, headers=headers)
                    if resp.status_code >= 400:
                        raise RuntimeError(_linkedin_error(resp))
                    urn = resp.headers.get("x-restli-id") or resp.headers.get("X-RestLi-Id")
                    row.update(status="published", post_urn=urn, url=f"https://www.linkedin.com/feed/update/{urn}/" if urn else None)
                    published += 1
                    seen.add(h)
                    append_ledger(self.ledger_path, {"hash": h, "post_urn": urn, "platform": "linkedin",
                                                     "at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
                except Exception as e:
                    row.update(status="failed", error=str(e))
                    errors.append(f"post {i + 1}: {e}")
            rows.append(row)

        df = pd.DataFrame(rows, columns=["post_index", "text", "link", "hash", "status", "post_urn", "url", "error"])
        counts = df["status"].value_counts().to_dict() if len(df) else {}
        context.add_output_metadata({
            "dry_run": self.dry_run, "posts_in": len(posts), "status_counts": dg.MetadataValue.json(counts),
            "urls": dg.MetadataValue.json([u for u in df["url"].tolist() if u]),
        })
        if errors and self.fail_on_error:
            raise RuntimeError(f"{len(errors)} LinkedIn post(s) failed: " + "; ".join(errors[:5]))
        return df


def _linkedin_error(resp) -> str:
    try:
        body = resp.json()
        detail = body.get("message") or json.dumps(body)[:300]
    except Exception:
        detail = getattr(resp, "text", "")[:300]
    hints = {401: " (token expired or invalid; LinkedIn tokens last 60 days)",
             403: " (token lacks w_member_social / w_organization_social, or you don't administer this page)",
             422: " (LinkedIn rejected the post body)", 426: " (linkedin_version is retired; set a newer YYYYMM)",
             429: " (rate limit reached)"}
    return f"LinkedIn API HTTP {resp.status_code}: {detail}{hints.get(resp.status_code, '')}"
