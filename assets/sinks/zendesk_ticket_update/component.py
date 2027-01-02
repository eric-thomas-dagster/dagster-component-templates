"""ZendeskTicketUpdateComponent -- write back to Zendesk tickets from the rows of an upstream DataFrame.

One ticket update per row (`PUT /api/v2/tickets/{id}.json`): a comment (public reply
or internal note), status, priority, tags to add / remove, assignee and custom
fields, each read from a column. The asset's output is a DataFrame with one row per
input row: the ticket id, the changes requested, a status and any error. Use it
after an agent or a rules step that triages tickets or drafts replies.

Safe by default:
  * Comments are internal notes unless the row's `public_column` says otherwise or
    `default_public: true` is set.
  * A row with nothing to change is skipped without an API call.
  * Never posts twice: every row has an idempotency key (the row's
    `idempotency_key_column` value, or one derived from the ticket id + the change
    set). The update also adds the tag `dagster-update-<hash of the key>` to the
    ticket, and before updating, the ticket is read and the row skipped if it already
    carries that tag -- so a retry or re-run does not post the same reply again. A
    row repeating a key handled earlier in the same run is skipped without a call.
  * `dry_run` validates and logs every row and makes no API calls at all.

Errors: a failing row is recorded (`status=error`, `error=<message>`) and the
remaining rows are still processed. With `fail_on_error` (default on) the run then
fails, listing the errors; updates already applied are safe to retry because of the
idempotency tag. HTTP 429 responses are retried after the `Retry-After` delay.

Auth: Zendesk API token auth -- the agent email (`email`, or the env var named by
`email_env_var`) and the API token in the env var named by `api_token_env_var`
(default ZENDESK_API_TOKEN), read at run time only. Same convention as
`zendesk_ticket_sensor` / `zendesk_resource`.
"""
import hashlib
import json
import os
import time
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator

VALID_STATUSES = ("new", "open", "pending", "hold", "solved", "closed")
VALID_PRIORITIES = ("low", "normal", "high", "urgent")
MARKER_TAG_PREFIX = "dagster-update-"
_OUTPUT_COLUMNS = [
    "row_index", "ticket_id", "action", "status", "comment_public", "ticket_status",
    "idempotency_key", "marker_tag", "error",
]
# Column fields whose default names are used only when that column exists upstream.
_OPTIONAL_COLUMN_FIELDS = (
    "comment_column", "public_column", "status_column", "priority_column", "add_tags_column",
    "remove_tags_column", "assignee_id_column", "custom_fields_column", "idempotency_key_column",
)


def _is_blank(value: Any) -> bool:
    import math

    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    if isinstance(value, str) and not value.strip():
        return True
    if isinstance(value, (list, tuple, dict, set)) and len(value) == 0:
        return True
    try:
        import pandas as pd

        if value is pd.NA or value is pd.NaT:
            return True
    except Exception:  # pragma: no cover - pandas always present at runtime
        pass
    return False


def parse_ticket_id(value: Any) -> int:
    if _is_blank(value) or isinstance(value, bool):
        raise ValueError("ticket id is blank")
    try:
        number = float(str(value).strip().lstrip("#"))
    except ValueError:
        raise ValueError(f"ticket id must be a positive integer, got {value!r}") from None
    if not number.is_integer() or number <= 0:
        raise ValueError(f"ticket id must be a positive integer, got {value!r}")
    return int(number)


def parse_bool(value: Any) -> Optional[bool]:
    """Truthy/falsy cell -> bool; blank -> None. Accepts public/internal too."""
    if _is_blank(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("true", "t", "yes", "y", "1", "public", "reply"):
        return True
    if text in ("false", "f", "no", "n", "0", "internal", "private", "note"):
        return False
    raise ValueError(f"public must be true/false (or public/internal), got {value!r}")


def parse_tags(value: Any) -> List[str]:
    """A list, or a string split on commas/whitespace (Zendesk tags never contain spaces)."""
    if _is_blank(value):
        return []
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("["):
            try:
                value = json.loads(text)
            except ValueError:
                value = text
        if isinstance(value, str):
            items = value.replace(",", " ").split()
            return list(dict.fromkeys(t.strip() for t in items if t.strip()))
    if hasattr(value, "tolist"):  # numpy array
        value = value.tolist()
    if isinstance(value, (list, tuple, set)):
        return list(dict.fromkeys(str(t).strip() for t in value if not _is_blank(t)))
    return [str(value).strip()]


def parse_custom_fields(value: Any) -> List[Dict[str, Any]]:
    """{field_id: value} or [{"id": .., "value": ..}], as an object or a JSON string."""
    if _is_blank(value):
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            raise ValueError(f"custom fields must be a JSON object or list, got {value[:80]!r}") from None
    if isinstance(value, dict):
        items = [{"id": k, "value": v} for k, v in value.items()]
    elif isinstance(value, (list, tuple)):
        items = list(value)
    else:
        raise ValueError(f"custom fields must be a dict or list, got {type(value).__name__}")
    out = []
    for item in items:
        if not isinstance(item, dict) or "id" not in item or "value" not in item:
            raise ValueError(f"each custom field needs an id and a value, got {item!r}")
        try:
            field_id = int(str(item["id"]).strip())
        except ValueError:
            raise ValueError(f"custom field id must be numeric, got {item['id']!r}") from None
        out.append({"id": field_id, "value": item["value"]})
    return out


def derive_idempotency_key(ticket_id: int, changes: Dict[str, Any]) -> str:
    """Deterministic key from the ticket id and the full change set."""
    payload = json.dumps({"ticket_id": ticket_id, **changes}, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


def marker_tag_for(key: str) -> str:
    return MARKER_TAG_PREFIX + hashlib.sha256(str(key).encode("utf-8")).hexdigest()[:16]


def _normalize_subdomain(value: str) -> str:
    text = value.strip()
    for prefix in ("https://", "http://"):
        if text.startswith(prefix):
            text = text[len(prefix):]
    text = text.split("/")[0]
    if text.endswith(".zendesk.com"):
        text = text[: -len(".zendesk.com")]
    return text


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


class ZendeskTicketUpdateComponent(dg.Component, dg.Model, dg.Resolvable):
    """Update Zendesk tickets from the rows of an upstream DataFrame (one update per row).

    Example:
        ```yaml
        type: dagster_community_components.ZendeskTicketUpdateComponent
        attributes:
          asset_name: zendesk_replies_posted
          upstream_asset_key: drafted_replies
          subdomain: mycompany
          email: support-bot@mycompany.com
          api_token_env_var: ZENDESK_API_TOKEN
          ticket_id_column: ticket_id
          comment_column: reply_text
          public_column: send_publicly
          status_column: new_status
          add_tags_column: tags_to_add
          dry_run: true
        ```
    """

    asset_name: str = Field(description="Name of the asset this component creates (one row per input row: ticket id, action, status, error).")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset providing the DataFrame of ticket updates, one row per update.")

    subdomain: Optional[str] = Field(
        default=None,
        description="Zendesk subdomain, e.g. 'mycompany' for mycompany.zendesk.com. Unset reads the env var named by subdomain_env_var.",
    )
    subdomain_env_var: str = Field(
        default="ZENDESK_SUBDOMAIN",
        description="Env var holding the Zendesk subdomain, used when subdomain is unset.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    email: Optional[str] = Field(
        default=None,
        description="Zendesk agent email used with the API token (updates and comments are authored by this agent). Unset reads the env var named by email_env_var.",
    )
    email_env_var: str = Field(
        default="ZENDESK_EMAIL",
        description="Env var holding the Zendesk agent email, used when email is unset.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Zendesk connection in this project (a zendesk_resource component). It fills in whichever of these are left empty: subdomain, email, api_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_token_env_var: str = Field(
        default="ZENDESK_API_TOKEN",
        description="Env var holding the Zendesk API token, read at run time. Not needed for dry_run.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    ticket_id_column: str = Field(default="ticket_id", description="Column holding the Zendesk ticket id to update (required in the upstream DataFrame).")
    comment_column: str = Field(
        default="comment",
        description="Column holding the comment body to add. Blank cells add no comment. Used only if the column exists, unless set explicitly.",
    )
    public_column: str = Field(
        default="public",
        description="Column saying whether the comment is a public reply (true / public) or an internal note (false / internal). Blank cells use default_public.",
    )
    default_public: bool = Field(
        default=False,
        description="Visibility of comments whose public cell is blank or absent. Default false: comments are internal notes unless a row says otherwise.",
    )
    status_column: str = Field(default="status", description="Column holding the new ticket status: new, open, pending, hold, solved or closed.")
    priority_column: str = Field(default="priority", description="Column holding the new ticket priority: low, normal, high or urgent.")
    add_tags_column: str = Field(default="add_tags", description="Column holding tags to add: a list or a comma/space-separated string.")
    remove_tags_column: str = Field(default="remove_tags", description="Column holding tags to remove: a list or a comma/space-separated string.")
    assignee_id_column: str = Field(default="assignee_id", description="Column holding the Zendesk user id to assign the ticket to.")
    custom_fields_column: str = Field(
        default="custom_fields",
        description="Column holding custom field values: a dict {field_id: value}, a list of {id, value}, or the same as a JSON string.",
    )
    idempotency_key_column: str = Field(
        default="idempotency_key",
        description=(
            "Column holding a per-row idempotency key. Blank or absent derives one from the ticket id + the change set, "
            "so re-running the same row never posts the same reply twice."
        ),
    )
    record_idempotency_tag: bool = Field(
        default=True,
        description=(
            "Add a dagster-update-<hash> tag to each updated ticket and skip rows whose ticket already carries it "
            "(one ticket read per row). Turn off to apply every row unconditionally."
        ),
    )
    max_retries: int = Field(default=3, description="Retries per request on HTTP 429 (waits for the Retry-After header each time).")
    dry_run: bool = Field(default=False, description="Validate and log every row but make no Zendesk API calls; rows get status dry_run.")
    fail_on_error: bool = Field(
        default=True,
        description="Fail the run if any row errors (after trying the rest). Set false to finish and keep error rows in the output.",
    )
    group_name: Optional[str] = Field(default="zendesk", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'zendesk').")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _check(self):
        if self.max_retries < 0:
            raise ValueError("ZendeskTicketUpdateComponent: max_retries must be >= 0.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Zendesk Ticket Update", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"subdomain": "subdomain", "email": "email", "api_token_env_var": "api_token_env_var"})
        component = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("zendesk")

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or "Updates Zendesk tickets (comments, status, tags...) from the rows of an upstream DataFrame.",
            owners=self.owners,
            tags=self.tags,
            kinds=kinds,
        )
        def _update(context: dg.AssetExecutionContext, upstream: Any):
            return component._run(context, upstream)

        return dg.Definitions(assets=[_update])

    # -- execution ---------------------------------------------------------

    def _resolve_columns(self, df) -> Dict[str, Optional[str]]:
        """Field name -> column to read (None = not used). An explicitly set column must exist."""
        if self.ticket_id_column not in df.columns:
            raise dg.Failure(f"ticket id column {self.ticket_id_column!r} not in upstream. Available: {list(df.columns)}")
        explicit = self.model_fields_set
        resolved: Dict[str, Optional[str]] = {}
        missing = []
        for name in _OPTIONAL_COLUMN_FIELDS:
            col = getattr(self, name)
            if col and col in df.columns:
                resolved[name] = col
            else:
                resolved[name] = None
                if col and name in explicit:
                    missing.append(col)
        if missing:
            raise dg.Failure(f"Columns not in upstream: {missing}. Available: {list(df.columns)}")
        return resolved

    def _run(self, context, upstream):
        import pandas as pd

        if hasattr(upstream, "value") and hasattr(upstream, "metadata"):  # an Output/MaterializeResult wrapper
            upstream = upstream.value
        if isinstance(upstream, pd.DataFrame):
            df = upstream
        elif isinstance(upstream, dict):
            df = pd.DataFrame([upstream])
        else:
            df = pd.DataFrame(upstream)

        columns = self._resolve_columns(df)

        session = None
        base_url = None
        if not self.dry_run and len(df):
            session, base_url = self._open_session()

        rows: List[Dict[str, Any]] = []
        errors: List[str] = []
        seen_keys: set = set()
        for index, record in df.iterrows():
            row = self._process_row(context, session, base_url, columns, index, record.to_dict(), seen_keys)
            if row["status"] == "error":
                errors.append(f"row {index} (ticket {row['ticket_id']}): {row['error']}")
            rows.append(row)

        out = pd.DataFrame(rows, columns=_OUTPUT_COLUMNS)
        counts = {str(k): int(v) for k, v in (out["status"].value_counts().to_dict() if len(out) else {}).items()}
        updated = counts.get("updated", 0)
        skipped = sum(v for k, v in counts.items() if k.startswith("skipped"))
        applied = out[out["status"].isin(["updated", "dry_run"])]
        public = int((applied["comment_public"] == True).sum())  # noqa: E712 - object column with None
        internal = int((applied["comment_public"] == False).sum())  # noqa: E712
        context.log.info(
            f"Zendesk ticket updates: {updated} updated, {skipped} skipped, {counts.get('dry_run', 0)} dry_run, "
            f"{len(errors)} errors, of {len(out)} rows ({public} public replies, {internal} internal notes)."
        )
        if errors:
            context.log.error("First errors:\n" + "\n".join(errors[:5]))
        context.add_output_metadata({
            "dry_run": self.dry_run,
            "rows_total": len(out),
            "updated": updated,
            "skipped": skipped,
            "errors": len(errors),
            "public_replies": public,
            "internal_notes": internal,
            "status_counts": dg.MetadataValue.json(counts),
        })
        if errors and self.fail_on_error:
            raise dg.Failure(
                f"{len(errors)} Zendesk ticket update row(s) failed ({updated} updated before the failure; "
                "re-running is safe): " + "; ".join(errors[:5])
            )
        return out

    def _open_session(self):
        subdomain = self.subdomain or os.environ.get(self.subdomain_env_var, "")
        email = self.email or os.environ.get(self.email_env_var, "")
        token = os.environ.get(self.api_token_env_var, "")
        if not subdomain:
            raise dg.Failure(f"Set subdomain, or the env var {self.subdomain_env_var!r}, to your Zendesk subdomain.")
        if not email:
            raise dg.Failure(f"Set email, or the env var {self.email_env_var!r}, to the Zendesk agent email.")
        if not token:
            raise dg.Failure(f"env var {self.api_token_env_var!r} is unset -- set it to a Zendesk API token.")
        try:
            import requests
        except ImportError as exc:
            raise ImportError("ZendeskTicketUpdateComponent needs requests: pip install requests") from exc
        session = requests.Session()
        session.auth = (f"{email}/token", token)
        session.headers.update({"Content-Type": "application/json", "Accept": "application/json"})
        return session, f"https://{_normalize_subdomain(subdomain)}.zendesk.com/api/v2"

    def _request(self, session, method: str, url: str, **kwargs):
        """One HTTP call, retrying HTTP 429 after Retry-After. Raises on any other non-2xx."""
        attempt = 0
        while True:
            response = session.request(method, url, timeout=60, **kwargs)
            if response.status_code == 429 and attempt < self.max_retries:
                attempt += 1
                try:
                    wait = float(response.headers.get("Retry-After", "60"))
                except (TypeError, ValueError):
                    wait = 60.0
                time.sleep(max(0.0, min(wait, 600.0)))
                continue
            if response.status_code >= 400:
                body = (getattr(response, "text", "") or "")[:300]
                raise RuntimeError(f"Zendesk {method} {url.split('/api/v2')[-1]} returned HTTP {response.status_code}: {body}")
            return response

    def _process_row(self, context, session, base_url, columns, index, record: Dict[str, Any], seen_keys: set) -> Dict[str, Any]:
        def value(field: str):
            col = columns.get(field)
            if not col:
                return None
            v = record.get(col)
            return None if _is_blank(v) else v

        row: Dict[str, Any] = {name: None for name in _OUTPUT_COLUMNS}
        row["row_index"] = index
        try:
            ticket_id = parse_ticket_id(record.get(self.ticket_id_column))
            row["ticket_id"] = ticket_id

            changes: Dict[str, Any] = {}
            actions: List[str] = []
            comment = value("comment_column")
            if comment is not None:
                public = parse_bool(value("public_column"))
                public = self.default_public if public is None else public
                changes["comment"] = {"body": str(comment), "public": public}
                row["comment_public"] = public
                actions.append("public_reply" if public else "internal_note")
            status = value("status_column")
            if status is not None:
                status = str(status).strip().lower()
                if status not in VALID_STATUSES:
                    raise ValueError(f"status must be one of {list(VALID_STATUSES)}, got {status!r}")
                changes["status"] = status
                actions.append(f"status={status}")
            priority = value("priority_column")
            if priority is not None:
                priority = str(priority).strip().lower()
                if priority not in VALID_PRIORITIES:
                    raise ValueError(f"priority must be one of {list(VALID_PRIORITIES)}, got {priority!r}")
                changes["priority"] = priority
                actions.append(f"priority={priority}")
            add_tags = parse_tags(value("add_tags_column"))
            if add_tags:
                changes["additional_tags"] = add_tags
                actions.append("add_tags=" + " ".join(add_tags))
            remove_tags = parse_tags(value("remove_tags_column"))
            if remove_tags:
                changes["remove_tags"] = remove_tags
                actions.append("remove_tags=" + " ".join(remove_tags))
            assignee = value("assignee_id_column")
            if assignee is not None:
                try:
                    changes["assignee_id"] = parse_ticket_id(assignee)
                except ValueError:
                    raise ValueError(f"assignee id must be a positive integer, got {assignee!r}") from None
                actions.append(f"assignee={changes['assignee_id']}")
            custom_fields = parse_custom_fields(value("custom_fields_column"))
            if custom_fields:
                changes["custom_fields"] = custom_fields
                actions.append("custom_fields=" + ",".join(str(f["id"]) for f in custom_fields))
            row["action"] = "; ".join(actions) if actions else "none"

            if not changes:
                row["status"] = "skipped_no_changes"
                return row

            own_key = value("idempotency_key_column")
            key = str(own_key).strip() if own_key is not None else derive_idempotency_key(ticket_id, changes)
            marker = marker_tag_for(key)
            row["idempotency_key"] = key
            if self.record_idempotency_tag:
                row["marker_tag"] = marker

            if key in seen_keys:
                row["status"] = "skipped_already_applied"
                return row
            seen_keys.add(key)

            ticket_body = dict(changes)
            if self.record_idempotency_tag:
                ticket_body["additional_tags"] = list(dict.fromkeys([*changes.get("additional_tags", []), marker]))

            if self.dry_run:
                row["status"] = "dry_run"
                context.log.info(f"[DRY-RUN] would update Zendesk ticket {ticket_id}: {ticket_body}")
                return row

            url = f"{base_url}/tickets/{ticket_id}.json"
            if self.record_idempotency_tag:
                current = self._request(session, "GET", url).json().get("ticket") or {}
                if marker in (current.get("tags") or []):
                    row["status"] = "skipped_already_applied"
                    row["ticket_status"] = current.get("status")
                    return row

            response = self._request(session, "PUT", url, json={"ticket": ticket_body})
            try:
                updated_ticket = (response.json() or {}).get("ticket") or {}
            except ValueError:
                updated_ticket = {}
            row["status"] = "updated"
            row["ticket_status"] = updated_ticket.get("status")
        except Exception as e:  # noqa: BLE001 - one bad row must not stop the rest
            row.update(status="error", error=f"{type(e).__name__}: {e}")
        return row
