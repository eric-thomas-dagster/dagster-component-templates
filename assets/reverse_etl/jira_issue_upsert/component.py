"""DataFrame → Jira Issues upsert.

Mirrors an upstream DataFrame into Jira issues in a target project. Rows
are matched to existing issues by a Jira label of the form
`dagsterkey-<value>` where `<value>` comes from `key_column`. JQL filters
by label server-side, so this scales cleanly.

Matches → updated (summary, description, labels, status transition).
Misses → created.

Output: a DataFrame with one row per input row -- the row's dagster key, the
Jira issue key / id / browse URL, and the action taken (created | updated |
skipped) -- so downstream steps can link to the issue. Run metadata is
unchanged (rows_created / rows_updated / ...).

Optional due date: `due_date_column` sets each issue's `duedate` (any value
pandas can parse as a date; blank cells leave it untouched).

Optional assignee: `assignee_column` holds an Atlassian accountId (default
`assignee_lookup: account_id`) or an email/display name resolved via Jira's
user search API (`assignee_lookup: search`; exact, unique, case-insensitive
match only -- otherwise the issue is left unassigned and the reason recorded
in the `assignee_unresolved` output metadata).

Pairs with:
  - ``jira_resource`` — connection (required)
"""
import re
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from pydantic import Field


_KEY_LABEL_PREFIX = "dagsterkey-"
# Jira labels: alphanumeric + `_ - . /` (no spaces). Normalize keys to this.
_UNSAFE_LABEL_CHARS = re.compile(r"[^a-zA-Z0-9_./\-]")


def _sanitize_key(raw) -> str:
    """Normalize any value to a Jira-label-safe string."""
    return _UNSAFE_LABEL_CHARS.sub("_", str(raw))


def _resolve_assignee_by_search(jira, query: str) -> Tuple[Optional[str], Optional[str]]:
    """Resolve an email / display name to an Atlassian accountId via
    `GET /rest/api/3/user/search?query=`. Returns `(account_id, None)` on an exact,
    unique, case-insensitive match on `displayName` or `emailAddress` (inactive users
    excluded), else `(None, reason)`. Never raises -- a failed lookup is a reason."""
    try:
        users = jira._get("/rest/api/3/user/search", query=query)
    except Exception as e:  # noqa: BLE001
        return None, f"user search failed: {e}"
    if not isinstance(users, list):
        return None, "user search returned an unexpected response"
    q = query.strip().lower()
    matches = {}
    for u in users:
        if not isinstance(u, dict) or not u.get("accountId"):
            continue
        names = {str(u.get("displayName") or "").strip().lower(), str(u.get("emailAddress") or "").strip().lower()}
        if q in names:
            matches[u["accountId"]] = u
    active = {aid: u for aid, u in matches.items() if u.get("active", True) is not False}
    if len(active) == 1:
        return next(iter(active)), None
    if len(active) > 1:
        return None, f"ambiguous: {len(active)} users exactly match {query!r}"
    if matches:
        return None, f"only inactive users match {query!r}"
    return None, f"no user exactly matches {query!r} ({len(users)} search result(s))"


_OUTPUT_COLUMNS = ["row_index", "dagster_key", "issue_key", "issue_id", "issue_url", "action", "detail"]


def _parse_due_date(value) -> Tuple[Optional[str], Optional[str]]:
    """-> (YYYY-MM-DD, None), (None, None) for a blank cell, or (None, reason) if unparseable."""
    import pandas as pd

    if value is None or (isinstance(value, float) and pd.isna(value)) or value is pd.NaT:
        return None, None
    if isinstance(value, str) and not value.strip():
        return None, None
    try:
        ts = pd.to_datetime(value)
    except (ValueError, TypeError, OverflowError) as e:
        return None, f"unparseable due date {value!r}: {e}"
    if ts is pd.NaT or pd.isna(ts):
        return None, None
    return ts.strftime("%Y-%m-%d"), None


def _browse_url(jira, issue_key: Optional[str]) -> Optional[str]:
    """`<base_url>/browse/<KEY>` when the resource exposes its base_url (JiraResource does)."""
    base = getattr(jira, "base_url", None)
    if not issue_key or not isinstance(base, str) or not base:
        return None
    return f"{base.rstrip('/')}/browse/{issue_key}"


def _extract_key(labels: Optional[list]) -> Optional[str]:
    """Extract the dagster key from an issue's labels list."""
    for label in labels or []:
        if isinstance(label, str) and label.startswith(_KEY_LABEL_PREFIX):
            return label[len(_KEY_LABEL_PREFIX):]
    return None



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


class JiraIssueUpsertComponent(dg.Component, dg.Model, dg.Resolvable):
    """Upsert rows from an upstream DataFrame into Jira issues.

    Example:
        ```yaml
        type: dagster_community_components.JiraIssueUpsertComponent
        attributes:
          asset_name: jira_incidents_mirror
          upstream_asset_key: incidents_seed
          project_key: SCRATCH
          resource_key: jira
          key_column: incident_id
          summary_column: name
          description_column: description
          labels_column: labels
          transition_column: status         # optional: e.g. 'Done', 'In Progress'
          issue_type: Task
          default_labels: [auto-synced]
          assignee_column: owner_email      # optional
          assignee_lookup: search           # 'account_id' (default) or 'search'
          due_date_column: due_date         # optional: any date pandas can parse
        ```
    """

    asset_name: str = Field(description="Output Dagster asset name.")
    # Two source shapes — supply exactly one.
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream Dagster asset providing the DataFrame. Mutually exclusive with `source:`.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Inline source config. Mutually exclusive with `upstream_asset_key`. "
            "Shapes: {kind: sql, resource_key/database_url_env_var, query}, "
            "{kind: csv, path, read_csv_kwargs}, {kind: inline, rows}."
        ),
    )
    project_key: str = Field(description="Target Jira project key (e.g. 'SCRATCH').")
    resource_key: str = Field(
        default="jira",
        description="Resource key registered by JiraResourceComponent.",
    )

    key_column: str = Field(
        description=(
            "Upstream column holding a stable unique key. Written to each issue as "
            "a `dagsterkey-<value>` label and matched server-side via JQL on re-runs."
        ),
    )
    summary_column: str = Field(description="Column holding the issue summary (title).")
    description_column: Optional[str] = Field(
        default=None,
        description="Column holding the issue description (plain text; auto-wrapped as ADF).",
    )
    labels_column: Optional[str] = Field(
        default=None,
        description="Column holding labels. Accepts a list, or a comma-separated string.",
    )
    transition_column: Optional[str] = Field(
        default=None,
        description=(
            "Column holding a workflow transition name to apply after upsert "
            "(e.g. 'Done', 'In Progress'). Ignored if the transition isn't valid "
            "from the issue's current state."
        ),
    )
    priority_column: Optional[str] = Field(
        default=None,
        description="Column holding priority name (e.g. 'Highest', 'High', 'Medium').",
    )

    assignee_column: Optional[str] = Field(
        default=None,
        description=(
            "Column holding each issue's assignee: an Atlassian accountId (with "
            "assignee_lookup='account_id'), or an email address / display name (with "
            "assignee_lookup='search'). Empty cells leave the assignee untouched. "
            "Default None = assignee never set."
        ),
    )
    assignee_lookup: Literal["account_id", "search"] = Field(
        default="account_id",
        description=(
            "How to read `assignee_column`: 'account_id' uses the value as the accountId "
            "directly; 'search' resolves it via Jira's user search API "
            "(/rest/api/3/user/search?query=) and assigns only on an exact, unique, "
            "case-insensitive match on displayName or emailAddress -- otherwise the issue "
            "is left unassigned and the reason is recorded in the `assignee_unresolved` "
            "output metadata. Lookups are cached per run."
        ),
    )

    due_date_column: Optional[str] = Field(
        default=None,
        description=(
            "Column holding each issue's due date (any value pandas can parse, sent as "
            "YYYY-MM-DD in Jira's `duedate` field). Blank cells leave the due date untouched; "
            "unparseable values are skipped with a warning and listed in the "
            "`due_date_invalid` output metadata."
        ),
    )

    issue_type: str = Field(default="Task", description="Issue type to use for new issues.")
    default_labels: List[str] = Field(
        default_factory=list,
        description="Labels always applied on top of `labels_column` (plus the auto-added dagsterkey-* marker).",
    )
    batch_size: int = Field(default=100, description="Max upstream rows to process per run (safety cap).")

    group_name: Optional[str] = Field(default="jira", description="Dagster asset group name.")

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. A partitioned run sends only the rows in its partition.",
    )

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields.",
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the rows to send to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the rows to send to the current static/dynamic partition key.",
    )
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'jira').")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Jira Issue Upsert', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions
        ,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("jira")

        # Validate: exactly one of upstream_asset_key OR source: must be set.
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError(
                "JiraIssueUpsertComponent: supply exactly one of "
                "`upstream_asset_key` OR `source:` (got both or neither)."
            )

        use_source = self.source is not None
        extra_rks: set = set()
        if use_source and (self.source.get("kind") or "").lower() == "sql":
            _rk = self.source.get("resource_key")
            if _rk:
                extra_rks.add(_rk)

        # ── Source resolver (self-contained per no-shared-code rule) ──────
        def _resolve_source_df(exec_ctx):
            import pandas as pd
            src = _self.source or {}
            kind = (src.get("kind") or "").lower()
            if kind == "sql":
                query = src.get("query")
                if not query:
                    raise ValueError("source kind=sql requires 'query'")
                rk = src.get("resource_key")
                if rk:
                    resource = getattr(exec_ctx.resources, rk)
                    if hasattr(resource, "get_engine"):
                        return pd.read_sql(query, resource.get_engine())
                    if hasattr(resource, "get_connection"):
                        with resource.get_connection() as conn:
                            if hasattr(conn, "execute") and hasattr(conn, "df"):
                                return conn.execute(query).df()
                            return pd.read_sql(query, conn)
                    raise ValueError(f"source kind=sql: resource {rk!r} must expose .get_engine() or .get_connection()")
                env = src.get("database_url_env_var")
                if env:
                    import os
                    from sqlalchemy import create_engine
                    url = os.environ.get(env, "")
                    if not url:
                        raise ValueError(f"database_url_env_var {env!r} is unset")
                    return pd.read_sql(query, create_engine(url))
                raise ValueError("source kind=sql requires 'resource_key' OR 'database_url_env_var'")
            if kind == "csv":
                path = src.get("path")
                if not path:
                    raise ValueError("source kind=csv requires 'path'")
                return pd.read_csv(path, **(src.get("read_csv_kwargs") or {}))
            if kind == "inline":
                return pd.DataFrame(src.get("rows") or [])
            raise ValueError(f"JiraIssueUpsertComponent source kind={kind!r} not supported (sql / csv / inline)")

        def _run_upsert(context, upstream):
            jira = getattr(context.resources, _self.resource_key)

            import pandas as pd
            if not isinstance(upstream, pd.DataFrame):
                df = pd.DataFrame([upstream]) if isinstance(upstream, dict) else pd.DataFrame(upstream)
            else:
                df = upstream

            if len(df) == 0:
                context.log.warning("Upstream DataFrame is empty — nothing to upsert.")
                context.add_output_metadata({"rows_upserted": dg.MetadataValue.int(0)})
                return pd.DataFrame(columns=_OUTPUT_COLUMNS)

            out_rows: List[Dict[str, Any]] = []
            if len(df) > _self.batch_size:
                context.log.warning(
                    f"Upstream has {len(df)} rows; capped at batch_size={_self.batch_size}."
                )
                over = df.iloc[_self.batch_size:]
                df = df.head(_self.batch_size)
            else:
                over = df.iloc[0:0]

            # Column existence checks
            required_cols = {_self.key_column, _self.summary_column}
            for c in (_self.description_column, _self.labels_column, _self.transition_column, _self.priority_column, _self.assignee_column, _self.due_date_column):
                if c:
                    required_cols.add(c)
            missing_cols = [c for c in required_cols if c not in df.columns]
            if missing_cols:
                raise dg.Failure(
                    f"Columns not in upstream: {missing_cols}. Available: {list(df.columns)}"
                )

            # Index existing issues by dagsterkey-* label.
            # Jira JQL doesn't support wildcards on `labels =`, so we narrow
            # to "any-labels-set" then filter the prefix client-side.
            existing_by_key: Dict[str, dict] = {}
            jql = f'project = "{_self.project_key}" AND labels is not EMPTY'
            for issue in jira.iter_search_issues(jql, fields=["labels", "summary", "status"]):
                key = _extract_key(issue.get("fields", {}).get("labels"))
                if key:
                    existing_by_key[key] = issue

            def _coerce_list(value) -> List[str]:
                if value is None:
                    return []
                if isinstance(value, float) and pd.isna(value):
                    return []
                if isinstance(value, (list, tuple)):
                    return [str(v) for v in value]
                return [s.strip() for s in str(value).split(",") if s.strip()]

            created = 0
            updated = 0
            transitioned = 0
            assigned = 0
            assignee_unresolved: List[Dict[str, str]] = []
            due_date_invalid: List[Dict[str, str]] = []
            assignee_cache: Dict[str, Tuple[Optional[str], Optional[str]]] = {}

            def _resolve_assignee(raw) -> Tuple[Optional[str], Optional[str]]:
                """-> (account_id, reason). (None, None) means "no assignee requested"."""
                if raw is None or (isinstance(raw, float) and pd.isna(raw)):
                    return None, None
                value = str(raw).strip()
                if not value:
                    return None, None
                if _self.assignee_lookup == "account_id":
                    return value, None
                cache_key = value.lower()
                if cache_key not in assignee_cache:
                    assignee_cache[cache_key] = _resolve_assignee_by_search(jira, value)
                return assignee_cache[cache_key]
            for row_index, row in df.iterrows():
                key_val = row[_self.key_column]
                if isinstance(key_val, float) and pd.isna(key_val):
                    context.log.warning(f"Row has null key ({_self.key_column}) — skipping.")
                    out_rows.append({"row_index": row_index, "action": "skipped", "detail": f"null {_self.key_column}"})
                    continue
                key_str = _sanitize_key(key_val)
                key_label = f"{_KEY_LABEL_PREFIX}{key_str}"
                summary = str(row[_self.summary_column])
                description = (
                    str(row[_self.description_column])
                    if _self.description_column and not (isinstance(row[_self.description_column], float) and pd.isna(row[_self.description_column]))
                    else ""
                )

                labels = list(_self.default_labels) + [key_label]
                if _self.labels_column:
                    labels += _coerce_list(row[_self.labels_column])
                labels = list(dict.fromkeys(labels))  # de-dupe, preserve order

                priority = str(row[_self.priority_column]) if _self.priority_column else None
                transition = str(row[_self.transition_column]) if _self.transition_column else None

                assignee_id = None
                if _self.assignee_column:
                    assignee_id, unresolved_reason = _resolve_assignee(row[_self.assignee_column])
                    if unresolved_reason:
                        assignee_unresolved.append({
                            "key": key_str,
                            "assignee": str(row[_self.assignee_column]),
                            "reason": unresolved_reason,
                        })
                        context.log.warning(
                            f"Row {key_str}: leaving assignee unset -- {unresolved_reason}"
                        )
                write_kwargs = {"assignee_account_id": assignee_id} if assignee_id else {}
                if _self.due_date_column:
                    due_date, due_reason = _parse_due_date(row[_self.due_date_column])
                    if due_reason:
                        due_date_invalid.append({"key": key_str, "due_date": str(row[_self.due_date_column]), "reason": due_reason})
                        context.log.warning(f"Row {key_str}: leaving due date unset -- {due_reason}")
                    if due_date:
                        write_kwargs["extra_fields"] = {"duedate": due_date}

                existing = existing_by_key.get(key_str)
                if existing:
                    issue_key = existing["key"]
                    jira.update_issue(
                        issue_key,
                        summary=summary,
                        description=description if description else None,
                        labels=labels,
                        priority=priority,
                        **write_kwargs,
                    )
                    updated += 1
                    action = "updated"
                else:
                    issue = jira.create_issue(
                        _self.project_key,
                        summary=summary,
                        description=description,
                        issue_type=_self.issue_type,
                        labels=labels,
                        priority=priority,
                        **write_kwargs,
                    )
                    existing_by_key[key_str] = issue
                    issue_key = issue["key"]
                    created += 1
                    action = "created"
                issue_obj = existing_by_key.get(key_str) or {}
                if assignee_id:
                    assigned += 1

                # Transition if requested (best-effort — skip if not valid from current state)
                if transition:
                    try:
                        jira.transition_issue(issue_key, transition)
                        transitioned += 1
                    except Exception as e:  # noqa: BLE001
                        context.log.warning(
                            f"Transition {transition!r} on {issue_key} failed: {e}"
                        )

                out_rows.append({
                    "row_index": row_index,
                    "dagster_key": key_str,
                    "issue_key": issue_key,
                    "issue_id": str(issue_obj["id"]) if issue_obj.get("id") is not None else None,
                    "issue_url": _browse_url(jira, issue_key),
                    "action": action,
                    "detail": None,
                })

            for row_index, _row in over.iterrows():
                out_rows.append({"row_index": row_index, "action": "skipped", "detail": f"beyond batch_size={_self.batch_size}"})

            context.log.info(
                f"Jira upsert complete: {created} created, {updated} updated, {transitioned} transitioned."
            )
            metadata = {
                "jira_project_key": dg.MetadataValue.text(_self.project_key),
                "rows_created": dg.MetadataValue.int(created),
                "rows_updated": dg.MetadataValue.int(updated),
                "rows_transitioned": dg.MetadataValue.int(transitioned),
                "rows_upserted": dg.MetadataValue.int(created + updated),
            }
            if _self.assignee_column:
                metadata["rows_assigned"] = dg.MetadataValue.int(assigned)
                metadata["assignee_unresolved"] = dg.MetadataValue.json(assignee_unresolved)
            if _self.due_date_column:
                metadata["due_date_invalid"] = dg.MetadataValue.json(due_date_invalid)
            out = pd.DataFrame(out_rows, columns=_OUTPUT_COLUMNS)
            metadata["rows_skipped"] = dg.MetadataValue.int(int((out["action"] == "skipped").sum()))
            context.add_output_metadata(metadata)
            return out

        common_kwargs = dict(
            key=dg.AssetKey.from_user_string(_self.asset_name),
            partitions_def=partitions_def,
            group_name=_self.group_name,
            kinds=kinds,
            owners=_self.owners,
            tags=_self.tags,
            description=_self.description or (
                f"Upsert DataFrame rows into Jira project {_self.project_key}."
            ),
        )

        if use_source:
            required_rks = {_self.resource_key} | extra_rks

            @dg.asset(required_resource_keys=required_rks, **common_kwargs)
            def _asset(context: dg.AssetExecutionContext):
                df = _resolve_source_df(context)
                df = _filter_df_to_partition(df, context, _self.partition_date_column, _self.partition_static_column)
                return _run_upsert(context, df)
        else:
            @dg.asset(
                ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.upstream_asset_key))},
                required_resource_keys={_self.resource_key},
                **common_kwargs,
            )
            def _asset(context: dg.AssetExecutionContext, upstream):
                return _run_upsert(context, _filter_df_to_partition(upstream, context, _self.partition_date_column, _self.partition_static_column))

        return dg.Definitions(assets=[_asset])


# BEGIN reverse-etl partition helpers (inlined per component; keep copies identical, see tests/test_partition_port_reverse_etl.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _filter_df_to_partition(df, context, partition_date_column, partition_static_column):
    """Keep the rows that belong to the run's partition(s). A no-op for an unpartitioned run or a non-DataFrame input.

    Time partitions use `context.partition_time_window` (which spans the whole range of a backfill run) against
    `partition_date_column`; static/dynamic/multi partitions match `partition_static_column` against
    `context.partition_keys`. Without the relevant column the input is returned unchanged."""
    import pandas as pd

    if not hasattr(df, "columns") or not (context.has_partition_key or context.has_partition_key_range):
        return df
    if partition_date_column and partition_date_column in df.columns:
        try:
            window = context.partition_time_window
        except Exception:
            return df  # static/dynamic/multi partition: no time window
        dates = pd.to_datetime(df[partition_date_column], errors="coerce", utc=True)
        return df[(dates >= pd.Timestamp(window.start)) & (dates < pd.Timestamp(window.end))]
    if partition_static_column and partition_static_column in df.columns:
        keys = {str(k) for k in context.partition_keys}
        return df[df[partition_static_column].astype(str).isin(keys)]
    return df
# END reverse-etl partition helpers
