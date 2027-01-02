"""GoogleDocsExtractorComponent — extract plain text from Google Docs.

Service-account-authenticated reader for Google Docs. Two input modes:

  - explicit `doc_ids: [...]` — fetch each Doc by ID.
  - upstream DataFrame via `upstream_asset_key` + `id_column` — typical
    pairing with `google_drive_ingestion` (filter Drive to
    application/vnd.google-apps.document, then feed the IDs here).

Returns a pandas DataFrame with one row per Doc: id, title, plain text,
optional headings list, word count.
"""

import json
import os
from typing import Any, Dict, List, Optional, Union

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


def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type or partition_dimensions, not both.")

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dim type={t!r} requires 'start'")
        if t == "daily":   return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":  return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":  return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
                raise ValueError("partition dim type='static' requires 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dim type='dynamic' requires a name")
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
        raise ValueError(f"partition_type={partition_type!r} requires partition_start")
    if partition_type == "daily":   return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":  return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":  return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values or not partition_start:
            raise ValueError("partition_type='multi' requires partition_start + partition_values")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _extract_doc_text(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Walk a Google Docs API document body and pull plain text + headings."""
    title = doc.get("title", "")
    body = doc.get("body", {})
    elements = body.get("content", [])

    text_parts: List[str] = []
    headings: List[str] = []

    def _walk(elements: List[Any]) -> None:
        for el in elements:
            para = el.get("paragraph")
            if para:
                style_type = para.get("paragraphStyle", {}).get("namedStyleType", "")
                pieces = []
                for sub in para.get("elements", []):
                    tr = sub.get("textRun")
                    if tr:
                        pieces.append(tr.get("content", ""))
                line = "".join(pieces)
                text_parts.append(line)
                if style_type.startswith("HEADING_"):
                    headings.append(line.strip())
                continue
            tbl = el.get("table")
            if tbl:
                for row in tbl.get("tableRows", []):
                    for cell in row.get("tableCells", []):
                        _walk(cell.get("content", []))
                continue
            toc = el.get("tableOfContents")
            if toc:
                _walk(toc.get("content", []))

    _walk(elements)
    text = "".join(text_parts)
    return {
        "title":    title,
        "text":     text,
        "headings": headings,
        "word_count": len(text.split()),
    }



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


# BEGIN google sign-in (inlined per component; keep copies identical, see tests/test_google_sign_in.py)
def _google_key(component):
    """The key's own settings when they are at hand, otherwise {}: a project opens without the key, and the run signs in."""
    import json
    import os

    if component.credentials:
        return dict(component.credentials)
    try:
        with open(component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or "", encoding="utf-8") as f:
            found = json.load(f)
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def _google_credentials(component, key, scopes=None):
    """Sign in to Google when the step runs: with the key, or the way this computer is signed in (a service account
    attached to the machine or pod, workload identity, `gcloud auth application-default login`)."""
    import os

    asked = {"scopes": scopes} if scopes else {}
    path = component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not key and path:
        raise ValueError(f"The Google key file {path!r} isn't there, or isn't a key.")
    if key and key.get("type", "service_account") == "service_account":
        from google.oauth2 import service_account

        signed_in, project = service_account.Credentials.from_service_account_info(key, **asked), key.get("project_id")
    elif key:  # what gcloud and workload identity write
        import google.auth

        signed_in, project = google.auth.load_credentials_from_dict(key, **asked)
    else:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError

        try:
            signed_in, project = google.auth.default(**asked)
        except DefaultCredentialsError as e:
            raise ValueError(
                "Not signed in to Google: set credentials or credentials_path, pick a connection whose key variable is set, "
                "set GOOGLE_APPLICATION_CREDENTIALS, or run where Google already knows the computer."
            ) from e
    if "project_id" in type(component).model_fields and not component.project_id and not (key or {}).get("project_id"):
        raise ValueError(f"Set project_id{f' (this sign-in belongs to {project!r})' if project else ''}: the key doesn't say which Google Cloud project to use.")
    return signed_in
# END google sign-in


class GoogleDocsExtractorComponent(Component, Model, Resolvable):
    """Extract plain text from Google Docs by ID via a service account.

    Use either an explicit list of doc_ids OR pair with an upstream
    DataFrame (typically google_drive_ingestion filtered to
    application/vnd.google-apps.document).
    """

    asset_name: str = Field(description="Output asset name.")

    # Auth
    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(
        default=None,
        description="Path to service-account JSON. Left empty: GOOGLE_APPLICATION_CREDENTIALS, then however this computer is signed in to Google.",
    )

    # Source: explicit list OR upstream DataFrame
    doc_ids: Optional[List[str]] = Field(
        default=None,
        description="Explicit list of Google Doc IDs. Mutually exclusive with upstream_asset_key/drive_folder_id.",
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream DataFrame asset key. Each row's id_column value is treated as a Doc ID. Mutually exclusive with doc_ids/drive_folder_id.",
    )
    id_column: Union[str, int] = Field(
        default="id",
        description="When upstream_asset_key is set, the column with the Doc IDs.",
    )
    drive_folder_id: Optional[str] = Field(
        default=None,
        description=(
            "Google Drive folder ID: lists every Google Doc directly inside it (via the Drive API, "
            "non-recursive) and extracts each one -- no separate Drive-listing component needed. "
            "Mutually exclusive with doc_ids/upstream_asset_key. Requires the service account to "
            "also have Drive API access (same credentials, an additional drive.readonly scope is "
            "requested automatically when this is set)."
        ),
    )

    include_headings: bool = Field(default=True, description="Include `headings` list column.")
    include_text: bool = Field(default=True, description="Include the full plain-text `text` column.")

    rate_limit_delay: float = Field(default=0.2, description="Seconds between Doc fetches.")

    # Standard Dagster attrs
    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    partition_type: Optional[str] = Field(default=None)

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
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Union[str, List[str]]] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    include_preview_metadata: bool = Field(
        default=True,
        description="Include a markdown preview of the fetched rows in the materialization metadata.",
    )
    preview_rows: int = Field(
        default=10,
        description="Max rows to include in the preview when include_preview_metadata is True.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Google Docs Extractor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (self.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(self.retry_policy_backoff or "fixed").upper()]),
            )

        _input_modes = [bool(self.doc_ids), bool(self.upstream_asset_key), bool(self.drive_folder_id)]
        if sum(_input_modes) != 1:
            raise ValueError(
                "GoogleDocsExtractorComponent: set exactly one of doc_ids, upstream_asset_key, or drive_folder_id."
            )

        # Resolve credentials.
        creds_dict = _google_key(self)

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        asset_name = self.asset_name
        explicit_doc_ids = list(self.doc_ids) if self.doc_ids else None
        upstream_asset_key = self.upstream_asset_key
        drive_folder_id = self.drive_folder_id
        id_column = self.id_column
        include_headings = self.include_headings
        include_text = self.include_text
        rate_limit_delay = self.rate_limit_delay

        ins_kwargs: Dict[str, Any] = {}
        if upstream_asset_key:
            ins_kwargs["ins"] = {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Google Docs text extraction.",
            group_name=self.group_name,
            kinds={"google", "docs"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            partitions_def=partitions_def,
            **ins_kwargs,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
        )
        def _asset(context: AssetExecutionContext, **kwargs):
            try:
                from googleapiclient.discovery import build
            except ImportError:
                raise ImportError(
                    "Install google-auth and google-api-python-client: "
                    "pip install google-auth google-api-python-client"
                )

            scopes = ["https://www.googleapis.com/auth/documents.readonly"]
            if drive_folder_id or not explicit_doc_ids:
                # Folder listing needs Drive outright; doc_ids/upstream modes also use Drive
                # (read-only) to fetch each doc's modifiedTime, which the Docs API itself
                # doesn't expose.
                scopes.append("https://www.googleapis.com/auth/drive.readonly")
            sa_creds = _google_credentials(self, creds_dict, scopes)
            svc = build("docs", "v1", credentials=sa_creds, cache_discovery=False)
            drive_svc = build("drive", "v3", credentials=sa_creds, cache_discovery=False)

            # Build the doc-id list (and, for the folder mode, its modifiedTime for free).
            modified_at_by_id: Dict[str, Optional[str]] = {}
            if drive_folder_id:
                query = f"'{drive_folder_id}' in parents and mimeType='application/vnd.google-apps.document' and trashed=false"
                ids: List[str] = []
                page_token = None
                while True:
                    resp = drive_svc.files().list(
                        q=query, fields="nextPageToken, files(id, modifiedTime)",
                        pageToken=page_token,
                    ).execute()
                    for f in resp.get("files", []):
                        ids.append(f["id"])
                        modified_at_by_id[f["id"]] = f.get("modifiedTime")
                    page_token = resp.get("nextPageToken")
                    if not page_token:
                        break
            elif explicit_doc_ids is not None:
                ids = list(explicit_doc_ids)
            else:
                upstream = kwargs.get("upstream")
                if upstream is None or not isinstance(upstream, pd.DataFrame):
                    raise RuntimeError("upstream input was missing or not a DataFrame")
                if id_column not in upstream.columns:
                    raise ValueError(
                        f"id_column={id_column!r} not in upstream columns: {list(upstream.columns)}"
                    )
                ids = [str(x) for x in upstream[id_column].dropna().tolist()]

            context.log.info(f"Extracting {len(ids)} Google Docs")

            rows = []
            failed: List[Dict[str, str]] = []
            import time as _time
            for i, doc_id in enumerate(ids):
                try:
                    doc = svc.documents().get(documentId=doc_id).execute()
                    parsed = _extract_doc_text(doc)
                    if not parsed["text"] or not parsed["text"].strip():
                        context.log.warning(f"doc {doc_id}: empty body, dropping (not emitted as a null-text row)")
                        failed.append({"id": doc_id, "reason": "empty body"})
                        continue
                    modified_at = modified_at_by_id.get(doc_id)
                    if modified_at is None:
                        try:
                            modified_at = drive_svc.files().get(fileId=doc_id, fields="modifiedTime").execute().get("modifiedTime")
                        except Exception as _e:  # noqa: BLE001
                            context.log.warning(f"doc {doc_id}: could not fetch modifiedTime from Drive: {_e}")
                    row = {
                        "id":         doc_id,
                        "title":      parsed["title"],
                        "url":        f"https://docs.google.com/document/d/{doc_id}/edit",
                        "updated_at": modified_at,
                        "word_count": parsed["word_count"],
                    }
                    if include_text:
                        row["text"] = parsed["text"]
                    if include_headings:
                        row["headings"] = parsed["headings"]
                    rows.append(row)
                except Exception as e:
                    err_str = str(e)
                    if "403" in err_str and "SERVICE_DISABLED" in err_str:
                        context.log.error(
                            "Docs API not enabled on the service account's project. "
                            "The error message above contains the activation URL."
                        )
                    elif "403" in err_str:
                        context.log.error(
                            f"doc {doc_id}: 403 PERMISSION_DENIED. Share the doc with "
                            f"the SA email (in your JSON's client_email field) — "
                            f"open https://docs.google.com/document/d/{doc_id} → Share → "
                            f"paste SA email → Viewer."
                        )
                    elif "404" in err_str:
                        context.log.error(f"doc {doc_id}: 404. ID may be wrong.")
                    else:
                        context.log.error(f"doc {doc_id}: {e}")
                    # Dropped, not emitted as a null-text row -- a doc that failed to fetch
                    # has nothing a downstream chunker could meaningfully index anyway.
                    failed.append({"id": doc_id, "reason": err_str})
                _time.sleep(rate_limit_delay)

            df = pd.DataFrame(
                rows,
                columns=["id", "title", "url", "updated_at", "word_count"] + (["text"] if include_text else []) + (["headings"] if include_headings else []),
            )

            _preview_rows = self.preview_rows
            preview_md = (
                (df.sample(min(_preview_rows, len(df))) if len(df) > _preview_rows * 10 else df.head(_preview_rows)).to_markdown(index=False)
                if self.include_preview_metadata and not df.empty else "(empty)"
            )
            md = {
                "rows":           MetadataValue.int(len(df)),
                "failed":         MetadataValue.int(len(failed)),
                "failed_detail":  MetadataValue.json(failed[:200]),
                "preview":        MetadataValue.md(preview_md or ""),
            }
            return Output(value=df, metadata=md)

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
