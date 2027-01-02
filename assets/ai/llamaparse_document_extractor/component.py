"""LlamaParse Document Extractor Component.

Parses documents (PDF/DOCX/images/spreadsheets/audio -- 130+ formats per
LlamaIndex's own docs) via LlamaParse, LlamaIndex's hosted document-parsing
API, and returns a DataFrame batch -- the same shape `document_text_extractor`/
`structured_document_extractor` already produce, so this is a drop-in
alternative for those, not a replacement.

## Why this exists alongside document_text_extractor/structured_document_extractor

Both of those read PDFs via `pdfplumber`, which only pulls EMBEDDED text --
confirmed directly from their own source (`structured_document_extractor`'s
`_extract_file_content` explicitly raises on a PDF with no extractable text,
"likely a scanned/image-based PDF"). Neither handles a scanned/photographed
PDF in one call; today's workaround is manually converting pages to images
and routing them through a vision-LLM extractor. LlamaParse is purpose-built
for exactly that case (OCR + layout-aware parsing of a whole document in one
hosted call, no manual per-page image conversion). This component exists for
customers who have already standardized on LlamaParse -- it's one more valid
upstream for `context_engineering_pipeline` (which only ever accepts
`source: {kind: warehouse_query}` or `upstream_asset_key` -- it never reads
raw files itself), same tier as the ~24 other extraction options already
available, not a claim that it's better than what's here.

## Real SDK, verified against the installed package (not the docs alone)

Uses `llama-cloud` (NOT the deprecated `llama-parse` package) --
`from llama_cloud import LlamaCloud`. `client.parsing.parse(upload_file=...)`
is SYNCHRONOUS: it submits the job and polls internally until it reaches a
terminal state, so this component never runs its own polling loop. An
earlier docs-only read incorrectly suggested the client takes no `api_key`
constructor argument; the installed package's own `LlamaCloud.__init__`
signature confirms `api_key` is a real, explicit kwarg, used here via the
normal `api_key_env_var` + lazy `os.environ.get(...)` convention (never
resolved at component-load time -- a templated env var that isn't set yet
is a config-not-ready state, not a load-time error).

A follow-up component, `llamaparse_extract`, covering LlamaParse's separate
Extract product (JSON-Schema-driven structured extraction with per-field
citations and confidence scores -- something nothing in this registry's
existing extractors return) is planned but not built here. See README.
"""

from typing import Any, Dict, List, Optional, Union
from pathlib import Path
import tempfile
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
    Resolvable,
    asset,
)
from pydantic import Field
from typing import Literal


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
    Canonical implementation — copied as-is per FIELD_CONVENTIONS.md."""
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
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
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


def _list_files_direct(path: str, max_files: Optional[int], download: bool, download_dir: Optional[str]) -> "pd.DataFrame":
    """List (and by default download) files matching `path` directly --
    same logic as file_lister's own _list_files, duplicated rather than
    imported since community components are standalone files. Used by
    the `path` input mode below so this component can be the upstream
    itself instead of requiring a separate file_lister asset -- only
    needed when the user actually wants a shared, reusable listing asset
    (e.g. multiple extractors reading the same source); a one-off
    extraction over a bucket/folder shouldn't need a second component.
    """
    import fsspec

    fs, _, paths = fsspec.get_fs_token_paths(path)
    if len(paths) == 1 and fs.isdir(paths[0]):
        paths = [p for p in fs.ls(paths[0], detail=False) if not fs.isdir(p)]
    if max_files is not None:
        paths = paths[:max_files]

    rows = []
    for p in paths:
        filename = p.rsplit("/", 1)[-1]
        local_path = p
        if download:
            cache_dir_p = Path(download_dir) if download_dir else Path(tempfile.gettempdir()) / "llamaparse_document_extractor"
            cache_dir_p.mkdir(parents=True, exist_ok=True)
            target = cache_dir_p / filename
            fs.get(p, str(target))
            local_path = str(target)
        rows.append({"path": p, "local_path": local_path, "filename": filename})
    return pd.DataFrame(rows, columns=["path", "local_path", "filename"])


def _resolve_file_ref(row: "pd.Series") -> str:
    """Prefers `local_path` (a real local filesystem path -- set when the upstream listed
    files with download=true) over `path` (which may be a remote fsspec URI, e.g.
    's3://...'). `client.parsing.parse`'s `upload_file` needs a real local path/bytes/file
    handle, not a remote URI string -- confirmed via the installed llama_cloud package's
    own `FileTypes` type. Raises a clear, actionable error rather than silently trying to
    upload a URI LlamaParse can't read."""
    local_path = row.get("local_path")
    if local_path is not None and pd.notna(local_path):
        return str(local_path)
    path = row.get("path")
    if path is not None and pd.notna(path):
        path = str(path)
        if "://" in path and not path.startswith("file://"):
            raise ValueError(
                f"{path!r} looks like a remote fsspec URI, not a local file -- this component's "
                "parse call needs a real local path. Set download=true on the upstream file "
                "lister (or this component's own path/download fields) so local_path is populated."
            )
        return path
    raise ValueError("row has neither a usable 'local_path' nor 'path' column to read a file from.")


def _build_llama_cloud_client(api_key_env_var: str):
    """Resolved lazily at execution time, never at component-load time (credential-tolerance
    convention) -- a templated env var that isn't set yet when build_defs runs must not crash
    the whole code location."""
    import os

    from llama_cloud import LlamaCloud

    api_key = os.environ.get(api_key_env_var)
    if not api_key:
        raise ValueError(
            f"Env var {api_key_env_var!r} is not set (needed to call LlamaParse). If it's "
            "templated from an environment variable, make sure that variable has a value "
            "before this asset runs."
        )
    return LlamaCloud(api_key=api_key)


def _parse_one_document(client, file_path: str, *, tier: str, version: str, custom_prompt: Optional[str], output_mode: str):
    """Calls the real llama_cloud SDK's `client.parsing.parse(...)`, which is synchronous and
    polls internally until the job reaches a terminal state (confirmed directly against the
    installed llama-cloud==2.8+ package -- no manual polling loop needed here). Always expands
    both `output_mode` and 'metadata' (confidence scores are effectively free to request).
    Real environment/auth/rate-limit/timeout errors (llama_cloud.AuthenticationError,
    RateLimitError, PollingTimeoutError, APIStatusError, ...) raise directly from this call and
    are never caught here -- an environment error, not a per-document data error; Dagster's own
    retry_policy is the right recovery path, never a silent per-row skip."""
    kwargs: Dict[str, Any] = {}
    if custom_prompt:
        kwargs["agentic_options"] = {"custom_prompt": custom_prompt}
    return client.parsing.parse(
        upload_file=file_path, tier=tier, version=version, expand=[output_mode, "metadata"], **kwargs,
    )


def _response_to_rows(response, file_path: str, *, output_mode: str, emit_per_page: bool, fail_on_page_error: bool, tier: str) -> List[Dict[str, Any]]:
    """Turns a real `ParsingGetResponse` (verified shape: `job.status`/`job.error_message`,
    `markdown.pages[i].{markdown,page_number,success}` or `.{error,page_number,success}`,
    `text.pages[i].{text,page_number}`, `metadata.pages[i].confidence`) into one row
    (document mode) or one row per page (emit_per_page=True).

    A job-level FAILED status for ONE document is NOT an exception here -- it's a soft,
    per-document failure: this document's row gets empty text + `parse_error` set, same
    convention structured_document_extractor's own per-row try/except uses for a single bad
    document in a batch (the caller logs a warning; the whole asset does not crash). A
    PAGE-level failure within an otherwise-successful job is logged as a warning (empty text
    for that page) unless `fail_on_page_error=True`, which raises instead -- a deliberate,
    explicit per-page strict mode, distinct from the always-soft job-level case."""
    job = response.job
    job_id = job.id
    tier_used = job.tier or tier

    if job.status != "COMPLETED":
        base = {
            "file_path": file_path, "job_id": job_id, "tier_used": tier_used,
            "parse_error": job.error_message or f"status={job.status}",
        }
        if emit_per_page:
            return [{**base, "page_number": None, "text": "", "confidence": None}]
        return [{**base, "text": "", "page_count": 0, "confidence": None}]

    confidence_by_page: Dict[int, Optional[float]] = {}
    if response.metadata is not None:
        for p in response.metadata.pages:
            confidence_by_page[p.page_number] = p.confidence

    pages_container = response.markdown if output_mode == "markdown" else response.text
    pages = pages_container.pages if pages_container is not None else []

    page_rows: List[Dict[str, Any]] = []
    for p in pages:
        success = getattr(p, "success", True)  # TextPage has no success/failure split
        if not success:
            if fail_on_page_error:
                raise RuntimeError(f"LlamaParse page {p.page_number} of {file_path!r} failed to parse: {p.error}")
            page_rows.append({"page_number": p.page_number, "text": "", "confidence": confidence_by_page.get(p.page_number)})
            continue
        text = p.markdown if output_mode == "markdown" else p.text
        page_rows.append({"page_number": p.page_number, "text": text, "confidence": confidence_by_page.get(p.page_number)})

    if emit_per_page:
        return [
            {"file_path": file_path, "page_number": r["page_number"], "text": r["text"],
             "confidence": r["confidence"], "tier_used": tier_used, "job_id": job_id, "parse_error": None}
            for r in page_rows
        ]

    combined_text = "\n\n".join(r["text"] for r in page_rows)
    confidences = [r["confidence"] for r in page_rows if r["confidence"] is not None]
    return [{
        "file_path": file_path, "text": combined_text, "page_count": len(page_rows),
        "confidence": (sum(confidences) / len(confidences)) if confidences else None,
        "tier_used": tier_used, "job_id": job_id, "parse_error": None,
    }]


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


class LlamaParseDocumentExtractorComponent(Component, Model, Resolvable):
    """Parse documents via LlamaParse (LlamaIndex's hosted document-parsing API) into a
    DataFrame batch -- the same output contract `document_text_extractor` produces
    (`file_path`/`text` columns), so this is a drop-in alternative for scanned/complex
    documents those pdfplumber-based extractors return nothing useful on.

    Example:
        ```yaml
        type: dagster_community_components.LlamaParseDocumentExtractorComponent
        attributes:
          asset_name: parsed_invoices
          upstream_asset_key: invoice_file_lister
          tier: agentic
          custom_prompt: "This is a dense financial table -- preserve row/column structure exactly."
        ```
    """

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Upstream asset key providing a DataFrame with a 'path'/'local_path' column "
            "(e.g. file_lister's own output). Mutually exclusive with `path` -- set exactly one."
        ),
    )
    path: Optional[str] = Field(
        default=None,
        description=(
            "Glob pattern or fsspec URI to list documents from directly (s3://, gs://, "
            "abfss:// / abfs:// / az://, or a local path), e.g. 's3://my-bucket/invoices/**/*.pdf'. "
            "Mutually exclusive with `upstream_asset_key` -- set exactly one. No separate "
            "file_lister asset needed; this becomes a root asset that lists (and by default "
            "downloads) the files itself, then parses them via LlamaParse."
        ),
    )
    download: bool = Field(
        default=True,
        description="When using `path`: download each matched file to a local cache directory first. Ignored when using `upstream_asset_key`.",
    )
    download_dir: Optional[str] = Field(
        default=None,
        description="When using `path` with download=true: local cache directory. Auto-generated under the system temp dir if unset.",
    )
    max_files: Optional[int] = Field(
        default=None,
        description="When using `path`: safety cap on how many matched files to process in one materialize.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a LlamaParse login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(
        default="LLAMA_CLOUD_API_KEY",
        description="Env var holding the LlamaParse (llama-cloud) API key.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    tier: Literal["fast", "cost_effective", "agentic", "agentic_plus"] = Field(
        default="fast",
        description=(
            "LlamaParse parsing tier, cheapest to most capable: 'fast' (default -- cheapest, "
            "still far better than Tesseract-style OCR for most scanned documents, but rejects "
            "`custom_prompt`), 'cost_effective', 'agentic', 'agentic_plus' (most capable -- "
            "vision-model-assisted parsing for dense tables/complex layouts, highest cost)."
        ),
    )
    version: str = Field(default="latest", description="LlamaParse API version pin. 'latest' (default) tracks LlamaIndex's current release.")
    custom_prompt: Optional[str] = Field(
        default=None,
        description=(
            "Passed as agentic_options={'custom_prompt': ...} -- steers parsing (e.g. 'this is a "
            "dense financial table, preserve row/column structure exactly'). A steering hint, not "
            "a guaranteed shape (LlamaParse's own docs: 'steers; it does not guarantee a shape'). "
            "Requires tier != 'fast' ('fast' rejects agentic_options) -- validated at component load."
        ),
    )
    output_mode: Literal["markdown", "text"] = Field(
        default="markdown",
        description="'markdown' (default): structure-preserving markdown per page. 'text': plain text per page.",
    )
    emit_per_page: bool = Field(
        default=False,
        description=(
            "False (default): one output row per document, with every page's markdown/text "
            "concatenated and a mean `confidence` across pages -- the same contract "
            "document_text_extractor uses (file_path/text columns), a drop-in alternative. "
            "True: one row PER PAGE, each with its own page_number and confidence -- useful for "
            "page-level citations downstream."
        ),
    )
    fail_on_page_error: bool = Field(
        default=False,
        description=(
            "A single failed page (LlamaParse couldn't parse that one page of an otherwise-"
            "successful document) is logged as a warning and that page's text is empty, by "
            "default. Set true to raise instead. A whole-DOCUMENT failure (the job itself came "
            "back FAILED) is always a soft, per-row failure regardless of this setting -- see "
            "the README."
        ),
    )
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Auto-inferred if not set.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage mapping: output column name -> list of upstream column names it was derived from.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
    include_preview_metadata: bool = Field(default=False, description="Include a preview of the output data in metadata (first N rows as a markdown table).")
    preview_rows: int = Field(default=25, ge=1, le=500, description="Rows to include in the preview metadata when include_preview_metadata is True.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'cron', 'dynamic', or None for unpartitioned.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="Passed through to the underlying partitions definition. 0 (default): only COMPLETED windows. 1: include the current, in-progress window.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying partitions definition (defaults to UTC).")
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format. Required for time-based partition types.")
    partition_date_column: Optional[Union[str, int]] = Field(default=None, description="Column used to filter upstream DataFrame to the current date partition key.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-axis partition spec. Overrides flat fields when set.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static or multi partitioning.")
    partition_static_dim: Optional[str] = Field(default=None, description="Dimension name for the static axis in multi-partitioning.")
    partition_static_column: Optional[Union[str, int]] = Field(default=None, description="Column used to filter upstream DataFrame to the current static partition dimension.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="after")
    def _validate_custom_prompt_tier(self):
        if self.custom_prompt and self.tier == "fast":
            raise ValueError(
                f"{self.asset_name}: custom_prompt requires tier != 'fast' (LlamaParse's 'fast' "
                "tier rejects agentic_options). Use 'cost_effective', 'agentic', or 'agentic_plus'."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='LlamaParse Document Extractor', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, load_context, {"api_key_env_var": "secret_env_var"}, service="LlamaParse")
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        direct_path = self.path
        direct_download = self.download
        direct_download_dir = self.download_dir
        direct_max_files = self.max_files
        api_key_env_var = self.api_key_env_var
        tier = self.tier
        version = self.version
        custom_prompt = self.custom_prompt
        output_mode = self.output_mode
        emit_per_page = self.emit_per_page
        fail_on_page_error = self.fail_on_page_error
        column_lineage = self.column_lineage

        _modes_set = sum(bool(x) for x in (upstream_asset_key, direct_path))
        if _modes_set != 1:
            raise ValueError(
                f"{asset_name}: must set exactly one of `upstream_asset_key` "
                f"(read from an existing asset) or `path` (list files directly, "
                f"no separate asset needed) -- got {_modes_set} set."
            )

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        _inferred_kinds = self.kinds or ["python"]
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix, seen elsewhere this session).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        def _do_extraction(context: AssetExecutionContext, df: pd.DataFrame, meta: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
            _original_cols = set(df.columns)
            client = _build_llama_cloud_client(api_key_env_var)

            all_rows: List[Dict[str, Any]] = []
            failures = 0
            total = len(df)
            context.log.info(f"Parsing {total} document(s) via LlamaParse (tier={tier!r})")
            for _, row in df.iterrows():
                file_ref = _resolve_file_ref(row)
                response = _parse_one_document(
                    client, file_ref, tier=tier, version=version, custom_prompt=custom_prompt, output_mode=output_mode,
                )
                rows = _response_to_rows(
                    response, file_ref, output_mode=output_mode, emit_per_page=emit_per_page,
                    fail_on_page_error=fail_on_page_error, tier=tier,
                )
                if rows and rows[0].get("parse_error"):
                    failures += 1
                    context.log.warning(f"LlamaParse job for {file_ref!r} did not complete successfully: {rows[0]['parse_error']}")
                all_rows.extend(rows)

            out_df = pd.DataFrame(all_rows)

            if meta is not None:
                meta.update({"num_documents": total, "parse_failures": failures, "tier": tier})
            else:
                context.add_output_metadata({"num_documents": MetadataValue.int(total), "parse_failures": MetadataValue.int(failures), "tier": MetadataValue.text(tier)})

            if include_preview and len(out_df) > 0:
                try:
                    _prev = out_df.sample(min(preview_rows, len(out_df))) if len(out_df) > preview_rows * 10 else out_df.head(preview_rows)
                    _prev_md = MetadataValue.md(_prev.to_markdown(index=False))
                    if meta is not None:
                        meta["preview"] = _prev_md
                    else:
                        context.add_output_metadata({"preview": _prev_md})
                except Exception as e:
                    context.log.warning(f"preview emission failed: {e}")

            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[TableColumn(name=str(col), type=str(out_df.dtypes[col])) for col in out_df.columns])
            _metadata: Dict[str, Any] = {
                "dagster/row_count": MetadataValue.int(len(out_df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
            }
            _effective_lineage = column_lineage
            if not _effective_lineage and upstream_asset_key:
                _effective_lineage = {col.name: [col.name] for col in _col_schema.columns if col.name in _original_cols}
            if _effective_lineage and upstream_asset_key:
                _upstream_key = AssetKey.from_user_string(upstream_asset_key)
                _lineage_deps = {
                    str(out_col): [TableColumnDep(asset_key=_upstream_key, column_name=str(ic)) for ic in in_cols]
                    for out_col, in_cols in _effective_lineage.items()
                }
                _metadata["dagster/column_lineage"] = MetadataValue.column_lineage(TableColumnLineage(_lineage_deps))
            if meta is not None:
                meta.update(_metadata)
            else:
                context.add_output_metadata(_metadata)
            return out_df

        asset_kwargs = dict(
            retry_policy=_retry_policy,
            key=AssetKey.from_user_string(asset_name),
            partitions_def=partitions_def,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            group_name=self.group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )

        def _run_direct(context: AssetExecutionContext) -> pd.DataFrame:
            context.log.info(f"Listing files matching {direct_path!r}")
            df = _list_files_direct(direct_path, direct_max_files, direct_download, direct_download_dir)
            context.log.info(f"Found {len(df)} file(s)")
            return _do_extraction(context, df)

        def _run_upstream(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            if context.has_partition_key:
                _pk = context.partition_key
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
            return _do_extraction(context, upstream.copy())

        if direct_path:
            @asset(description=self.description, **asset_kwargs)
            def _asset(context: AssetExecutionContext) -> pd.DataFrame:
                return _run_direct(context)
        else:
            @asset(description=self.description, ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}, **asset_kwargs)
            def _asset(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
                return _run_upstream(context, upstream)

        from dagster import build_column_schema_change_checks
        _schema_checks = build_column_schema_change_checks(assets=[_asset])
        return Definitions(assets=[_asset], asset_checks=list(_schema_checks))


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
