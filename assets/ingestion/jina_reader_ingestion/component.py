"""JinaReaderIngestionComponent -- Fetch clean markdown for a list of URLs using Jina AI's
Reader API (r.jina.ai).

Jina Reader turns any web page into clean, LLM-friendly markdown -- a well-known free/
low-cost alternative to Firecrawl for feeding a RAG pipeline. Verified against Jina's own
docs (https://jina.ai/reader/, https://docs.jina.ai/reader, https://github.com/jina-ai/reader)
rather than guessed:

- Request shape: GET https://r.jina.ai/<target-url>. A POST form variant exists for
  hash-based SPA routes (`curl -X POST 'https://r.jina.ai/' -d 'url=...'`) but GET is the
  documented default and is what this component uses.
- `Accept: application/json` is the documented switch for structured JSON output (vs. raw
  markdown text): "Use the accept-header to control the output format" -- confirmed content
  lands at `response["data"]["content"]`, with `response["data"]["links"]` /
  `response["data"]["images"]` also documented. `title`/`url` under `data` are part of
  Jina Reader's well-known JSON response shape; this component reads them defensively
  (falls back to the requested URL / no title if a field is absent) rather than assuming
  they are always present.
- Auth is optional: "Authorization: Bearer $JINA_API_KEY". Reader's documented rate limits
  are 20 RPM with no key vs. 500 RPM with a free API key (5,000 RPM for premium keys) --
  this component works with `api_key_env_var` unset.
- Real, documented per-request headers used here: `X-Target-Selector` (CSS selector --
  "returns content within the matched element instead of the full page"),
  `X-Wait-For-Selector` (CSS selector -- "waits until the matched element is rendered
  before returning", for JS-rendered pages), `X-Timeout` (integer seconds, max 180 --
  "Reader will not return early; it waits for network idle or until the timeout is
  reached"), and `X-With-Generated-Alt` (captions images lacking alt text).

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame. Set
`destination` to persist directly to any dlt-supported destination (snowflake, bigquery,
postgres, filesystem, etc.). See `assets/ingestion/DESTINATIONS.md` for the full
configuration reference.

Row shape per fetched URL: `url`, `title`, `text` (the page's clean markdown -- named
`text` rather than `markdown` so it lines up with assets/ai/document_chunker's default
`source_column='text'` with zero extra config), `fetched_at` (ISO timestamp), `error`
(None on success; the exception message on a per-URL fetch failure). A failure fetching
one URL never fails the whole run -- it is recorded as a row with `error` set and
`text`/`title` null, so downstream can filter `error.isnull()` before chunking. Point
document_chunker's `metadata_columns` at `url,title,fetched_at` to carry them through
chunking.
"""

import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import pandas as pd
import dlt
import requests
from dagster import (
    BackfillPolicy,
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    EnvVar,
    MaterializeResult,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


# BEGIN column-hashing helper (inlined per component; keep copies identical, see tests/test_column_hashing_ingestion.py)
def _resolve_hash_salt(hash_salt, hash_salt_env_var):
    if hash_salt:
        return hash_salt
    if hash_salt_env_var:
        val = os.environ.get(hash_salt_env_var)
        if val is None:
            raise ValueError(
                f"hash_salt_env_var={hash_salt_env_var!r} references an environment "
                "variable that is not set."
            )
        return val
    return None


def _make_hash_columns_map(columns, salt):
    import hashlib

    def _hash_map(doc):
        for col in columns:
            value = doc.get(col)
            if value is not None:
                doc[col] = hashlib.sha256((str(value) + salt).encode()).hexdigest()
        return doc

    return _hash_map


def _apply_hash_columns(resources, hash_columns, hash_salt, hash_salt_env_var):
    """Pseudonymizes `hash_columns` (salted SHA-256, hex-encoded) on every resource in
    `resources` (an iterable of DltResource objects -- e.g. source.resources.values()
    or a selected_resources list) before the data reaches the destination -- dlt's own
    documented deterministic-hashing pattern for PII (https://dlthub.com/docs/
    general-usage/customising-pipelines/pseudonymizing_columns), via
    DltResource.add_map(), wired up as a config option instead of requiring a custom
    Python module."""
    if not hash_columns:
        return
    salt = _resolve_hash_salt(hash_salt, hash_salt_env_var)
    if not salt:
        raise ValueError(
            "hash_columns is set but neither hash_salt nor hash_salt_env_var is -- a "
            "salt is required (a hardcoded/shared salt would let the hash be reversed "
            "by dictionary attack on common values, e.g. emails)."
        )
    hash_map = _make_hash_columns_map(hash_columns, salt)
    for resource in resources:
        resource.add_map(hash_map)
# END column-hashing helper

# BEGIN dlt-advanced-options helper (inlined per component; keep copies identical, see tests/test_dlt_advanced_options_ingestion.py)
_SCHEMA_CONTRACT_MAP = {
    "allow_all": {"tables": "evolve", "columns": "evolve", "data_type": "evolve"},
    "allow_new_columns": {"tables": "evolve", "columns": "evolve", "data_type": "freeze"},
    "block_all": {"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
}


def _resolve_schema_contract(on_schema_change):
    contract = _SCHEMA_CONTRACT_MAP.get(on_schema_change)
    if contract is None:
        raise ValueError(
            f"on_schema_change={on_schema_change!r} must be one of {sorted(_SCHEMA_CONTRACT_MAP)}."
        )
    return dict(contract)


def _make_exclude_columns_map(columns):
    def _exclude_map(doc):
        for col in columns:
            doc.pop(col, None)
        return doc

    return _exclude_map


def _apply_exclude_columns(resources, exclude_columns):
    """Drops `exclude_columns` from every row in every resource before the data
    reaches the destination -- same per-resource add_map mechanism as
    _apply_hash_columns, applied first (see call sites) so a column in both ends up
    excluded, not hashed-then-excluded."""
    if not exclude_columns:
        return
    exclude_map = _make_exclude_columns_map(exclude_columns)
    for resource in resources:
        resource.add_map(exclude_map)


def _apply_max_rows_per_resource(resources, max_rows_per_resource):
    """Caps how many rows each resource loads -- a real cap on real rows landed in the
    real destination, never a dry run. DltResource.add_limit(count_rows=True) counts
    actual rows, not pages/yields (verified against dlt 1.30.0)."""
    if not max_rows_per_resource:
        return
    for resource in resources:
        resource.add_limit(max_items=max_rows_per_resource, count_rows=True)
# END dlt-advanced-options helper


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _dedupe_by_doc_id(df: "pd.DataFrame") -> Tuple["pd.DataFrame", int]:
    """Safety net against duplicate doc_id/url rows in the returned DataFrame, regardless of
    write_disposition -- keeps the row with the latest `updated_at` per doc_id. Returns
    (deduped_df, rows_removed)."""
    if "doc_id" not in df.columns or df.empty:
        return df, 0
    before = len(df)
    if "updated_at" in df.columns:
        df = df.sort_values("updated_at", kind="stable").drop_duplicates(subset="doc_id", keep="last")
    else:
        df = df.drop_duplicates(subset="doc_id", keep="last")
    return df.reset_index(drop=True), before - len(df)


def _strip_repeated_boilerplate_lines(contents: List[str], min_page_fraction: float = 0.6) -> Tuple[List[str], int]:
    """Cross-page pass, on top of Jina Reader's own server-side cleaning: drops lines that
    appear (after whitespace-normalization) on at least `min_page_fraction` of the given pages --
    catches chrome Jina's own "clean markdown" heuristic still lets through (a 'Sign in' link or
    promo banner it treats as real content). Needs at least 2 pages to have any cross-page
    signal at all. Returns (cleaned_contents, total_chars_removed)."""
    if len(contents) < 2:
        return contents, 0
    line_page_counts: Dict[str, int] = {}
    per_page_lines: List[List[str]] = []
    for content in contents:
        lines = [ln.strip() for ln in (content or "").split("\n")]
        per_page_lines.append(lines)
        for line in {ln for ln in lines if ln}:
            line_page_counts[line] = line_page_counts.get(line, 0) + 1
    threshold = max(2, int(len(contents) * min_page_fraction))
    frequent_lines = {line for line, count in line_page_counts.items() if count >= threshold}
    if not frequent_lines:
        return contents, 0
    cleaned: List[str] = []
    removed_chars = 0
    for content, lines in zip(contents, per_page_lines):
        raw_lines = (content or "").split("\n")
        kept = [raw for raw, stripped in zip(raw_lines, lines) if stripped not in frequent_lines]
        new_content = "\n".join(kept)
        removed_chars += len(content or "") - len(new_content)
        cleaned.append(new_content)
    return cleaned, removed_chars


def _fetch_jina_page(url, api_key, target_selector, wait_for_selector, timeout_seconds, with_generated_alt):
    """GET https://r.jina.ai/<url> with Accept: application/json. See the module
    docstring for the verified request/response shape and sources. Defensive about the
    exact JSON shape: falls back to the raw response text as `text` if the body isn't
    JSON (Accept header can be ignored by some proxies/CDNs in front of r.jina.ai), and
    to the requested URL / no title if `data.url` / `data.title` are absent."""
    headers = {"Accept": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    if target_selector:
        headers["X-Target-Selector"] = target_selector
    if wait_for_selector:
        headers["X-Wait-For-Selector"] = wait_for_selector
    if timeout_seconds:
        headers["X-Timeout"] = str(timeout_seconds)
    if with_generated_alt:
        headers["X-With-Generated-Alt"] = "true"

    http_timeout = (timeout_seconds or 180) + 30
    resp = requests.get(f"https://r.jina.ai/{url}", headers=headers, timeout=http_timeout)
    resp.raise_for_status()

    import hashlib

    fetched_at = datetime.now(timezone.utc).isoformat()

    def _contract_row(resolved_url, title, text):
        return {
            # Document source contract (shared by every document-source ingestion
            # component feeding document_chunker): doc_id/content/title/url/
            # source_type/updated_at/content_hash.
            "doc_id": resolved_url,
            "content": text,
            "title": title,
            "url": resolved_url,
            "source_type": "jina_reader",
            "updated_at": fetched_at,
            "content_hash": hashlib.sha256((text or "").encode("utf-8")).hexdigest(),
            "fetched_at": fetched_at,
            "text": text,
            "error": None,
        }

    try:
        payload = resp.json()
    except ValueError:
        return _contract_row(url, None, resp.text)

    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        data = payload if isinstance(payload, dict) else {}
    return _contract_row(data.get("url") or url, data.get("title"), data.get("content"))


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


# BEGIN partition row-filter helper (inlined per component; keep copies identical, see tests/test_partition_port_ingestion.py)
from typing import Literal  # noqa: E402,F401


def _filter_df_to_partition(df, context, partition_date_column, partition_static_column):
    """Keep the rows that belong to the run's partition(s). A no-op for an unpartitioned run.

    Time partitions use `context.partition_time_window` (which spans the whole range of a backfill run) against
    `partition_date_column`; static/dynamic/multi partitions match `partition_static_column` against
    `context.partition_keys`. Without the relevant column the frame is returned unchanged."""
    import pandas as pd

    if not (context.has_partition_key or context.has_partition_key_range):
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
# END partition row-filter helper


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


# BEGIN preview-safe metadata (inlined per component; keep copies identical — see tests/test_preview_safe_metadata_drift.py)
def _safe_preview_markdown(df, preview_rows: int, max_cell_chars: int = 200) -> str:
    """Row-sample/head to preview_rows, then truncate every cell's text representation to
    max_cell_chars before rendering to markdown. Without this, a text/content column embeds a
    document's FULL text in materialization metadata -- confirmed real: a single large page's
    full body alone pushed a Dagster+ materialization event past its 5 MB per-event limit,
    failing the run. Truncation happens on the already-sampled rows only (cheap)."""
    sample = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)

    def _truncate(v):
        s = "" if v is None else str(v)
        return s if len(s) <= max_cell_chars else s[:max_cell_chars] + "…"

    sample = sample.map(_truncate) if hasattr(sample, "map") else sample.applymap(_truncate)
    return sample.to_markdown(index=False)
# END preview-safe metadata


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


class JinaReaderIngestionComponent(Component, Model, Resolvable):
    """Fetch clean markdown for a list of URLs using Jina AI's Reader API (r.jina.ai) --
    a free/low-cost alternative to Firecrawl for turning web pages into clean text for a
    RAG pipeline.

    One asset, keyed `asset_name`: fetches every URL in `urls` and returns one row per
    URL (`url`, `title`, `text`, `fetched_at`, `error`). There is no multi-table concept
    here -- unlike most ingestion components in this repo, this one has no
    `asset_shape='multi_asset'` option.

    Example:

        ```yaml
        type: dagster_community_components.JinaReaderIngestionComponent
        attributes:
          asset_name: jina_reader_ingestion
          urls: "https://docs.dagster.io,https://jina.ai/reader"
          api_key_env_var: JINA_API_KEY
        ```
    """

    asset_name: str = Field(description="Name of the asset that will hold the data")

    urls: str = Field(description="Comma-separated list of URLs to fetch via Jina Reader.")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Jina AI login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: Optional[str] = Field(
        default="JINA_API_KEY",
        description=(
            "Name of the env var holding your Jina API key, sent as 'Authorization: "
            "Bearer <key>'. Jina Reader works anonymously (no key) at a lower rate limit "
            "(20 requests/minute per Jina's docs vs. 500+ with a free key) -- leave this "
            "unset, or point it at an env var that happens to be unset, to fetch without "
            "a key."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    target_selector: Optional[str] = Field(
        default=None,
        description=(
            "Sent as the X-Target-Selector request header: a CSS selector. When set, "
            "Jina Reader returns content within the matched element only, instead of the "
            "full page."
        ),
    )
    wait_for_selector: Optional[str] = Field(
        default=None,
        description=(
            "Sent as the X-Wait-For-Selector request header: a CSS selector. When set, "
            "Jina Reader waits until the matched element is rendered before extracting "
            "content -- useful for JS-rendered/dynamically-loaded pages."
        ),
    )
    request_timeout_seconds: Optional[int] = Field(
        default=None,
        description=(
            "Sent as the X-Timeout request header (integer seconds; Jina caps this at "
            "180). When set, Jina Reader waits for network idle or this timeout before "
            "returning instead of returning early -- useful for slow or JS-heavy pages. "
            "Leave unset for Jina's own default early-return behavior."
        ),
    )
    with_generated_alt: bool = Field(
        default=False,
        description=(
            "Sent as the X-With-Generated-Alt request header. When True, Jina Reader "
            "captions every image on the page and adds 'Image [idx]: [caption]' as alt "
            "text for images that don't already have one -- useful when image content "
            "matters for the downstream RAG pipeline's retrieval."
        ),
    )
    strip_boilerplate: bool = Field(
        default=True,
        description=(
            "Jina's Reader API already strips most nav/footer chrome server-side before "
            "returning clean markdown -- this adds a cross-page pass on top: any line that "
            "repeats across a wide fraction of this run's fetched pages (e.g. a 'Sign in' "
            "link or promo banner Jina's own cleaning still let through) is dropped from "
            "every page it appears on. Needs at least 2 URLs to have any cross-page signal; "
            "a no-op below that. Run metadata reports `removed_chars`."
        ),
    )

    hash_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to pseudonymize (salted SHA-256, hex-encoded) before the data "
            "reaches the destination -- same deterministic-hashing pattern dlt's own docs "
            "recommend for PII (https://dlthub.com/docs/general-usage/customising-pipelines/"
            "pseudonymizing_columns). A column missing from a given resource's rows is "
            "skipped, not an error. Requires hash_salt or hash_salt_env_var."
        ),
    )
    hash_salt: Optional[str] = Field(
        default=None,
        description=(
            "Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns "
            "is set -- a hardcoded/shared salt would let the hash be reversed by dictionary "
            "attack on common values. Use \"{{ env.VAR_NAME }}\" for the inline form. Keep it "
            "stable across runs: changing it changes every hash."
        ),
    )
    hash_salt_env_var: Optional[str] = Field(
        default=None,
        description="Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    on_schema_change: Literal["allow_all", "allow_new_columns", "block_all"] = Field(
        default="allow_all",
        description=(
            "What to do when incoming data's shape differs from the destination table's "
            "established schema (new columns, or a column's data type changing). "
            "'allow_all' (default, today's behavior): accept any change. "
            "'allow_new_columns': accept new columns, but reject (fail the run) a column "
            "whose data type would change. 'block_all': reject both new columns and data "
            "type changes. A resource's own first materialization can always create its "
            "initial schema in every mode -- 'block_all' only locks down an ALREADY-"
            "established table's columns/types. A rejected change fails the run with a "
            "clear error naming the table and column -- it is never silently dropped."
        ),
    )
    exclude_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to drop from every row before it reaches the destination. "
            "Applied before hash_columns (so a column in both ends up excluded, not "
            "hashed-then-excluded). A column missing from a given resource's rows is "
            "skipped, not an error, matching hash_columns. Note: `title`/`text`/"
            "`error` are always present in the destination schema (hinted explicitly "
            "so they survive an all-null load -- document_chunker and other "
            "downstream consumers depend on `text` always existing), so excluding one "
            "of them nulls its values rather than removing the column; excluding "
            "`url`/`fetched_at` removes the column entirely, same as any other "
            "ingestion component in this repo."
        ),
    )
    max_rows_per_resource: Optional[int] = Field(
        default=None,
        description=(
            "Caps how many rows (URLs) load. Unset (default): no cap. This still loads "
            "real rows into the real destination -- it is not a dry run or a preview -- "
            "meant for a first run to check a connection and the shape of the data "
            "cheaply, not for routine use. Never applied unless you set it."
        ),
    )
    write_disposition: Literal["replace", "append", "merge"] = Field(
        default="replace",
        description=(
            "dlt write disposition for the destination table. 'replace' (default): each run's "
            "fetch fully replaces the table. dlt's own default ('append', this component's own "
            "previous hard-coded value) has no notion of a previous run's pages becoming stale "
            "-- every re-run keeps adding another full copy of every page on top of the last "
            "(a real, previously-shipped bug: row_count doubled on every rerun of the same "
            "URLs, with no way to tell the loads apart downstream). 'merge': upserts keyed on "
            "`doc_id` (the page URL) -- keeps pages from a prior run this run didn't "
            "re-fetch, unlike 'replace' which drops them. 'append': the old behavior, kept as "
            "an explicit opt-in for anyone who deliberately wants a historical log of every "
            "fetch rather than current-state pages."
        ),
    )

    # --- Destination fields (see ../DESTINATIONS.md) --------------------------

    destination: Optional[str] = Field(
        default=None,
        description=(
            "dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', "
            "'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', "
            "'mssql', 'motherduck'). Leave empty for in-memory DuckDB -> DataFrame mode."
        ),
    )
    dataset_name: Optional[str] = Field(
        default=None,
        description="Target dataset/schema in the destination. Defaults to the asset name.",
    )
    persist_only: bool = Field(
        default=False,
        description=(
            "If True with destination set: emit a MaterializeResult and skip DataFrame return. "
            "If False: query the destination back into a DataFrame (only meaningful for SQL "
            "destinations -- non-SQL destinations always emit MaterializeResult)."
        ),
    )
    destination_credentials_url: Optional[str] = Field(
        default=None,
        description=(
            "Inline connection string passed to dlt's destination factory. Useful when one "
            "Dagster project ingests into multiple accounts of the same destination type. "
            "If unset, dlt resolves credentials from env vars -- see ../DESTINATIONS.md."
        ),
    )
    destination_credentials_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Alternative to destination_credentials_url: name of an env var holding the "
            "connection string. Resolved at run-time."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    bucket_url: Optional[str] = Field(
        default=None,
        description=(
            "Bucket/path URL for filesystem-shaped storage (e.g. 's3://my-bucket/path', "
            "'gs://my-bucket/path', 'az://my-container/path', or 'file:///local/path'). "
            "Required when destination='filesystem' (the final write target). Also used "
            "as the staging area when destination='databricks' or 'athena', both of which "
            "require an intermediate filesystem stage before the warehouse-side load -- "
            "dlt resolves the bucket's credentials from the destination-appropriate "
            "standard environment variables (e.g. AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY) "
            "unless destination_credentials_url/destination_credentials_env_var is set."
        ),
    )
    destination_file_format: Optional[str] = Field(
        default=None,
        description=(
            "File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' "
            "(parquet needs the pyarrow package). Files are then written uncompressed, one folder "
            "per table, so they open directly. Leave empty for dlt's default, gzipped JSON lines."
        ),
        json_schema_extra={"enum": ["csv", "jsonl", "parquet"]},
    )
    athena_query_result_bucket: Optional[str] = Field(
        default=None,
        description=(
            "Optional S3 path where Athena writes query results (e.g. "
            "'s3://my-bucket/results/'). Only used when destination='athena'. May be "
            "omitted to use Athena-managed query results instead."
        ),
    )

    # --- Standard asset metadata -----------------------------------------------

    description: Optional[str] = Field(default=None, description="Asset description")
    group_name: Optional[str] = Field(default="jina_reader_ingestion", description="Asset group for organization")
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners -- list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set.",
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
        default=True, description="Include sample data preview in metadata"
    )
    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when `include_preview_metadata` is True. "
            "For long DataFrames (>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned.",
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
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (the date-window "
            "filter below already handles a multi-partition range correctly). "
            "'multi_run' launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager "
            "cannot persist a single_run output spanning multiple partitions "
            "and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",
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

    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.")

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current date partition key (e.g. 'updated_at').",
    )

    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current static/dynamic partition key.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    def _resolve_destination(self):
        """Build the dlt `destination` argument."""
        if not self.destination:
            return "duckdb"
        creds = None
        if self.destination_credentials_url:
            creds = self.destination_credentials_url
        elif self.destination_credentials_env_var:
            creds = EnvVar(self.destination_credentials_env_var).get_value()
        if creds:
            factory = getattr(dlt.destinations, self.destination, None)
            if factory is not None:
                return factory(credentials=creds)
        return self.destination

    def _resolve_destination_with_bucket(self):
        """Wraps _resolve_destination() to inject `bucket_url` (filesystem)
        or `query_result_bucket` (athena) -- dlt needs these to know where
        to write/query, separately from the staging area wired by
        _resolve_staging() for destinations that go through one."""
        if self.destination == "filesystem" and self.bucket_url:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
            if self.destination_file_format:
                # dlt gzips what it writes unless told not to, and a .csv.gz doesn't open in a spreadsheet.
                dlt.config["normalize.data_writer.disable_compression"] = True
                return dlt.destinations.filesystem(
                    bucket_url=self.bucket_url,
                    credentials=creds,
                    preferred_loader_file_format=self.destination_file_format,
                )
            return dlt.destinations.filesystem(bucket_url=self.bucket_url, credentials=creds)
        if self.destination == "athena" and self.athena_query_result_bucket:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
            athena_kwargs = {"query_result_bucket": self.athena_query_result_bucket}
            if creds:
                athena_kwargs["credentials"] = creds
            return dlt.destinations.athena(**athena_kwargs)
        return self._resolve_destination()

    def _resolve_staging(self):
        """Build the dlt `staging` argument. Databricks and Athena both load
        via an intermediate filesystem stage (files copied to a bucket, then
        loaded into the warehouse from there) -- dlt requires this staging
        destination to be activated explicitly, it is never auto-enabled.
        Unconditionally activates staging for these two (there's no direct-load
        mode for them in dlt); if `bucket_url` is set inline, build the
        filesystem destination with it explicitly, otherwise fall back to the
        bare 'filesystem' string so dlt resolves bucket_url/credentials from
        DESTINATION__FILESYSTEM__* env vars, consistent with how every other
        destination in this component resolves credentials by default."""
        if self.destination not in ("databricks", "athena"):
            return None
        if self.bucket_url:
            return dlt.destinations.filesystem(bucket_url=self.bucket_url)
        return "filesystem"

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Jina Reader Ingestion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"api_key_env_var": "secret_env_var"}, service="Jina AI")
        _column_lineage_md = _column_lineage_metadata(self)
        component = self
        asset_name = self.asset_name
        description = self.description or "Fetch clean markdown for a list of URLs using Jina AI's Reader API (r.jina.ai)."
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        destination = self.destination
        dataset_name = self.dataset_name or asset_name
        persist_only = self.persist_only
        hash_columns = self.hash_columns
        hash_salt = self.hash_salt
        hash_salt_env_var = self.hash_salt_env_var
        on_schema_change = self.on_schema_change
        exclude_columns = self.exclude_columns
        max_rows_per_resource = self.max_rows_per_resource
        write_disposition = self.write_disposition
        urls_list = [u.strip() for u in self.urls.split(",") if u.strip()]
        if not urls_list:
            raise ValueError("JinaReaderIngestionComponent: 'urls' must contain at least one URL.")
        table_name = "pages"
        target_selector = self.target_selector
        wait_for_selector = self.wait_for_selector
        request_timeout_seconds = self.request_timeout_seconds
        with_generated_alt = self.with_generated_alt
        strip_boilerplate = self.strip_boilerplate
        api_key_env_var = self.api_key_env_var

        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "mssql": "mssql", "clickhouse": "clickhouse", "duckdb": "duckdb",
            "motherduck": "duckdb", "databricks": "databricks", "athena": "athena",
            "filesystem": "filesystem", "delta": "delta", "iceberg": "iceberg",
        }
        _inferred_kinds = list(self.kinds or [])
        if destination and destination in _kind_map:
            _inferred_kinds.append(_kind_map[destination])
        if not _inferred_kinds:
            _inferred_kinds = ["jina_reader", "python"]
        if "rag" not in _inferred_kinds:
            _inferred_kinds.append("rag")
        if "documents" not in _inferred_kinds:
            _inferred_kinds.append("documents")
        _inferred_kinds = list(dict.fromkeys(_inferred_kinds))

        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        owners = self.owners or []

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule,
            cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset,
            timezone=self.partition_timezone,
        )

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (self.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(self.retry_policy_backoff or "fixed").upper()]),
            )

        @asset(
            pool=self.pool,
            retry_policy=_retry_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            key=AssetKey.from_user_string(asset_name),
            description=description,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def jina_reader_ingestion_asset(context: AssetExecutionContext):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)

            context.log.info(
                f"Starting Jina Reader ingestion for {len(urls_list)} URL(s), "
                f"destination={destination or 'duckdb (in-memory)'}"
            )

            api_key = EnvVar(api_key_env_var).get_value() if api_key_env_var else None
            _removed_chars_holder = {"value": 0}

            @dlt.resource(
                name=table_name,
                write_disposition=write_disposition,
                # `title`/`text`/`error` can each be entirely null within a single load
                # (every URL fails -> title/text all None; every URL succeeds -> error
                # all None) -- without a hint, dlt can't infer a type from an all-null
                # column and silently DROPS it from the destination table instead of
                # creating it nullable (verified empirically against dlt: a column
                # with no non-null values in its first load is never materialized).
                # Hinted explicitly so the documented row shape (url, title, text,
                # fetched_at, error) is always present -- document_chunker and other
                # downstream consumers depend on `text` always existing. NOTE:
                # because these are hinted, excluding one of them via
                # `exclude_columns` nulls its values but does not remove the column
                # from the destination schema (unlike exclude_columns on an
                # un-hinted column, e.g. `fetched_at`, which does remove it entirely).
                columns={
                    "title": {"data_type": "text", "nullable": True},
                    "text": {"data_type": "text", "nullable": True},
                    "content": {"data_type": "text", "nullable": True},
                    "content_hash": {"data_type": "text", "nullable": True},
                    "error": {"data_type": "text", "nullable": True},
                },
            )
            def _pages_resource():
                rows: List[Dict[str, Any]] = []
                for url in urls_list:
                    try:
                        rows.append(_fetch_jina_page(
                            url, api_key, target_selector, wait_for_selector,
                            request_timeout_seconds, with_generated_alt,
                        ))
                    except Exception as e:  # noqa: BLE001 -- one bad URL must not fail the whole run
                        context.log.warning(f"Jina Reader fetch failed for {url!r}: {e}")
                        _failed_at = datetime.now(timezone.utc).isoformat()
                        rows.append({
                            "doc_id": url,
                            "content": None,
                            "title": None,
                            "url": url,
                            "source_type": "jina_reader",
                            "updated_at": _failed_at,
                            "content_hash": None,
                            "fetched_at": _failed_at,
                            "text": None,
                            "error": str(e),
                        })
                if strip_boilerplate and rows:
                    import hashlib as _hashlib
                    cleaned_contents, removed_chars = _strip_repeated_boilerplate_lines([r.get("content") or "" for r in rows])
                    _removed_chars_holder["value"] = removed_chars
                    for row, cleaned in zip(rows, cleaned_contents):
                        if row.get("content") and cleaned != row["content"]:
                            row["content"] = cleaned
                            row["text"] = cleaned
                            row["content_hash"] = _hashlib.sha256(cleaned.encode("utf-8")).hexdigest()
                    if removed_chars:
                        context.log.info(f"strip_boilerplate: removed {removed_chars} repeated-line char(s) across {len(rows)} page(s)")
                yield from rows

            dlt_resources = [_pages_resource()]
            if write_disposition == "merge":
                for _r in dlt_resources:
                    _r.apply_hints(primary_key="doc_id")

            pipeline = dlt.pipeline(
                pipeline_name=f"{asset_name}_pipeline",
                destination=component._resolve_destination_with_bucket(),
                staging=component._resolve_staging(),
                dataset_name=dataset_name,
            )

            context.log.info("Fetching pages from Jina Reader...")
            if on_schema_change != "allow_all":
                for _r in dlt_resources:
                    _r.apply_hints(schema_contract=_resolve_schema_contract(on_schema_change))
            if exclude_columns:
                _apply_exclude_columns(dlt_resources, exclude_columns)
            if hash_columns:
                _apply_hash_columns(dlt_resources, hash_columns, hash_salt, hash_salt_env_var)
            if max_rows_per_resource:
                _apply_max_rows_per_resource(dlt_resources, max_rows_per_resource)

            load_info = pipeline.run(dlt_resources)
            context.log.info(f"Jina Reader data loaded: {load_info}")
            load_id = load_info.loads_ids[0] if getattr(load_info, "loads_ids", None) else None

            base_metadata = {
                "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                "dataset_name": MetadataValue.text(dataset_name),
                "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                "urls_requested": MetadataValue.int(len(urls_list)),
                "write_disposition": MetadataValue.text(write_disposition),
                "load_id": MetadataValue.text(load_id) if load_id else MetadataValue.null(),
            }
            if strip_boilerplate:
                base_metadata["removed_chars"] = MetadataValue.int(_removed_chars_holder["value"])

            non_sql_destinations = {"filesystem", "delta", "iceberg"}
            is_non_sql = destination in non_sql_destinations
            if persist_only or is_non_sql:
                if is_non_sql and not persist_only:
                    context.log.warning(
                        f"destination={destination!r} is not SQL-backed; cannot return DataFrame. "
                        f"Set persist_only=true to silence this warning."
                    )
                return MaterializeResult(metadata=base_metadata)

            with pipeline.sql_client() as client:
                try:
                    with client.execute_query(f"SELECT * FROM {dataset_name}.{table_name}") as cur:
                        df = cur.df()
                except Exception as e:
                    context.log.warning(f"Could not load {table_name!r}: {e}")
                    df = pd.DataFrame()

            if len(df) == 0:
                context.log.warning("No data extracted from Jina Reader.")
                return Output(value=df, metadata=base_metadata)

            df, duplicate_rows_removed = _dedupe_by_doc_id(df)
            if duplicate_rows_removed:
                context.log.warning(
                    f"Dropped {duplicate_rows_removed} duplicate doc_id row(s) from the returned "
                    f"DataFrame (kept the latest updated_at per doc_id)."
                )
            df = _filter_df_to_partition(df, context, component.partition_date_column, component.partition_static_column)

            from dagster import TableColumn, TableSchema
            failed = int(df["error"].notna().sum()) if "error" in df.columns else 0
            metadata = {
                **base_metadata,
                "dagster/row_count": MetadataValue.int(len(df)),
                "row_count": MetadataValue.int(len(df)),
                "rows_returned": MetadataValue.int(len(df)),
                "duplicate_rows_removed": MetadataValue.int(duplicate_rows_removed),
                "column_count": MetadataValue.int(len(df.columns)),
                "urls_failed": MetadataValue.int(failed),
                "urls_succeeded": MetadataValue.int(len(df) - failed),
                "dagster/column_schema": MetadataValue.table_schema(
                    TableSchema(columns=[TableColumn(name=str(c), type=str(df.dtypes[c])) for c in df.columns])
                ),
            }
            if include_preview and len(df) > 0:
                try:
                    metadata["preview"] = MetadataValue.md(_safe_preview_markdown(df, preview_rows))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            return Output(value=df, metadata=metadata)

        return Definitions(assets=[jina_reader_ingestion_asset])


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

# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper
