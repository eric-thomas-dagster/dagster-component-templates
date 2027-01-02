"""LLM-extraction dict → brand-new, freeform, multi-section Notion page.

Creates a NEW standalone page under a fixed parent page on every materialization,
built from the structured fields an upstream `agentic_pipeline` `extract` step (or
any step producing a dict with a nested structured-fields sub-dict) emits.

This fills a real gap the other two Notion reverse-ETL components don't cover:
  - `notion_page_sync`        — UPDATE-ONLY against one fixed, already-existing
                                 page_id. Its own docstring says outright: "For
                                 creating brand-new pages on every run, use the
                                 `notion_resource` directly from your own asset --
                                 that's not a materialization pattern." No body/block
                                 content support beyond one markdown blob replace.
  - `notion_database_upsert`  — flat tabular property-upsert into a database. No
                                 block/body content at all.

This component builds the real Notion block JSON (headings, paragraphs, bulleted
lists) for a brand-new page every run, via `NotionResource.create_page` directly.

Pairs with:
  - `notion_resource`       — connection (required)
  - `context_receipt_store` — optional provenance recording after a successful
                               page creation
  - `agentic_pipeline`'s `extract` op — typical upstream: its output asset's value
                               is `{"text": ..., "extracted": {...fields...}, "model": ...}`;
                               this component reads the `extracted` sub-key (configurable
                               via `extracted_field`, default "extracted" -- confirmed
                               against `_do_extract`'s actual return dict).
"""
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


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


def _substitute(template: str, fields: Dict[str, Any]) -> str:
    """Template a string against `fields` via plain `str.replace("{"+k+"}", ...)`.

    NOT `.format` -- this repo's established templating convention elsewhere
    (agentic_pipeline, polars_pipeline, ticket_classifier, ml_pipeline, ...) so
    literal braces unrelated to a known field survive unresolved instead of
    raising a KeyError/IndexError.
    """
    out = template
    for k, v in fields.items():
        out = out.replace("{" + k + "}", str(v))
    return out


def _rich_text(content: str) -> List[dict]:
    return [{"type": "text", "text": {"content": content}}]


def _heading_block(text: str) -> dict:
    return {"object": "block", "type": "heading_2", "heading_2": {"rich_text": _rich_text(text)}}


def _paragraph_block(text: str) -> dict:
    return {"object": "block", "type": "paragraph", "paragraph": {"rich_text": _rich_text(text)}}


def _bulleted_list_item_block(text: str) -> dict:
    return {
        "object": "block",
        "type": "bulleted_list_item",
        "bulleted_list_item": {"rich_text": _rich_text(text)},
    }


def _render_paragraph_value(value: Any) -> str:
    """List -> newline-joined; scalar -> str(value)."""
    if isinstance(value, (list, tuple)):
        return "\n".join(str(v) for v in value)
    return str(value)


def _section_blocks(heading: str, field: str, fmt: str, extracted: Dict[str, Any]) -> List[dict]:
    """Build a heading_2 block plus its content block(s) for one section spec."""
    if field not in extracted:
        return []
    value = extracted[field]
    blocks: List[dict] = [_heading_block(heading)]
    if fmt == "bulleted_list":
        if not isinstance(value, (list, tuple)):
            raise ValueError(
                f"notion_brief_page: section field={field!r} has format='bulleted_list' "
                f"but its value is not a list (got {type(value).__name__})."
            )
        for item in value:
            blocks.append(_bulleted_list_item_block(str(item)))
    else:  # "paragraph" (default)
        blocks.append(_paragraph_block(_render_paragraph_value(value)))
    return blocks


def _default_sections(extracted: Dict[str, Any], skip_field: Optional[str], log=None) -> List[dict]:
    """Build one section per remaining key in `extracted` when `sections` is omitted.

    Lists render as bulleted_list, everything else as paragraph. The upstream
    extraction schema isn't rigid, so this logs which fields it found.
    """
    blocks: List[dict] = []
    found = []
    for key, value in extracted.items():
        if skip_field and key == skip_field:
            continue
        found.append(key)
        heading = key.replace("_", " ").title()
        fmt = "bulleted_list" if isinstance(value, (list, tuple)) else "paragraph"
        blocks.extend(_section_blocks(heading, key, fmt, extracted))
    if log is not None:
        log.info(f"notion_brief_page: no `sections` configured; built default sections from extracted fields: {found}")
    return blocks


def _markdown_body_blocks(markdown: str) -> List[dict]:
    """Crude markdown-to-blocks: split on blank lines into separate paragraph blocks.

    This is NOT a markdown parser -- headings/lists/links inside the text are left
    as literal characters in a paragraph's rich_text. It only splits on `\\n\\n`.
    """
    blocks: List[dict] = []
    for chunk in markdown.split("\n\n"):
        chunk = chunk.strip()
        if chunk:
            blocks.append(_paragraph_block(chunk))
    return blocks


class NotionBriefPageComponent(dg.Component, dg.Model, dg.Resolvable):
    """Create a brand-new, freeform, multi-section Notion page from an LLM-extraction dict.

    Every materialization creates a NEW page under `parent_page_id` -- this is NOT an
    update-in-place pattern (see `notion_page_sync` for that) and NOT a flat database
    row upsert (see `notion_database_upsert` for that).

    Example:
        ```yaml
        type: dagster_community_components.NotionBriefPageComponent
        attributes:
          asset_name: prospect_brief_page
          upstream_asset_key: prospect_extract
          parent_page_id: "abc123def456"
          resource_key: notion_resource
          title_template: "Brief: {company_name}"
          sections:
            - heading: Summary
              field: summary
              format: paragraph
            - heading: Key Risks
              field: risks
              format: bulleted_list
          icon_emoji: "📄"
        ```
    """

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(
        description="Upstream Dagster asset producing the LLM-extraction dict (single upstream only)."
    )
    extracted_field: str = Field(
        default="extracted",
        description=(
            "Key of the upstream dict holding the structured fields dict. Matches "
            "agentic_pipeline's `extract` op output shape: {text, extracted, model, ...}."
        ),
    )
    resource_key: str = Field(
        default="notion_resource",
        description="Resource key registered by NotionResourceComponent.",
    )
    parent_page_id: str = Field(
        description="Notion page ID the new page is created under (UUID with or without dashes). Standalone-page target only -- no database/property-schema support."
    )
    title_template: str = Field(
        description=(
            "Template for the new page's title, substituted against the extracted dict's "
            "fields via plain str.replace('{field}', value) -- not .format -- so unrelated "
            "literal braces survive unresolved. Example: 'Brief: {company_name}'."
        )
    )
    sections: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Explicit section list, each {heading: str, field: str, format: 'paragraph'|'bulleted_list'}. "
            "`field` names a key in the extracted dict. paragraph renders the value as one paragraph "
            "block under a heading_2 (lists are newline-joined); bulleted_list requires a list value and "
            "renders one bulleted_list_item block per element. Omit/empty to auto-build sections from "
            "whichever keys are present in the extracted dict."
        ),
    )
    markdown_body_field: Optional[str] = Field(
        default="markdown_body",
        description=(
            "Key in the extracted dict holding free-form markdown to append as a final section, if "
            "present. Rendered via a crude paragraph-per-blank-line split -- not full markdown parsing. "
            "Set to null to disable."
        ),
    )
    icon_emoji: Optional[str] = Field(
        default=None,
        description="Emoji to set as the new page's icon, e.g. '📄'. Passed as icon={type: emoji, emoji: ...}.",
    )
    receipts: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Optional provenance recording: {resource_key: str, caller_id: str|null, policy_version: str|null}. "
            "When set, records a context_receipt_store retrieval receipt after page creation succeeds, and "
            "surfaces the resulting receipt_id in output metadata."
        ),
    )

    description: Optional[str] = Field(default=None, description="Asset description.")
    group_name: Optional[str] = Field(default="notion", description="Dagster asset group name.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'notion').")

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned. Match the asset it reads.",
    )
    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description="Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only.",
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description="Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (default) excludes the current, still-in-progress window; 1 includes it.",
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC).",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' materializes an "
            "entire backfill range in one run (the partition-bridge handling above produces one "
            "row group per partition in the range). 'multi_run' launches one run per partition. "
            "Leave unset for Dagster's default. Ignored when partition_type is not set."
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds"), csv=(), tags=("tags",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Notion Brief Page', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        if not self.parent_page_id or not str(self.parent_page_id).strip():
            raise ValueError("NotionBriefPageComponent: parent_page_id must be a non-empty string.")

        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("notion")

        required_rks = {self.resource_key}
        receipts_resource_key = None
        if self.receipts:
            receipts_resource_key = self.receipts.get("resource_key")
            if not receipts_resource_key:
                raise ValueError("NotionBriefPageComponent: receipts.resource_key is required when receipts is set.")
            required_rks.add(receipts_resource_key)

        def _build_children(extracted: Dict[str, Any], log=None) -> List[dict]:
            children: List[dict] = []
            if _self.sections:
                for spec in _self.sections:
                    heading = spec.get("heading") or spec.get("field")
                    field = spec.get("field")
                    fmt = spec.get("format", "paragraph")
                    if not field:
                        raise ValueError(f"notion_brief_page: section spec missing 'field': {spec!r}")
                    children.extend(_section_blocks(heading, field, fmt, extracted))
            else:
                children.extend(_default_sections(extracted, _self.markdown_body_field, log=log))

            if _self.markdown_body_field and _self.markdown_body_field in extracted:
                md = extracted[_self.markdown_body_field]
                if md:
                    children.append(_heading_block(_self.markdown_body_field.replace("_", " ").title()))
                    children.extend(_markdown_body_blocks(str(md)))

            return children

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule,
            cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset,
            timezone=self.partition_timezone,
        )

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(_self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.upstream_asset_key))},
            required_resource_keys=required_rks,
            group_name=_self.group_name,
            kinds=kinds,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            owners=_self.owners,
            tags=_self.tags,
            description=_self.description or (
                f"Create a new Notion page under {_self.parent_page_id} from an LLM-extraction dict."
            ),
        )
        def _asset(context: dg.AssetExecutionContext, upstream):
            if not isinstance(upstream, dict) or _self.extracted_field not in upstream:
                available = list(upstream.keys()) if isinstance(upstream, dict) else type(upstream).__name__
                raise KeyError(
                    f"notion_brief_page: upstream asset value is missing extracted_field={_self.extracted_field!r}. "
                    f"Available: {available}. Expected the upstream to be a dict (e.g. agentic_pipeline's `extract` "
                    "op output: {text, extracted, model, ...}) containing this key."
                )
            extracted = upstream[_self.extracted_field]
            if not isinstance(extracted, dict):
                raise ValueError(
                    f"notion_brief_page: upstream[{_self.extracted_field!r}] must be a dict of structured "
                    f"fields, got {type(extracted).__name__}."
                )

            title = _substitute(_self.title_template, extracted)
            children = _build_children(extracted, log=context.log)

            notion = getattr(context.resources, _self.resource_key)
            icon = {"type": "emoji", "emoji": _self.icon_emoji} if _self.icon_emoji else None

            page = notion.create_page(
                parent={"page_id": _self.parent_page_id},
                properties={"title": {"title": [{"type": "text", "text": {"content": title}}]}},
                children=children,
                icon=icon,
            )
            context.log.info(f"notion_brief_page: created page {page.get('id')} ({len(children)} blocks).")

            receipt_id = None
            if _self.receipts:
                store = getattr(context.resources, receipts_resource_key)
                receipt_id = store.record_retrieval(
                    context_name=f"prospect_recon:{_self.asset_name}",
                    items=[
                        {
                            "item_id": f"notion_page:{page['id']}",
                            "source_asset_key": _self.upstream_asset_key,
                            "rank": 1,
                            "selection": "ranked",
                        }
                    ],
                    caller_id=_self.receipts.get("caller_id"),
                    policy_version=_self.receipts.get("policy_version"),
                    dagster_asset_key=_self.asset_name,
                    dagster_run_id=context.run_id,
                )

            metadata = {
                "notion_page_id": dg.MetadataValue.text(page["id"]),
                "notion_page_url": dg.MetadataValue.url(page.get("url", "")),
                "blocks_written": dg.MetadataValue.int(len(children)),
            }
            if receipt_id is not None:
                metadata["receipt_id"] = dg.MetadataValue.text(receipt_id)

            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_asset])


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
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
# END scaffold partitions-def builder
