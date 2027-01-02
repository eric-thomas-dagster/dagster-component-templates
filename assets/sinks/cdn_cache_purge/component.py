"""CDN Cache Purge Component.

Clears the copies a CDN keeps of your pages and files, once the new ones are out. Works with Fastly, Akamai, Amazon CloudFront
and Cloudflare. Clears single addresses, tags, prefixes or everything, or just the pages for the rows of a table that changed.

APIs:
  https://www.fastly.com/documentation/reference/api/purging/
  https://techdocs.akamai.com/purge-cache/reference/api
  https://docs.aws.amazon.com/cloudfront/latest/APIReference/API_CreateInvalidation.html
  https://developers.cloudflare.com/cache/how-to/purge-cache/
"""
import base64
import hashlib
import hmac
import json
import os
import re
import time
import uuid
from typing import Any, Dict, List, Optional, Union
from urllib.parse import quote

import dagster as dg
from pydantic import Field, model_validator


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


def _build_partitions_def(partition_type, partition_start, partition_values, dynamic_partition_name, cron_schedule, cron_fmt, end_offset=0, timezone=None):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition, MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition, StaticPartitionsDefinition, DynamicPartitionsDefinition,
        TimeWindowPartitionsDefinition,
    )

    if not partition_type:
        return None
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires partition_cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if isinstance(partition_values, (list, tuple)):
            values = [str(v).strip() for v in partition_values if str(v).strip()]
        else:
            values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
        if not values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


_PROVIDERS = {  # what each one can clear besides single addresses and tags
    "fastly": {"everything"},
    "akamai": {"cp_codes"},
    "cloudfront": {"prefixes", "everything"},
    "cloudflare": {"prefixes", "hosts", "everything"},
}
_AKAMAI_BYTES = 45_000  # Akamai takes 50 KB per request; this leaves some room


class _EdgeGrid:
    """Signs a request the way Akamai's API asks (EG1-HMAC-SHA256), with the login from an .edgerc file's text."""

    def __init__(self, text):
        login = {}
        for line in text.replace("\\n", "\n").splitlines():
            name, equals, value = line.partition("=")
            if equals and not line.lstrip().startswith(("#", ";", "[")):
                login.setdefault(name.strip(), value.strip())
        missing = [k for k in ("host", "client_token", "client_secret", "access_token") if not login.get(k)]
        if missing:
            raise ValueError(f"The Akamai login has no {', '.join(missing)}. Its env var should hold the text of an .edgerc file: host, client_token, client_secret and access_token, one per line.")
        self.host = re.sub(r"^https?://", "", login["host"]).strip("/")
        self._client, self._secret, self._access = login["client_token"], login["client_secret"], login["access_token"]

    def header(self, method, path, body: bytes, timestamp=None, nonce=None) -> str:
        def sign(key: str, message: str) -> str:
            return base64.b64encode(hmac.new(key.encode("utf-8"), message.encode("utf-8"), hashlib.sha256).digest()).decode("ascii")

        timestamp = timestamp or time.strftime("%Y%m%dT%H:%M:%S+0000", time.gmtime())
        start = f"EG1-HMAC-SHA256 client_token={self._client};access_token={self._access};timestamp={timestamp};nonce={nonce or uuid.uuid4()};"
        content = base64.b64encode(hashlib.sha256(body).digest()).decode("ascii") if method == "POST" and body else ""
        return f"{start}signature={sign(sign(self._secret, timestamp), chr(9).join([method, 'https', self.host, path, '', content, start]))}"


def _groups(items, most):
    return [items[i:i + most] for i in range(0, len(items), most)]


class CdnCachePurgeComponent(dg.Component, dg.Model, dg.Resolvable):
    """Clear a CDN's stored copies once new pages, files or data are out. Works with Fastly, Akamai, CloudFront and Cloudflare.

    Example:
        ```yaml
        type: dagster_community_components.CdnCachePurgeComponent
        attributes:
          asset_name: site_cache_cleared
          provider: fastly
          service_id: "{{ env.FASTLY_SERVICE_ID }}"
          api_token_env_var: FASTLY_API_TOKEN
          deps: [product_pages]
          tags: [products]
        ```

    With job_name instead of asset_name it's a job, to start by hand or on a schedule.
    """

    asset_name: Optional[str] = Field(default=None, description="Asset key, with / between its parts. Makes this an asset, which can run right after whatever puts out the new pages. Set this or job_name.")
    job_name: Optional[str] = Field(default=None, description="Makes this a job instead of an asset, to start by hand or on a schedule. deps, upstream_asset_key and partitions are only for an asset.")
    schedule: Optional[str] = Field(default=None, description="With job_name: when to run, as a cron expression such as '0 5 * * *'. Empty is only when started.")
    default_status: str = Field(default="STOPPED", description="With schedule: STOPPED (turn it on in Dagster) or RUNNING.")
    job_tags: Optional[Dict[str, str]] = Field(default=None, description="With job_name: Dagster tags for the job.")
    provider: str = Field(description="The CDN: 'fastly', 'akamai', 'cloudfront' or 'cloudflare'.")
    service_id: Optional[str] = Field(default=None, description="Which site or service to clear: the Fastly service ID, CloudFront distribution ID or Cloudflare zone ID. Akamai doesn't need one, and Fastly doesn't for urls alone.")
    api_token_env_var: Optional[str] = Field(
        default=None, json_schema_extra={"ui:widget": "env_var"},
        description="Env var with the Fastly or Cloudflare API token. For Akamai, the text of an .edgerc file: host, client_token, client_secret and access_token, one per line.",
    )
    aws_access_key_id_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"}, description="CloudFront: env var with an AWS access key ID. Empty uses the machine's own AWS login.")
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"}, description="CloudFront: env var with the AWS secret access key.")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a CDN login in this project (a service_login_resource component). It fills in whichever of these are left empty: service_id, api_token_env_var, aws_access_key_id_env_var, aws_secret_access_key_env_var.")

    urls: Optional[List[str]] = Field(default=None, description="Full addresses to clear, such as https://www.acme.com/prices.json. {partition_key} is filled in.")
    tags: Optional[List[str]] = Field(default=None, description="Clear every page your site marked with one of these tags (Fastly calls them surrogate keys). {partition_key} is filled in.")
    prefixes: Optional[List[str]] = Field(default=None, description="CloudFront and Cloudflare: clear everything whose address starts with this, such as www.acme.com/blog/. {partition_key} is filled in.")
    hosts: Optional[List[str]] = Field(default=None, description="Cloudflare: clear everything on these host names.")
    cp_codes: Optional[List[int]] = Field(default=None, description="Akamai: clear everything under these CP codes (content provider codes).")
    everything: bool = Field(default=False, description="Clear the whole service, distribution or zone. Not on Akamai: use cp_codes. Your own servers get all the traffic until the CDN has filled up again.")

    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None, description="Asset that gives a table of what changed. Used with url_template or tag_template, to clear only those pages.")
    url_template: Optional[str] = Field(default=None, description="Address to clear for each row of the table, with column names in braces, such as https://www.acme.com/products/{product_id}.")
    tag_template: Optional[str] = Field(default=None, description="Tag to clear for each row of the table, with column names in braces, such as product-{product_id}.")
    max_items: int = Field(default=5000, description="Stop when there is more than this to clear, before clearing anything. It's then better to use a tag or a prefix.")

    method: str = Field(default="usual", description="'remove' drops the stored copy. 'mark_stale' keeps it, and has the CDN ask your server whether it changed; visitors may briefly see the old copy. 'usual' is remove, or mark_stale on Akamai, as Akamai advises. CloudFront only has remove.")
    environment: str = Field(default="production", description="Fastly and Akamai: 'production' or 'staging'.")
    wait: bool = Field(default=True, description="Wait until the CDN is done: CloudFront says when, Akamai gives an estimate. Fastly and Cloudflare are done right away.")
    wait_timeout_minutes: float = Field(default=20, description="Longest to wait for CloudFront.")
    check_urls: Optional[List[str]] = Field(default=None, description="Pages to open afterwards, as a check that they still load. This also fills the CDN with the new copy.")
    demo_mode: bool = Field(default=False, description="Work out what would be cleared, and call nothing.")

    group_name: Optional[str] = Field(default="cdn", description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Asset keys to run after: whatever puts out the new pages, files or data.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: email addresses or team:names.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Empty gives the CDN's name.")
    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'|'weekly'|'monthly'|'hourly'|'cron'|'static'|'dynamic', or None for unpartitioned.")
    partition_start: Optional[str] = Field(default=None, description="ISO start date for time-based partition types (e.g. '2024-01-01').")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for partition_type='static'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")
    partition_end_offset: int = Field(default=0, description="Passed through to the underlying time-based partitions definition. 0 (default) excludes the current, still-in-progress window; 1 includes it.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying time-based partitions definition (defaults to UTC).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds", "deps", "urls", "tags", "prefixes", "hosts", "check_urls"), csv=(), tags=("asset_tags", "job_tags"))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Clear a CDN's Cache", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"service_id": "account", "api_token_env_var": "secret_env_var", "aws_access_key_id_env_var": "client_id_env_var", "aws_secret_access_key_env_var": "secret_env_var"}, service="CDN")
        self._refuse_what_cannot_work()
        if self.job_name:
            return self._job()
        partitions = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_cron_schedule, self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        key = dg.AssetKey.from_user_string(self.asset_name)
        check = dg.AssetCheckSpec("pages_load", asset=key, description="The pages in check_urls still load after the cache was cleared.")
        upstream = {"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))} if self.upstream_asset_key else {}

        @dg.asset(
            key=key, ins=upstream, deps=[dg.AssetKey.from_user_string(d) for d in self.deps or []], check_specs=[check] if self.check_urls else [],
            group_name=self.group_name, description=self.description or f"Stored copies cleared from {self.provider}.", owners=self.owners, tags=self.asset_tags, kinds=set(self.kinds or [self.provider]), partitions_def=partitions,
        )
        def _clear(context: dg.AssetExecutionContext, **inputs) -> dg.MaterializeResult:
            metadata = self._clear_copies(context, inputs.get("upstream"), context.partition_key if context.has_partition_key else None)
            results = [self._open_pages()] if self.check_urls else []
            return dg.MaterializeResult(metadata=metadata, check_results=results)

        return dg.Definitions(assets=[_clear])

    def _job(self) -> dg.Definitions:
        about = self.description or f"Clears stored copies from {self.provider}."

        @dg.op(name=f"{self.job_name}_op", description=about)
        def _clear(context: dg.OpExecutionContext) -> None:
            metadata = self._clear_copies(context)
            if self.check_urls:
                pages = self._open_pages()
                metadata.update({f"cdn/{what}": value for what, value in pages.metadata.items()})
                if not pages.passed:  # a job has no asset check to show this on
                    raise dg.Failure("The cache was cleared, but not every page in check_urls loads.", metadata=metadata)
            context.add_output_metadata(metadata)

        @dg.job(name=self.job_name, description=about, tags=self.job_tags)
        def _the_job():
            _clear()

        status = dg.DefaultScheduleStatus[self.default_status.upper()]
        schedules = [dg.ScheduleDefinition(name=f"{self.job_name}_schedule", cron_schedule=self.schedule, job=_the_job, default_status=status)] if self.schedule else []
        return dg.Definitions(jobs=[_the_job], schedules=schedules)

    def _clear_copies(self, context, frame=None, partition=None) -> Dict[str, Any]:
        """Clears what the settings ask for, and says what that was."""
        wanted = self._wanted(frame, partition)
        count = sum(len(v) for v in wanted.values())
        if count > self.max_items:
            raise dg.Failure(f"There are {count} things to clear, more than max_items ({self.max_items}). Nothing was cleared.")
        shown = {what: ", ".join(map(str, items[:20])) + (f" and {len(items) - 20} more" if len(items) > 20 else "") for what, items in wanted.items() if items}
        metadata = {"cdn/provider": self.provider, "cdn/cleared": count, **{f"cdn/{what}": text for what, text in shown.items()}}
        if not count:
            context.log.info("Nothing changed, so there is nothing to clear.")
        elif self.demo_mode:
            context.log.info(f"Demo mode: would clear {shown}")
        else:
            ids = getattr(self, f"_{self.provider}")(wanted, context)
            metadata["cdn/requests"] = len(ids)
            metadata["cdn/request_ids"] = ", ".join(i for i in ids[:20] if i)
        return metadata

    def _mark_stale(self) -> bool:
        return self.method == "mark_stale" or (self.method == "usual" and self.provider == "akamai")

    def _refuse_what_cannot_work(self):
        """Problems with the settings, found while loading and not halfway through a run."""
        if bool(self.asset_name) == bool(self.job_name):
            raise ValueError("Set asset_name to make this an asset, or job_name to make it a job, not both.")
        if self.job_name and (self.deps or self.upstream_asset_key or self.partition_type):
            raise ValueError("A job can't use deps, upstream_asset_key or partition_type. Set asset_name instead of job_name for those.")
        if self.asset_name and (self.schedule or self.job_tags):
            raise ValueError("schedule and job_tags go with job_name. To run the asset on a schedule, use asset_job.")
        if self.default_status.upper() not in ("STOPPED", "RUNNING"):
            raise ValueError("default_status is STOPPED or RUNNING.")
        if self.provider not in _PROVIDERS:
            raise ValueError(f"provider is one of {', '.join(_PROVIDERS)}, not {self.provider!r}.")
        if self.method not in ("usual", "remove", "mark_stale") or self.environment not in ("production", "staging"):
            raise ValueError("method is 'usual', 'remove' or 'mark_stale', and environment is 'production' or 'staging'.")
        for what in ("prefixes", "hosts", "cp_codes", "everything"):
            if getattr(self, what) and what not in _PROVIDERS[self.provider]:
                raise ValueError(f"{self.provider} can't clear by {what}. It can by urls, tags, {', '.join(sorted(_PROVIDERS[self.provider]))}.")
        templates = self.url_template or self.tag_template
        if bool(templates) != bool(self.upstream_asset_key):
            raise ValueError("upstream_asset_key goes together with url_template or tag_template.")
        some = self.urls or self.tags or self.prefixes or self.hosts or self.cp_codes or templates
        if bool(some) == self.everything:
            raise ValueError("Say what to clear (urls, tags, prefixes, hosts, cp_codes or a template), or set everything, not both.")
        if self.method == "mark_stale" and (self.provider == "cloudfront" or (self.provider == "fastly" and self.everything)):
            raise ValueError("CloudFront can't mark copies as stale, and Fastly can't for everything at once. Use method: remove.")
        if self.environment == "staging" and (self.provider not in ("fastly", "akamai") or (self.provider == "fastly" and (self.urls or self.url_template))):
            raise ValueError("Only Akamai and Fastly can clear staging, and Fastly's API only by tags or everything.")
        if not self.service_id and self.provider != "akamai" and (self.provider != "fastly" or self.tags or self.tag_template or self.everything):
            raise ValueError(f"Set service_id, or resource_key to a login that has it (as account): {self.provider} needs to know which site to clear.")
        if self.provider != "cloudfront" and not self.api_token_env_var and not self.demo_mode:
            raise ValueError("Set api_token_env_var, or resource_key to a login that has it.")
        for address in [*(self.urls or []), *(self.check_urls or []), *([self.url_template] if self.url_template else [])]:
            if not re.match(r"https?://[^/]+", address):
                raise ValueError(f"{address!r} should be a full address, starting with https://.")

    def _wanted(self, frame, partition) -> Dict[str, List[Any]]:
        def fill(items):
            if partition is None and any("{partition_key}" in i for i in items or []):
                raise dg.Failure("The settings use {partition_key}, but this run has no partition. Set partition_type.")
            return [i.replace("{partition_key}", str(partition)) for i in items or []]

        wanted = {"urls": fill(self.urls), "tags": fill(self.tags), "prefixes": fill(self.prefixes), "hosts": list(self.hosts or []), "cp_codes": list(self.cp_codes or []), "everything": ["yes"] if self.everything else []}
        for what, template in (("urls", self.url_template), ("tags", self.tag_template)):
            if template:
                wanted[what] += self._from_rows(frame, fill([template])[0], quoted=what == "urls")
        wanted["prefixes"] = [re.sub(r"^https?://", "", p) for p in wanted["prefixes"]]
        return {what: list(dict.fromkeys(items)) for what, items in wanted.items()}

    @staticmethod
    def _from_rows(frame, template, quoted):
        columns = list(dict.fromkeys(re.findall(r"\{([^{}]+)\}", template)))
        missing = [c for c in columns if c not in frame.columns]
        if missing or not columns:
            raise dg.Failure(f"The template {template!r} needs column names in braces that the table has. Not there: {', '.join(missing) or 'any'}. The table has: {', '.join(map(str, frame.columns))}.")
        out = []
        for row in frame[columns].dropna().drop_duplicates().itertuples(index=False, name=None):
            text = template
            for column, value in zip(columns, row):
                value = str(int(value)) if isinstance(value, float) and value.is_integer() else str(value)
                text = text.replace(f"{{{column}}}", quote(value, safe="/") if quoted else value)
            out.append(text)
        return out

    def _token(self) -> str:
        value = os.environ.get(self.api_token_env_var or "")
        if not value:
            raise dg.Failure(f"The env var {self.api_token_env_var} isn't set.")
        return value.strip()

    def _post(self, url, body=None, headers=None, sign=None):
        """Clearing twice does no harm, so this tries again when the CDN is busy or can't be reached."""
        import requests

        data = b"" if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers = {"Accept": "application/json", **({"Content-Type": "application/json"} if body is not None else {}), **(headers or {})}
        for attempt in range(6):
            last, pause = attempt == 5, 2.0 ** attempt
            try:
                response = requests.post(url, data=data, headers={**headers, **({"Authorization": sign(data)} if sign else {})}, timeout=60)
            except (requests.ConnectionError, requests.Timeout) as e:
                if last:
                    raise dg.Failure(f"{self.provider} can't be reached: {type(e).__name__}") from None
                time.sleep(pause)
                continue
            if (response.status_code == 429 or response.status_code >= 500) and not last:
                after = response.headers.get("Retry-After", "")
                time.sleep(min(float(after), 120) if after.isdigit() else pause)
                continue
            try:
                answer = response.json()
            except ValueError:
                answer = {}
            if response.status_code >= 300 or (isinstance(answer, dict) and answer.get("success") is False):
                raise dg.Failure(f"{self.provider} answered {response.status_code}: {(response.text or '')[:500]}")
            return answer
        return {}

    def _fastly(self, wanted, context) -> List[str]:
        headers = {"Fastly-Key": self._token(), **({"Fastly-Soft-Purge": "1"} if self._mark_stale() else {}), **({"Fastly-Purge-Environment": "staging"} if self.environment == "staging" else {})}
        api, ids = "https://api.fastly.com", []
        if wanted["everything"]:
            self._post(f"{api}/service/{self.service_id}/purge_all", headers=headers)
            ids.append("")
        for tags in _groups(wanted["tags"], 256):
            ids.append(", ".join(map(str, self._post(f"{api}/service/{self.service_id}/purge", {"surrogate_keys": tags}, headers).values())))
        for url in wanted["urls"]:
            ids.append(str(self._post(f"{api}/purge/{re.sub('^https?://', '', url)}", headers=headers).get("id", "")))
        return ids

    def _cloudflare(self, wanted, context) -> List[str]:
        url = f"https://api.cloudflare.com/client/v4/zones/{self.service_id}/{'invalidate_cache' if self._mark_stale() else 'purge_cache'}"
        bodies = [{"purge_everything": True}] if wanted["everything"] else [{field: group} for what, field in (("urls", "files"), ("tags", "tags"), ("prefixes", "prefixes"), ("hosts", "hosts")) for group in _groups(wanted[what], 100)]
        return [str((self._post(url, body, {"Authorization": f"Bearer {self._token()}"}).get("result") or {}).get("id", "")) for body in bodies]

    def _akamai(self, wanted, context) -> List[str]:
        login, ids, longest = _EdgeGrid(self._token()), [], 0
        for what, kind, most in (("urls", "url", 10_000), ("tags", "tag", 5_000), ("cp_codes", "cpcode", 300)):
            groups, size = [[]], 0
            for item in wanted[what]:
                length = len(json.dumps(item, ensure_ascii=False).encode("utf-8")) + 2
                if groups[-1] and (size + length > _AKAMAI_BYTES or len(groups[-1]) >= most):
                    groups.append([])
                    size = 0
                groups[-1].append(item)
                size += length
            for group in filter(None, groups):
                path = f"/ccu/v3/{'invalidate' if self._mark_stale() else 'delete'}/{kind}/{self.environment}"
                answer = self._post(f"https://{login.host}{path}", {"objects": group}, sign=lambda data, path=path: login.header("POST", path, data))
                ids.append(str(answer.get("purgeId", "")))
                longest = max(longest, answer.get("estimatedSeconds") or 0)
        if self.wait and longest:
            context.log.info(f"Akamai expects to be done in {longest} seconds.")
            time.sleep(min(longest, 600))
        return ids

    def _cloudfront(self, wanted, context) -> List[str]:
        import boto3
        from botocore.config import Config

        keys = {}
        if self.aws_access_key_id_env_var and self.aws_secret_access_key_env_var:
            keys = {"aws_access_key_id": os.environ.get(self.aws_access_key_id_env_var), "aws_secret_access_key": os.environ.get(self.aws_secret_access_key_env_var)}
            if not all(keys.values()):
                raise dg.Failure(f"The env vars {self.aws_access_key_id_env_var} and {self.aws_secret_access_key_env_var} aren't both set.")
        client = boto3.client("cloudfront", region_name="us-east-1", config=Config(retries={"mode": "adaptive", "max_attempts": 10}), **keys)
        plain = [self._path(u) for u in wanted["urls"]] + [f"#{t}" for t in wanted["tags"]]
        wide = ["/*"] if wanted["everything"] else [self._path(f"https://{p}").rstrip("*") + "*" for p in wanted["prefixes"]]
        ids = []
        for number, paths in enumerate([*_groups(list(dict.fromkeys(plain)), 150), *([w] for w in dict.fromkeys(wide))]):
            if number:
                time.sleep(1)  # AWS takes 150 paths, or one that ends in *, per second
            made = client.create_invalidation(DistributionId=self.service_id, InvalidationBatch={"Paths": {"Quantity": len(paths), "Items": paths}, "CallerReference": f"dagster-{context.run_id}-{uuid.uuid4().hex}"})
            ids.append(made["Invalidation"]["Id"])
        if self.wait:
            deadline = time.monotonic() + self.wait_timeout_minutes * 60
            for i in ids:
                while client.get_invalidation(DistributionId=self.service_id, Id=i)["Invalidation"]["Status"] != "Completed":
                    if time.monotonic() > deadline:
                        raise dg.Failure(f"CloudFront took the request, but wasn't done after {self.wait_timeout_minutes:g} minutes (invalidation {i}).")
                    time.sleep(10)
        return ids

    @staticmethod
    def _path(url) -> str:
        """The part after the host name, which is what CloudFront goes by, with special characters written as % codes."""
        path = re.sub(r"^https?://[^/?]*", "", url).split("#")[0]
        return quote(path if path.startswith("/") else f"/{path}", safe="/?&=%*:@!$'()+,;.-_")

    def _open_pages(self) -> dg.AssetCheckResult:
        import requests

        problems, seen = [], {}
        for url in [] if self.demo_mode else self.check_urls:
            try:
                response = requests.get(url, timeout=30)
            except requests.RequestException as e:
                problems.append(f"{url}: {type(e).__name__}")
                continue
            how = next((f"{h}: {response.headers[h]}" for h in ("CF-Cache-Status", "X-Cache") if h in response.headers), "")
            seen[url] = f"{response.status_code} {how}".strip()
            if response.status_code >= 400:
                problems.append(f"{url}: {response.status_code}")
        return dg.AssetCheckResult(check_name="pages_load", passed=not problems, metadata={"pages": seen, **({"problems": "; ".join(problems)} if problems else {})})
