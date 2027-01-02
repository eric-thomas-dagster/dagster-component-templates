"""DataFrame to Basin Stream Component.

Sends a table's rows as events to a Cloudflare Basin stream, from where a pipeline shapes them and writes them to an
Iceberg table or files in R2.

Basin accepts an event that doesn't match the stream's schema and then leaves it out without an error. So this reads the
schema first, turns every value into the type it asks for, and stops (or sets the row aside) before anything is lost.

API: https://developers.cloudflare.com/basin-pipelines/streams/writing-to-streams/
"""
import base64
import json
import os
import time
from typing import Any, Dict, List, Optional, Union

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


# BEGIN Basin helper (inlined per component; keep copies identical, see tests/test_basin_helper.py)
class _NoBasinLogin(ValueError):
    """No token to use."""


class _BasinError(RuntimeError):
    """Cloudflare refused a call. `code` is Cloudflare's own number for the reason."""

    def __init__(self, message, code=None, status=None):
        super().__init__(message)
        self.code, self.status = code, status


class _Basin:
    """Calls to Cloudflare Basin: the catalog, pipelines, metrics and SQL."""

    API = "https://api.cloudflare.com/client/v4"
    SQL = "https://api.sql.cloudflarestorage.com/api/v1"

    def __init__(self, component):
        import requests

        self.token = os.environ.get(component.api_token_env_var) if component.api_token_env_var else None
        if not self.token:
            raise _NoBasinLogin(f"{component.api_token_env_var} isn't set." if component.api_token_env_var else "Set api_token_env_var, or resource_key to a Cloudflare login that has it.")
        self.account = component.account_id
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {self.token}"

    def request(self, method, url, attempts=5, **kwargs):
        """The `result` of a call. Tries again when Cloudflare is busy."""
        kwargs.setdefault("timeout", 180)
        for attempt in range(attempts):
            response = self.session.request(method, url, **kwargs)
            try:
                body = response.json()
            except ValueError:
                body = {}
            errors = (body.get("errors") if isinstance(body, dict) else None) or []
            code = errors[0].get("code") if errors else None
            if response.status_code < 300 and body.get("success", True) and not errors:
                return body.get("result", body)
            # 80001 is Basin SQL asking to try again; 409 and 42901 (a daily limit) won't change by waiting a moment.
            busy = code == 80001 or response.status_code in (502, 503, 504) or (response.status_code == 429 and code != 42901)
            if not busy or attempt == attempts - 1:
                why = "; ".join(f"{e.get('message')} ({e.get('code')})" for e in errors) or (response.text or "")[:300]
                raise _BasinError(f"{method} {url.split('?')[0]} answered {response.status_code}: {why}", code, response.status_code)
            try:
                wait = float(response.headers.get("Retry-After", ""))
            except ValueError:
                wait = 2.0 ** attempt
            time.sleep(min(wait, 60))

    def call(self, method, path, **kwargs):
        return self.request(method, f"{self.API}/accounts/{self.account}/{path}", **kwargs)

    def numbered(self, path, **params):
        """Everything in a list that comes in numbered pages."""
        out, page = [], 1
        while True:
            got = self.call("GET", path, params={**params, "page": page, "per_page": 50})
            out.extend(got)
            if len(got) < 50:
                return out
            page += 1

    def query(self, bucket, sql):
        """Run one Basin SQL query: {schema, rows, metrics}."""
        return self.request("POST", f"{self.SQL}/accounts/{self.account}/basin-sql/query/{bucket}", json={"warehouse": f"{self.account}_{bucket}", "query": sql}) or {}
# END Basin helper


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


_MOST_BYTES = 4_500_000  # Basin takes 5 MB per request; this leaves some room


class _DoesNotFit(ValueError):
    """A value the stream's schema has no place for."""


def _is_empty(value) -> bool:
    import pandas as pd

    return value is None or (not isinstance(value, (dict, list, tuple, set, bytes)) and not hasattr(value, "__len__") and bool(pd.isna(value)))


def _plain(value):
    """A value JSON can hold, for fields without a fixed type."""
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)) or type(value).__name__ == "ndarray":
        return [_plain(v) for v in value]
    if _is_empty(value):
        return None
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if hasattr(value, "item"):
        return value.item()
    return value if isinstance(value, (str, int, float, bool)) else str(value)


def _fit(value, field, millis=False):
    """The value as the schema's type. Raises _DoesNotFit when Basin would drop the event over it."""
    kind, name = str(field.get("type") or "json").lower(), field.get("name") or "item"
    if _is_empty(value):
        if field.get("required"):
            raise _DoesNotFit(f"{name} is empty, and the stream requires it")
        return None
    no = _DoesNotFit(f"{name} should be {kind}, not {str(value)[:50]!r}")
    if kind == "json":
        return _plain(value)
    if kind == "string":
        if isinstance(value, (dict, list, tuple)) or type(value).__name__ == "ndarray":
            return json.dumps(_plain(value))
        return value if isinstance(value, str) else str(_plain(value))
    if kind == "bool":
        if type(value).__name__ in ("bool", "bool_"):
            return bool(value)
        raise no
    if kind in ("int32", "int64"):
        try:
            whole = int(value)
            if type(value).__name__ in ("bool", "bool_") or whole != (value if not isinstance(value, str) else int(value)):
                raise no
        except (TypeError, ValueError, OverflowError):
            raise no from None
        if not -(2 ** (int(kind[3:]) - 1)) <= whole < 2 ** (int(kind[3:]) - 1):
            raise no
        return whole
    if kind in ("float32", "float64"):
        try:
            number = float(value)
        except (TypeError, ValueError):
            raise no from None
        if number in (float("inf"), float("-inf")):
            raise no
        return number
    if kind == "timestamp":
        import pandas as pd

        try:
            moment = pd.Timestamp(value)
        except (TypeError, ValueError):
            raise no from None
        moment = moment.tz_localize("UTC") if moment.tzinfo is None else moment.tz_convert("UTC")
        return moment.value // 1_000_000 if millis else moment.isoformat().replace("+00:00", "Z")
    if kind == "binary":
        if not isinstance(value, (bytes, bytearray)):
            raise no
        return base64.b64encode(bytes(value)).decode("ascii")
    if kind == "list":
        if isinstance(value, (str, dict)) or not hasattr(value, "__iter__"):
            raise no
        return [_fit(v, field.get("items") or {}, millis) for v in value]
    if kind == "struct":
        if not isinstance(value, dict):
            raise no
        return {f["name"]: _fit(value.get(f["name"]), f, millis) for f in field.get("fields") or []}
    return _plain(value)


class DataframeToBasinStreamComponent(dg.Component, dg.Model, dg.Resolvable):
    """Send a table's rows to a Cloudflare Basin stream, checked against the stream's schema first.

    Example:
        ```yaml
        type: dagster_community_components.DataframeToBasinStreamComponent
        attributes:
          asset_name: orders_sent_to_basin
          upstream_asset_key: orders
          stream: shop_events
          account_id: "{{ env.CLOUDFLARE_ACCOUNT_ID }}"
          api_token_env_var: CLOUDFLARE_API_TOKEN
        ```
    """

    asset_name: str = Field(description="Asset key, with / between its parts.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Asset that gives the table to send.")
    stream: str = Field(description="Name or id of the Basin stream.")
    account_id: Optional[str] = Field(default=None, description="Cloudflare account id.")
    api_token_env_var: Optional[str] = Field(
        default=None, json_schema_extra={"ui:widget": "env_var"},
        description="Env var with a Cloudflare API token that can read Basin Pipelines and, if the stream asks for a login, send to it.",
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a Cloudflare login in this project (a service_login_resource component). It fills in whichever of these are left empty: account_id, api_token_env_var.")
    on_bad_rows: str = Field(default="fail", description="What to do with rows that don't match the stream's schema: 'fail' sends nothing and stops, 'skip' sends the rest and reports how many were left out and why.")
    batch_rows: int = Field(default=5000, description="Most rows per request. Requests are also kept under Basin's 5 MB.")

    group_name: Optional[str] = Field(default="basin", description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Other asset keys to run after.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: email addresses or team:names.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Empty gives cloudflare and stream.")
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
        return coerce_field_shapes(data, lists=("owners", "kinds", "deps"), csv=(), tags=("asset_tags",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Send to a Basin Stream", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"account_id": "account", "api_token_env_var": "secret_env_var"}, required=["account_id"], service="Cloudflare")
        if self.on_bad_rows not in ("fail", "skip"):
            raise ValueError(f"on_bad_rows is 'fail' or 'skip', not {self.on_bad_rows!r}.")
        partitions = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_cron_schedule, self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name), ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))}, deps=[dg.AssetKey.from_user_string(d) for d in self.deps or []],
            group_name=self.group_name, description=self.description or f"Rows sent to the Basin stream {self.stream}.", owners=self.owners, tags=self.asset_tags, kinds=set(self.kinds or ["cloudflare", "stream"]), partitions_def=partitions,
        )
        def _send(context: dg.AssetExecutionContext, upstream) -> dg.MaterializeResult:
            basin = _Basin(self)
            stream = self._find(basin)
            http = stream.get("http") or {}
            if not http.get("enabled"):
                raise dg.Failure(f"The stream {stream['name']!r} doesn't take events over HTTP. Turn that on in its settings.")
            events, bad, extra = self._events(upstream, stream)
            reasons: Dict[str, int] = {}
            for why in bad:
                reasons[why] = reasons.get(why, 0) + 1
            if bad:
                shown = dict(sorted(reasons.items(), key=lambda r: -r[1])[:10])
                if self.on_bad_rows == "fail":
                    raise dg.Failure(f"{len(bad)} of {len(upstream)} rows don't match the stream's schema. Nothing was sent.", metadata={"reasons": shown})
                context.log.warning(f"Left out {len(bad)} rows that don't match the stream's schema: {shown}")
            if extra:
                context.log.warning(f"The stream has no place for these columns, so they aren't sent: {', '.join(extra)}")
            requests_made = sent = 0
            for body, count in self._batches(events):
                self._post(stream["endpoint"], body, basin.token if http.get("authentication") else None, sent)
                requests_made, sent = requests_made + 1, sent + count
            return dg.MaterializeResult(metadata={
                "dagster/row_count": sent, "basin/stream": stream["name"], "basin/requests": requests_made, "basin/rows_left_out": len(bad),
                **({"basin/columns_not_sent": ", ".join(extra)} if extra else {}), **({"basin/reasons": reasons} if reasons else {}),
            })

        return dg.Definitions(assets=[_send])

    def _find(self, basin) -> Dict[str, Any]:
        streams = basin.numbered("pipelines/v1/streams")
        for s in streams:
            if self.stream in (s["id"], s["name"]):
                return s
        raise dg.Failure(f"There is no Basin stream {self.stream!r}. Found: {', '.join(sorted(s['name'] for s in streams)) or 'none'}.")

    @staticmethod
    def _events(frame, stream):
        """(events as JSON text, why each bad row is bad, columns the stream has no place for)."""
        form = stream.get("format") or {}
        fields = [f for f in (stream.get("schema") or {}).get("fields") or [] if f.get("name")]
        names = [str(c) for c in frame.columns]
        rows = frame.itertuples(index=False, name=None)
        if form.get("unstructured") or not fields:  # this stream takes any JSON
            return [json.dumps({n: _plain(v) for n, v in zip(names, row)}, ensure_ascii=False) for row in rows], [], []
        millis = form.get("timestamp_format") == "unix_millis"
        events, bad = [], []
        for row in rows:
            values = dict(zip(names, row))
            try:
                event = {f["name"]: _fit(values.get(f["name"]), f, millis) for f in fields}
            except _DoesNotFit as e:
                bad.append(str(e))
                continue
            events.append(json.dumps({k: v for k, v in event.items() if v is not None}, ensure_ascii=False))
        return events, bad, sorted(set(names) - {f["name"] for f in fields})

    def _batches(self, events):
        """Request bodies, each a JSON array under the size limit."""
        batch, size = [], 2
        for event in events:
            length = len(event.encode("utf-8")) + 1
            if length > _MOST_BYTES:
                raise dg.Failure(f"One row is {length} bytes. Basin takes at most 5 MB per request.")
            if batch and (size + length > _MOST_BYTES or len(batch) >= self.batch_rows):
                yield f"[{','.join(batch)}]", len(batch)
                batch, size = [], 2
            batch.append(event)
            size += length
        if batch:
            yield f"[{','.join(batch)}]", len(batch)

    @staticmethod
    def _post(endpoint, body, token, sent):
        import requests

        headers = {"Content-Type": "application/json", **({"Authorization": f"Bearer {token}"} if token else {})}
        for attempt in range(5):
            response = requests.post(endpoint, data=body.encode("utf-8"), headers=headers, timeout=60)
            if response.status_code < 300:
                return
            # Only "too busy" means for sure that nothing was taken in. After other errors, sending again could store rows twice.
            if response.status_code != 429 or attempt == 4:
                break
            time.sleep(2.0 ** attempt)
        raise dg.Failure(f"Basin answered {response.status_code} after {sent} rows were sent: {(response.text or '')[:300]}")
