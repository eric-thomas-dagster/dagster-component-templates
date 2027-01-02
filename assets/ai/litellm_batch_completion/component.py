"""LiteLLM Batch Completion Component.

Process a DataFrame column row-by-row through any LLM using LiteLLM.
Supports routing, fallbacks, cost tracking, and parallel processing via threads.
"""
from typing import Any, Dict, List, Optional, Union
from typing import Literal  # noqa: E402,F401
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
from pydantic import ConfigDict, Field


# BEGIN reasoning-output normalization (inlined per component; keep copies identical — see tests/test_reasoning_output.py)
import json as _json_r  # noqa: E402
import re as _re_r  # noqa: E402
from typing import List, Optional, Tuple  # noqa: E402,F401

_THINK_BLOCK_R = _re_r.compile(r"<think>(.*?)</think>", _re_r.S | _re_r.I)
_TOOL_CALL_BLOCK_R = _re_r.compile(r"<tool_call>\s*(\{.*?\})\s*</tool_call>", _re_r.S)


def split_reasoning(content: Optional[str]) -> Tuple[str, Optional[str]]:
    """Split `<think>…</think>` reasoning out of model text -> (answer, reasoning).

    Reasoning models (Qwen3, DeepSeek-R1, ...) often inline their chain of thought. Left in, it breaks JSON parsing,
    classification and routing downstream. Handles a closed block, an UNCLOSED block (output truncated by max_tokens
    mid-thought: everything after `<think>` is reasoning and there is no answer yet), and a bare closing tag (some chat
    templates put the opening tag in the prompt). Returns (content, None) untouched when there is no reasoning."""
    content = content or ""
    if "think>" not in content.lower():
        return content, None
    parts = [m.strip() for m in _THINK_BLOCK_R.findall(content) if m.strip()]
    rest = _THINK_BLOCK_R.sub("", content)
    m = _re_r.search(r"<think>(.*)$", rest, _re_r.S | _re_r.I)
    if m:
        if m.group(1).strip():
            parts.append(m.group(1).strip())
        rest = rest[: m.start()]
    elif _re_r.search(r"</think>", rest, _re_r.I) and not parts:
        before, after = _re_r.split(r"</think>", rest, maxsplit=1, flags=_re_r.I)
        if before.strip():
            parts.append(before.strip())
        rest = after
    return rest.strip(), ("\n\n".join(parts) if parts else None)


def parse_text_tool_calls(content: Optional[str]) -> Tuple[str, List[dict]]:
    """Recover `<tool_call>{"name":…,"arguments":{…}}</tool_call>` that Qwen/Hermes-style models emit as plain text when the
    server did not parse it into structured tool_calls -> (remaining text, [{name, arguments(json str)}])."""
    content = content or ""
    calls: List[dict] = []
    for raw in _TOOL_CALL_BLOCK_R.findall(content):
        try:
            obj = _json_r.loads(raw)
        except _json_r.JSONDecodeError:
            continue
        name = obj.get("name")
        if not name:
            continue
        args = obj.get("arguments", obj.get("parameters", {}))
        calls.append({"name": name, "arguments": args if isinstance(args, str) else _json_r.dumps(args)})
    return (_TOOL_CALL_BLOCK_R.sub("", content).strip() if calls else content), calls


def ollama_chat_model(model: str, has_tools: bool) -> str:
    """LiteLLM's `ollama/` route is /api/generate (no tool support); `ollama_chat/` is /api/chat, which has it."""
    if has_tools and model.lower().startswith("ollama/"):
        return "ollama_chat/" + model.split("/", 1)[1]
    return model
# END reasoning-output normalization


# BEGIN llm usage metadata (inlined per component; keep copies identical -- see tests/test_llm_usage_metadata_drift.py)
import threading as _threading_u  # noqa: E402
from typing import Any as _AnyU, Dict as _DictU, Optional as _OptU, Tuple as _TupleU  # noqa: E402,F401


def _llm_usage_field(obj: _AnyU, *names: str) -> _AnyU:
    """First non-None of `names` read from a litellm object (attribute access) or a plain dict."""
    for n in names:
        v = obj.get(n) if isinstance(obj, dict) else getattr(obj, n, None)
        if v is not None:
            return v
    return None


def llm_response_usage(response: _AnyU) -> "_TupleU[_OptU[int], _OptU[int], _OptU[float]]":
    """(input_tokens, output_tokens, cost_usd) of one litellm completion response. Each part is None when it
    can't be read (no `usage` block, a provider/model litellm has no price for, ...). Never raises: usage and cost
    are observability, and must never fail the run that produced them."""
    in_tok = out_tok = cost = None
    try:
        usage = _llm_usage_field(response, "usage")
        if usage is not None:
            v = _llm_usage_field(usage, "prompt_tokens", "input_tokens")
            in_tok = int(v) if isinstance(v, (int, float)) else None
            v = _llm_usage_field(usage, "completion_tokens", "output_tokens")
            out_tok = int(v) if isinstance(v, (int, float)) else None
    except Exception:  # noqa: BLE001
        pass
    try:
        hidden = getattr(response, "_hidden_params", None)
        v = hidden.get("response_cost") if isinstance(hidden, dict) else None
        if not isinstance(v, (int, float)):
            import litellm as _litellm_u
            v = _litellm_u.completion_cost(completion_response=response)
        cost = float(v) if isinstance(v, (int, float)) else None
    except Exception:  # noqa: BLE001 -- unknown model price, mocked/partial response, litellm missing: omit cost
        cost = None
    return in_tok, out_tok, cost


class LlmUsageTally:
    """Thread-safe running total of one LLM step's calls, rendered as the standard `llm/*` materialization
    metadata: llm/model, llm/prompt_version (when set), llm/input_tokens, llm/output_tokens, llm/cost_usd,
    llm/calls_made (+ llm/cache_hits when the step has a cache). A token/cost key is omitted when no call reported
    it -- unless no call was made at all (everything cached / nothing to do), where 0 is the true spend."""

    def __init__(self, model: str, prompt_version: _OptU[str] = None):
        self.model, self.prompt_version = model, prompt_version
        self.calls_made = 0
        self.cache_hits = 0
        self._sums: _DictU[str, float] = {"input_tokens": 0, "output_tokens": 0, "cost_usd": 0.0}
        self._known: _DictU[str, bool] = {k: False for k in self._sums}
        self._lock = _threading_u.Lock()

    def add_response(self, response: _AnyU) -> None:
        in_tok, out_tok, cost = llm_response_usage(response)
        with self._lock:
            self.calls_made += 1
            for k, v in (("input_tokens", in_tok), ("output_tokens", out_tok), ("cost_usd", cost)):
                if v is not None:
                    self._sums[k] += v
                    self._known[k] = True

    def add_cache_hit(self) -> None:
        with self._lock:
            self.cache_hits += 1

    def as_dict(self, include_cache_hits: bool = False) -> _DictU[str, _AnyU]:
        """Plain-python `llm/*` values (JSON-serializable; safe to store in a ledger/result dict)."""
        with self._lock:
            out: _DictU[str, _AnyU] = {"llm/model": str(self.model)}
            if self.prompt_version:
                out["llm/prompt_version"] = str(self.prompt_version)
            for k in ("input_tokens", "output_tokens", "cost_usd"):
                if self._known[k] or self.calls_made == 0:
                    out[f"llm/{k}"] = float(self._sums[k]) if k == "cost_usd" else int(self._sums[k])
            out["llm/calls_made"] = int(self.calls_made)
            if include_cache_hits:
                out["llm/cache_hits"] = int(self.cache_hits)
            return out

    def metadata(self, include_cache_hits: bool = False) -> _DictU[str, _AnyU]:
        """`as_dict` rendered as Dagster MetadataValues, ready for add_output_metadata / AssetCheckResult."""
        return llm_usage_metadata_values(self.as_dict(include_cache_hits))


def llm_usage_metadata_values(usage: _OptU[_DictU[str, _AnyU]]) -> _DictU[str, _AnyU]:
    """Render a plain `llm/*` dict (from `LlmUsageTally.as_dict`) as Dagster MetadataValues."""
    from dagster import MetadataValue as _MV_u

    out: _DictU[str, _AnyU] = {}
    for k, v in (usage or {}).items():
        if v is None:
            continue
        if isinstance(v, bool) or isinstance(v, str):
            out[k] = _MV_u.text(str(v))
        elif isinstance(v, int):
            out[k] = _MV_u.int(v)
        elif isinstance(v, float):
            out[k] = _MV_u.float(v)
    return out
# END llm usage metadata


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value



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

    # Both shapes set: ambiguous. Pick one.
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


def _completion_cache_key(model: str, prompt_version: Optional[str], messages: List[Dict[str, Any]], gen_params: Dict[str, Any]) -> str:
    """sha256 over everything that determines a row's completion: model, prompt_version, the exact rendered
    messages (system + user) and the generation params. Any change -> a new key -> a fresh call."""
    import hashlib
    import json

    payload = json.dumps(
        {"model": model, "prompt_version": prompt_version, "messages": messages, "params": gen_params},
        sort_keys=True, default=str, ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class _CompletionCache:
    """One JSON file per completion at `{root}/{sha256}.json` over any fsspec URL (local dir, s3://, memory://).
    Best-effort both ways (same shape as checkpoint's judge cache): an unreadable entry is a miss, a failed write
    only loses the cache entry -- neither ever fails the run."""

    def __init__(self, uri: str):
        import fsspec

        self.fs, root = fsspec.core.url_to_fs(uri)
        self.root = root.rstrip("/") or "/"
        try:
            self.fs.makedirs(self.root, exist_ok=True)
        except Exception:  # noqa: BLE001 -- some filesystems (memory://, object stores) need no directories
            pass

    def _path(self, key: str) -> str:
        return f"{self.root}/{key}.json"

    def get(self, key: str) -> Optional[Dict[str, Any]]:
        import json

        try:
            with self.fs.open(self._path(key), "r", encoding="utf-8") as f:
                data = json.loads(f.read())
            return data if isinstance(data, dict) and "content" in data else None
        except Exception:  # noqa: BLE001 -- missing/corrupt/unreachable: a miss
            return None

    def set(self, key: str, data: Dict[str, Any]) -> bool:
        import json

        try:
            with self.fs.open(self._path(key), "w", encoding="utf-8") as f:
                f.write(json.dumps(data, default=str))
            return True
        except Exception:  # noqa: BLE001
            return False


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


class LitellmBatchCompletionComponent(Component, Model, Resolvable):
    """Process a DataFrame column row-by-row through any LLM using LiteLLM.

    Supports 100+ providers (OpenAI, Anthropic, Azure, Bedrock, Gemini, etc.)
    with automatic fallback, cost tracking, and parallel thread execution.

    Example:
        ```yaml
        type: dagster_community_components.LitellmBatchCompletionComponent
        attributes:
          asset_name: classified_tickets
          upstream_asset_key: raw_tickets
          text_column: body
          model: gpt-5.4-mini
          system_prompt: "Classify the sentiment as positive, neutral, or negative."
          output_column: sentiment
        ```
    """

    model_config = ConfigDict(populate_by_name=True)
    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame")
    text_column: Union[str, int] = Field(description="Column containing input text")
    output_column: Union[str, int] = Field(default="llm_response", description="Column to write LLM responses to")
    model_id: str = Field(
        alias="model",
        default="gpt-5.4-mini", description='LiteLLM model string (e.g. "gpt-4o", "claude-3-haiku-20240307", "ollama/llama3")')
    system_prompt: Optional[str] = Field(default=None, description="System message prepended to each request")
    prompt_template: Optional[str] = Field(default=None, description='Jinja2-style template using row values e.g. "Summarize: {text}". If set, renders per row. If not set, sends text_column value directly.')
    max_tokens: int = Field(default=500, description="Maximum tokens per completion")
    temperature: float = Field(default=0.0, description="Sampling temperature")
    fallback_models: Optional[List[str]] = Field(default=None, description="Models to try if primary fails")
    max_workers: int = Field(default=4, description="Parallel threads for batch processing")
    include_reasoning: bool = Field(default=False, description="Reasoning models (Qwen3, DeepSeek-R1, ...) inline <think>...</think>. The thinking is always stripped from the output column; when true it is also written to an extra '<output_column>_reasoning' column.")
    prompt_version: Optional[str] = Field(default=None, description="Human-readable version label for system_prompt/prompt_template (e.g. 'v3' or a git sha). Surfaced as llm/prompt_version materialization metadata next to llm/model, llm/input_tokens, llm/output_tokens and llm/cost_usd, and part of the cache_uri key -- bump it to force fresh completions.")
    cache_uri: Optional[str] = Field(default=None, description="Opt-in content-hash cache: an fsspec path/prefix (local dir, s3://bucket/prefix, ...). When set, each row's completion is stored under sha256(model + prompt_version + rendered system/user prompt + max_tokens/temperature/fallbacks) and reused on later runs and retries instead of calling the LLM again (resume without paying twice). Emits llm/cache_hits and llm/calls_made. Cache read/write failures never fail the run. Unset (default): no caching.")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a LiteLLM connection in this project. Its login is used instead of the connection settings here.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var name for API key", json_schema_extra={"ui:widget": "env_var"})
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned",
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
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream DataFrame to the current date partition key.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b,customer_c'.",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer' or 'region'.",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream DataFrame to the current static partition dimension (e.g. 'customer_id').",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' filters and processes an entire backfill range in ONE run (the upstream DataFrame is filtered to the union of every partition key in the range, then processed once -- the total rows sent to the model/API are identical to running one run per partition, so it does not multiply paid calls, but a single failure retries the whole range). 'multi_run' launches one run per partition (optionally capped via backfill_policy_max_partitions_per_run). Leave unset for Dagster's default (one run per partition, uncapped). Ignored when partition_type/partition_dimensions is not set. 'single_run' returns one DataFrame spanning multiple partitions, which requires a partition-range-aware IO manager (e.g. a DB-table IO manager with partition_expr set) -- the default filesystem IO manager cannot persist it and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am).",
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']}",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description=(
            "Include a preview of the output data in metadata (first 5 rows "
            "as a markdown table). Used by builder UIs to render asset shape "
            "without warehouse access."
        ),
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when "
            "`include_preview_metadata` is True. For long DataFrames "
            "(>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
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
            "'exponential'."
        ),
    )



    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the Dagster catalog.",
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Litellm Batch Completion', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        text_column = self.text_column
        output_column = self.output_column
        model = self.model_id
        system_prompt = self.system_prompt
        prompt_template = self.prompt_template
        max_tokens = self.max_tokens
        include_reasoning = self.include_reasoning
        temperature = self.temperature
        fallback_models = self.fallback_models
        max_workers = self.max_workers
        api_key_env_var = self.api_key_env_var
        resource_key = self.resource_key
        prompt_version = self.prompt_version
        cache_uri = self.cache_uri
        group_name = self.group_name

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_type = self.partition_type
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        # Infer kinds from component name if not explicitly set
        _comp_name = "litellm_batch_completion"  # component directory name
        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "s3": "s3", "adls": "azure", "azure": "azure", "gcs": "gcp",
            "google": "gcp", "databricks": "databricks", "dbt": "dbt",
            "kafka": "kafka", "mongodb": "mongodb", "redis": "redis",
            "neo4j": "neo4j", "elasticsearch": "elasticsearch", "pinecone": "pinecone",
            "chromadb": "chromadb", "pgvector": "postgres",
        }
        _inferred_kinds = self.kinds or []
        if not _inferred_kinds:
            _comp_lower = asset_name.lower()
            for keyword, kind in _kind_map.items():
                if keyword in _comp_lower:
                    _inferred_kinds.append(kind)
            if not _inferred_kinds:
                _inferred_kinds = ["python"]

        # Build combined tags: user tags + kind tags
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        # Build freshness policy
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []
        column_lineage = self.column_lineage if hasattr(self, 'column_lineage') else None


        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).


        _retry_policy = None


        if self.retry_policy_max_retries is not None:


            from dagster import Backoff, RetryPolicy


            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(


                max_retries=self.retry_policy_max_retries,


                delay=self.retry_policy_delay_seconds or 1,


                backoff=_backoff,


            )



        @asset(description=self.description, retry_policy=_retry_policy, 
            key=AssetKey.from_user_string(asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys={resource_key} if resource_key else None,
        )
        def _asset(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                # Union of row filters over every partition key this call covers: a
                # normal tick has exactly one key; a single_run backfill has the range.
                import numpy as _np
                _keep = _np.zeros(len(upstream), dtype=bool)
                for _pk in context.partition_keys:
                    if partitions_def is not None and not hasattr(_pk, "keys_by_dimension") and type(partitions_def).__name__ == "MultiPartitionsDefinition":
                        _pk = partitions_def.get_partition_key_from_str(str(_pk))
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    _m = _np.ones(len(upstream), dtype=bool)
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        _m &= _in_dates.to_numpy()
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        _m &= (upstream[partition_static_column].astype(str) == _static_key).to_numpy()
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        _m &= (upstream[partition_static_column].astype(str) == str(_pk)).to_numpy()
                    _keep |= _m
                upstream = upstream[_keep]
            try:
                import litellm
            except ImportError:
                raise ImportError("pip install litellm>=1.0.0")

            import os
            import concurrent.futures
            import json

            df = upstream.copy()
            context.log.info(f"Processing {len(df)} rows with model={model}")

            kwargs: dict = {
                "model": model,
                "max_tokens": max_tokens,
                "temperature": temperature,
                "drop_params": True,  # the newest Claude models take no temperature
            }
            if resource_key:
                kwargs.update(getattr(context.resources, resource_key).login())
            elif api_key_env_var:
                kwargs["api_key"] = _require_env(api_key_env_var)
            if fallback_models:
                kwargs["fallbacks"] = fallback_models

            _tally = LlmUsageTally(model, prompt_version)
            _cache = None
            if cache_uri:
                try:
                    _cache = _CompletionCache(cache_uri)
                except Exception as _e:  # noqa: BLE001 -- an unreachable cache degrades to no cache, never a failed run
                    context.log.warning(f"cache_uri {cache_uri!r} unavailable, running without the cache: {_e}")
            # Generation params that change the completion -- part of the cache key (the api key is not).
            _gen_params = {"max_tokens": max_tokens, "temperature": temperature, "fallbacks": fallback_models or None}

            def process_row(row_dict: dict):
                if prompt_template:
                    # Alias text_column → 'text' for templates
                    rd = {**row_dict, "text": row_dict.get(text_column, "")}
                    user_content = prompt_template.format(**rd)
                else:
                    user_content = str(row_dict.get(text_column, ""))

                messages = []
                if system_prompt:
                    messages.append({"role": "system", "content": system_prompt})
                messages.append({"role": "user", "content": user_content})

                cache_key = None
                if _cache is not None:
                    cache_key = _completion_cache_key(model, prompt_version, messages, _gen_params)
                    hit = _cache.get(cache_key)
                    if hit is not None:
                        _tally.add_cache_hit()
                        return split_reasoning(hit.get("content"))

                response = litellm.completion(messages=messages, **kwargs)
                _tally.add_response(response)
                content = response.choices[0].message.content
                if _cache is not None and cache_key is not None:
                    if not _cache.set(cache_key, {"content": content, "model": model, "prompt_version": prompt_version}):
                        context.log.warning(f"could not write completion cache entry {cache_key} under {cache_uri!r}")
                return split_reasoning(content)

            rows = [row._asdict() for row in df.itertuples(index=False)]

            with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
                _pairs = list(executor.map(process_row, rows))

            results = [a for a, _ in _pairs]
            df[output_column] = results
            if include_reasoning:
                df[f"{output_column}_reasoning"] = [r for _, r in _pairs]
            if _cache is not None:
                context.log.info(f"completion cache: {_tally.cache_hits} hit(s), {_tally.calls_made} LLM call(s) made")


            # Build column schema metadata
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(df.dtypes[col]))
                for col in df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
            }
            # Use explicit lineage, or auto-infer passthrough columns at runtime
            _effective_lineage = column_lineage
            if not _effective_lineage:
                try:
                    _upstream_cols = set(upstream.columns)
                    _effective_lineage = {
                        col.name: [col.name] for col in _col_schema.columns
                        if col.name in _upstream_cols
                    }
                except Exception:
                    pass
            if _effective_lineage:
                _upstream_key = AssetKey.from_user_string(upstream_asset_key) if upstream_asset_key else None
                if _upstream_key:
                    _lineage_deps = {}
                    for out_col, in_cols in _effective_lineage.items():
                        _lineage_deps[str(out_col)] = [
                            TableColumnDep(asset_key=_upstream_key, column_name=str(ic))
                            for ic in in_cols
                        ]
                    _metadata["dagster/column_lineage"] = MetadataValue.column_lineage(
                        TableColumnLineage(_lineage_deps)
                    )
            if include_preview and len(df) > 0:
                try:
                    _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                    _metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            _metadata.update(_tally.metadata(include_cache_hits=cache_uri is not None))
            context.add_output_metadata(_metadata)
            return df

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
