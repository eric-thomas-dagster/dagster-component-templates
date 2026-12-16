"""StalePartitionRerunComponent.

"Change a prompt (or model, or config) and only the affected results rebuild."

LLM components in this library stamp every materialization with what produced it:
`llm/prompt_version` and `llm/model` (litellm_agent, litellm_batch_completion, checkpoint
judges, ...), `agentic_prompt_version` / `agentic_prompt_hash` (agentic_pipeline), and Dagster
itself records `dagster/code_version` / `dagster/data_version` as materialization tags. This
sensor reads the LATEST materialization of every partition of the target asset(s), compares the
recorded value(s) with the CURRENT value (a literal, an env var, a file in the repo, or an
asset's code / data version) and requests a rerun of only the partitions that differ.

Efficient reads: one `get_latest_storage_id_by_partition` call per asset (partition -> latest
materialization storage id), then the matching records are fetched in batches by storage id
(`fetch_materializations(AssetRecordsFilter(storage_ids=...))`) -- no per-partition queries.

Two modes:
  - `runs`: one RunRequest per stale partition, run_key = asset + partition + a fingerprint of
    the current value(s), so each change reruns each partition once.
  - `backfill`: one backfill (RunRequest.for_asset_graph_subset, handled by Dagster's backfill
    daemon) covering every stale partition picked this tick. Falls back to `runs` when the
    installed Dagster lacks it or the sensor has no repository (asset graph) to build it from.

The cursor remembers which partitions were already requested for the current value, so
`max_partitions_per_tick` walks through a large stale set across ticks instead of re-picking
the same in-flight partitions; entries drop out once a partition is no longer stale.
"""
import hashlib
import json
import os
import time
from pathlib import Path
from typing import Any, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator

_TAG_PREFIX = "stale_partition_rerun"
_UNPARTITIONED = "__unpartitioned__"
_FETCH_BATCH = 500


def _as_list(value: None | str | list[str]) -> list[str]:
    if value is None:
        return []
    items = [value] if isinstance(value, str) else list(value)
    out: list[str] = []
    for item in items:
        item = str(item).strip()
        if item and item not in out:
            out.append(item)
    return out


def _metadata_scalar(value: Any) -> Any:
    """Unwrap a Dagster MetadataValue (TextMetadataValue.value, IntMetadataValue.value, ...)."""
    return getattr(value, "value", value)


def _normalize(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True, default=str)
    return str(value)


def _recorded_value(materialization: Any, key: str) -> str | None:
    """The value a materialization recorded for `key`: its metadata first, then its tags
    (where Dagster keeps dagster/code_version and dagster/data_version)."""
    if materialization is None:
        return None
    metadata = getattr(materialization, "metadata", None) or {}
    if key in metadata:
        return _normalize(_metadata_scalar(metadata[key]))
    tags = getattr(materialization, "tags", None) or {}
    if key in tags:
        return _normalize(tags[key])
    return None


def _dig(data: Any, dotted: str) -> Any:
    cur = data
    for part in dotted.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        elif isinstance(cur, list) and part.isdigit() and int(part) < len(cur):
            cur = cur[int(part)]
        else:
            return None
    return cur


def _fingerprint(current: dict[str, str]) -> str:
    return hashlib.sha256(json.dumps(current, sort_keys=True).encode()).hexdigest()[:12]


def _load_cursor(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _asset_key_partition_key(asset_key: "dg.AssetKey", partition_key: str | None):
    try:
        from dagster._core.definitions.events import AssetKeyPartitionKey
    except ImportError:  # pragma: no cover - older/newer layouts
        from dagster._core.definitions.asset_key import AssetKeyPartitionKey  # type: ignore
    return AssetKeyPartitionKey(asset_key, partition_key)


class StalePartitionRerunComponent(dg.Component, dg.Model, dg.Resolvable):
    """Sensor that reruns only the partitions whose latest materialization recorded a different
    prompt version / model / config hash (or code / data version) than the current one."""

    sensor_name: str = Field(description="Unique sensor name.")
    asset_keys: str | list[str] = Field(
        description="Asset key(s) (slash-delimited) whose materializations are checked and rerun. Partitioned or not: a non-partitioned asset gets one RunRequest when its value differs.",
    )
    metadata_keys: str | list[str] = Field(
        default_factory=lambda: ["llm/prompt_version"],
        description="Materialization metadata key(s) to compare with the current value (looked up in metadata first, then in materialization tags). LLM components here write llm/prompt_version and llm/model; agentic_pipeline writes agentic_prompt_version / agentic_prompt_hash; use dagster/code_version or dagster/data_version for Dagster's own tags.",
    )
    current_value_source: Literal["value", "env_var", "file", "asset_code_version", "asset_data_version"] = Field(
        default="value",
        description="Where the current value comes from: 'value' (current_value in YAML), 'env_var' (current_value_env_var), 'file' (current_value_file, optionally current_value_json_key), 'asset_code_version' (code version of current_value_asset_key, or of each target asset when unset), 'asset_data_version' (data version of the latest materialization of current_value_asset_key).",
    )
    current_value: str | int | float | dict[str, Any] | None = Field(
        default=None,
        description="current_value_source='value': the current value. A scalar needs exactly one metadata key; a mapping gives one value per metadata key (e.g. {llm/prompt_version: v3, llm/model: gpt-4o}).",
    )
    current_value_env_var: str | None = Field(
        default=None,
        description="current_value_source='env_var': env var holding the current value (a JSON object is read as a per-metadata-key mapping).",
    )
    current_value_file: str | None = Field(
        default=None,
        description="current_value_source='file': path to a file in the repo (relative paths resolve against the component's folder, then the working directory). Plain text is the value; a .json/.yaml/.yml file is parsed.",
    )
    current_value_json_key: str | None = Field(
        default=None,
        description="current_value_source='file': dot path into the parsed JSON/YAML file (e.g. prompts.summarize.version). Unset uses the whole document (a mapping is read per metadata key).",
    )
    current_value_asset_key: str | None = Field(
        default=None,
        description="current_value_source='asset_code_version' or 'asset_data_version': asset whose code version / latest data version is the current value. Required for asset_data_version; for asset_code_version, unset means each target asset's own code version.",
    )
    treat_missing_metadata_as_stale: bool = Field(
        default=True,
        description="A materialization that recorded no value for a compared key counts as stale (it predates the versioning). False skips it.",
    )
    include_missing: bool = Field(
        default=False,
        description="Also request partitions that were never materialized (needs the asset's partitions definition, i.e. the sensor must run in a code location that defines the asset). Off by default: filling gaps is not this sensor's job.",
    )
    partition_range_start: str | None = Field(
        default=None,
        description="Only consider partitions at or after this key (inclusive). Ordered by the asset's partitions definition when available, else by string comparison (fine for ISO date keys).",
    )
    partition_range_end: str | None = Field(
        default=None,
        description="Only consider partitions at or before this key (inclusive).",
    )
    materialized_within_days: float | None = Field(
        default=None,
        description="Only consider partitions whose latest materialization happened in the last N days.",
    )
    max_partitions_per_tick: int = Field(
        default=100,
        description="Most stale partitions requested per tick (across all asset_keys). The rest are picked up on later ticks.",
    )
    order: Literal["newest_first", "oldest_first"] = Field(
        default="newest_first",
        description="Which stale partitions to request first when more than max_partitions_per_tick are stale.",
    )
    mode: Literal["runs", "backfill"] = Field(
        default="runs",
        description="'runs': one RunRequest per stale partition (run_key = asset + partition + current-value fingerprint, so each change reruns once). 'backfill': one backfill for all stale partitions picked this tick (falls back to runs when unsupported).",
    )
    dry_run: bool = Field(
        default=False,
        description="Report the stale partitions in a SkipReason and request nothing.",
    )
    job_name: str | None = Field(
        default=None,
        description="Job to run for each stale partition (partition_key is passed). Unset runs an asset selection instead. Not allowed with mode='backfill'.",
    )
    asset_selection: list[str] | None = Field(
        default=None,
        description="Asset keys to run for each stale partition (e.g. the asset plus its downstream). Unset runs just the stale asset.",
    )
    run_tags: dict[str, str] | None = Field(
        default=None,
        description="Extra tags added to every requested run / backfill.",
    )
    minimum_interval_seconds: int = Field(default=300, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="stopped", description="'running' or 'stopped'.")

    @model_validator(mode="after")
    def _validate_fields(self):
        name = type(self).__name__
        if not _as_list(self.asset_keys):
            raise ValueError(f"{name}: `asset_keys` must name at least one asset.")
        if not _as_list(self.metadata_keys):
            raise ValueError(f"{name}: `metadata_keys` must name at least one key.")
        src = self.current_value_source
        if src == "value":
            if self.current_value is None:
                raise ValueError(f"{name}: current_value_source='value' requires `current_value`.")
            if not isinstance(self.current_value, dict) and len(_as_list(self.metadata_keys)) > 1:
                raise ValueError(f"{name}: a scalar `current_value` needs exactly one metadata key; give a mapping of metadata key -> value.")
        if src == "env_var" and not self.current_value_env_var:
            raise ValueError(f"{name}: current_value_source='env_var' requires `current_value_env_var`.")
        if src == "file" and not self.current_value_file:
            raise ValueError(f"{name}: current_value_source='file' requires `current_value_file`.")
        if src == "asset_data_version" and not self.current_value_asset_key:
            raise ValueError(f"{name}: current_value_source='asset_data_version' requires `current_value_asset_key`.")
        if self.mode == "backfill" and self.job_name:
            raise ValueError(f"{name}: mode='backfill' launches an asset backfill; use `asset_selection`, not `job_name`.")
        if self.job_name and self.asset_selection:
            raise ValueError(f"{name}: set at most one of `job_name` / `asset_selection`.")
        if self.max_partitions_per_tick < 1:
            raise ValueError(f"{name}: `max_partitions_per_tick` must be >= 1.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Stale Partition Rerun", editable=True)

    # ------------------------------------------------------------------ current value

    def _read_file_value(self, base_dir: Path | None) -> Any:
        raw_path = Path(self.current_value_file)
        candidates = [raw_path] if raw_path.is_absolute() else [p for p in ((base_dir / raw_path) if base_dir else None, Path.cwd() / raw_path) if p]
        path = next((p for p in candidates if p.is_file()), None)
        if path is None:
            raise FileNotFoundError(f"{self.sensor_name}: current_value_file {self.current_value_file!r} not found (looked in {[str(p) for p in candidates]}).")
        text = path.read_text(encoding="utf-8")
        suffix = path.suffix.lower()
        if suffix == ".json":
            data: Any = json.loads(text)
        elif suffix in (".yaml", ".yml"):
            import yaml
            data = yaml.safe_load(text)
        else:
            data = text.strip()
            if self.current_value_json_key:
                data = json.loads(text)
        if self.current_value_json_key:
            data = _dig(data, self.current_value_json_key)
            if data is None:
                raise KeyError(f"{self.sensor_name}: key {self.current_value_json_key!r} not found in {path}.")
        return data

    def _raw_current(self, asset_key: "dg.AssetKey", sensor_context: "dg.SensorEvaluationContext", base_dir: Path | None) -> Any:
        src = self.current_value_source
        if src == "value":
            return self.current_value
        if src == "env_var":
            raw = os.environ.get(self.current_value_env_var or "")
            if raw is None or raw == "":
                raise ValueError(f"{self.sensor_name}: env var {self.current_value_env_var!r} is not set.")
            stripped = raw.strip()
            if stripped.startswith("{"):
                try:
                    return json.loads(stripped)
                except ValueError:
                    pass
            return stripped
        if src == "file":
            return self._read_file_value(base_dir)
        if src == "asset_code_version":
            key = dg.AssetKey.from_user_string(self.current_value_asset_key) if self.current_value_asset_key else asset_key
            repo = sensor_context.repository_def
            if repo is None:
                raise ValueError(f"{self.sensor_name}: current_value_source='asset_code_version' needs the sensor's repository (run it in the code location that defines {key.to_user_string()}).")
            code_version = repo.asset_graph.get(key).code_version if repo.asset_graph.has(key) else None
            if code_version is None:
                raise ValueError(f"{self.sensor_name}: asset {key.to_user_string()} has no code_version.")
            return code_version
        # asset_data_version
        key = dg.AssetKey.from_user_string(self.current_value_asset_key)
        event = sensor_context.instance.get_latest_materialization_event(key)
        mat = event.asset_materialization if event is not None else None
        data_version = _recorded_value(mat, "dagster/data_version")
        if data_version is None:
            raise ValueError(f"{self.sensor_name}: asset {key.to_user_string()} has no materialization with a data version yet.")
        return data_version

    def _current_values(self, asset_key, sensor_context, base_dir) -> dict[str, str]:
        keys = _as_list(self.metadata_keys)
        raw = self._raw_current(asset_key, sensor_context, base_dir)
        if isinstance(raw, dict):
            out = {k: _normalize(raw[k]) for k in keys if k in raw and raw[k] is not None}
            if not out:
                raise ValueError(f"{self.sensor_name}: current value mapping has none of the metadata keys {keys} (got {sorted(raw)}).")
            return out
        if len(keys) != 1:
            raise ValueError(f"{self.sensor_name}: a single current value needs exactly one metadata key, got {keys}; supply a mapping of metadata key -> value.")
        return {keys[0]: _normalize(raw)}

    # ------------------------------------------------------------------ staleness

    def _is_stale(self, materialization: Any, current: dict[str, str]) -> tuple[bool, dict[str, str | None]]:
        recorded = {k: _recorded_value(materialization, k) for k in current}
        stale = False
        for k, cur in current.items():
            rec = recorded[k]
            if rec is None:
                stale = stale or self.treat_missing_metadata_as_stale
            elif rec != cur:
                stale = True
        return stale, recorded

    def _in_range(self, keys: list[str], ordered: list[str] | None) -> list[str]:
        """Keep keys inside [partition_range_start, partition_range_end] (inclusive). A bound that
        is one of the asset's partition keys compares by partition order; otherwise by string."""
        start, end = self.partition_range_start, self.partition_range_end
        if start is None and end is None:
            return keys
        index = {k: i for i, k in enumerate(ordered)} if ordered is not None else {}

        def after_start(k: str) -> bool:
            if start is None:
                return True
            if start in index and k in index:
                return index[k] >= index[start]
            return k >= start

        def before_end(k: str) -> bool:
            if end is None:
                return True
            if end in index and k in index:
                return index[k] <= index[end]
            return k <= end

        return [k for k in keys if after_start(k) and before_end(k)]

    def _partitioning(self, asset_key, sensor_context) -> tuple[Any, bool, list[str] | None]:
        """(partitions_def, whether the asset graph told us, the asset's ordered partition keys
        when known)."""
        instance = sensor_context.instance
        partitions_def = None
        known = False
        repo = sensor_context.repository_def
        if repo is not None and repo.asset_graph.has(asset_key):
            partitions_def = repo.asset_graph.get(asset_key).partitions_def
            known = True
        ordered: list[str] | None = None
        if partitions_def is not None:
            ordered = list(partitions_def.get_partition_keys(dynamic_partitions_store=instance))
        return partitions_def, known, ordered

    def evaluate(self, sensor_context: "dg.SensorEvaluationContext", base_dir: Path | None = None):
        instance = sensor_context.instance
        cursor = _load_cursor(sensor_context.cursor)
        new_cursor: dict[str, Any] = {}
        cutoff = time.time() - self.materialized_within_days * 86400 if self.materialized_within_days is not None else None

        stale_by_asset: dict[str, list[str | None]] = {}
        meta_by_asset: dict[str, tuple[str, dict[str, str]]] = {}
        for asset_str in _as_list(self.asset_keys):
            asset_key = dg.AssetKey.from_user_string(asset_str)
            current = self._current_values(asset_key, sensor_context, base_dir)
            fp = _fingerprint(current)
            meta_by_asset[asset_str] = (fp, current)
            partitions_def, known, ordered = self._partitioning(asset_key, sensor_context)

            get_ids = getattr(instance, "get_latest_storage_id_by_partition", None) or instance.event_log_storage.get_latest_storage_id_by_partition
            ids_by_partition = dict(get_ids(asset_key, dg.DagsterEventType.ASSET_MATERIALIZATION))

            partitioned = partitions_def is not None if known else bool(ids_by_partition)
            stale: list[str | None] = []
            if not partitioned:
                event = instance.get_latest_materialization_event(asset_key)
                if event is not None and (cutoff is None or event.timestamp >= cutoff):
                    is_stale, _ = self._is_stale(event.asset_materialization, current)
                    if is_stale:
                        stale.append(None)
                elif event is None and self.include_missing:
                    stale.append(None)
            else:
                materialized_keys = list(ids_by_partition)
                if ordered is not None:  # drop keys the partitions definition no longer has
                    valid = set(ordered)
                    materialized_keys = [k for k in materialized_keys if k in valid]
                candidates = self._in_range(materialized_keys, ordered)
                ids = [ids_by_partition[k] for k in candidates]
                for start in range(0, len(ids), _FETCH_BATCH):
                    chunk = ids[start:start + _FETCH_BATCH]
                    result = instance.fetch_materializations(
                        dg.AssetRecordsFilter(asset_key=asset_key, storage_ids=chunk, after_timestamp=cutoff),
                        limit=len(chunk),
                    )
                    for record in result.records:
                        mat = record.asset_materialization
                        if mat is None or mat.partition is None:
                            continue
                        is_stale, _ = self._is_stale(mat, current)
                        if is_stale:
                            stale.append(mat.partition)
                if self.include_missing:
                    if ordered is None:
                        raise ValueError(f"{self.sensor_name}: include_missing needs the partitions definition of {asset_str}; run the sensor in the code location that defines it.")
                    stale.extend(self._in_range([k for k in ordered if k not in ids_by_partition], ordered))
                if ordered is not None:
                    index = {k: i for i, k in enumerate(ordered)}
                    stale.sort(key=lambda k: (index.get(k, -1), k))
                else:
                    stale.sort()
                if self.order == "newest_first":
                    stale.reverse()

            stale_by_asset[asset_str] = stale

        total_stale = sum(len(v) for v in stale_by_asset.values())
        if total_stale == 0:
            return dg.SkipReason("No stale partitions: every checked materialization matches the current value(s)."), {}

        if self.dry_run:
            lines = []
            for asset_str, keys in stale_by_asset.items():
                if not keys:
                    continue
                shown = [k if k is not None else _UNPARTITIONED for k in keys[:100]]
                more = f" (+{len(keys) - 100} more)" if len(keys) > 100 else ""
                lines.append(f"{asset_str} [current {json.dumps(meta_by_asset[asset_str][1], sort_keys=True)}]: {', '.join(shown)}{more}")
            return dg.SkipReason(
                f"dry_run: {total_stale} stale partition(s) would be requested "
                f"(max {self.max_partitions_per_tick} per tick):\n" + "\n".join(lines)
            ), None

        # pick up to the cap, skipping what this value already requested
        picked: list[tuple[str, str | None]] = []
        budget = self.max_partitions_per_tick
        for asset_str, keys in stale_by_asset.items():
            fp, _ = meta_by_asset[asset_str]
            prev = cursor.get(asset_str) or {}
            requested = set(prev.get("requested", [])) if prev.get("fp") == fp else set()
            norm_keys = [k if k is not None else _UNPARTITIONED for k in keys]
            requested &= set(norm_keys)  # drop entries that are no longer stale (rerun landed)
            for k, nk in zip(keys, norm_keys):
                if budget <= 0:
                    break
                if nk in requested:
                    continue
                picked.append((asset_str, k))
                requested.add(nk)
                budget -= 1
            if requested:
                new_cursor[asset_str] = {"fp": fp, "requested": sorted(requested)}

        if not picked:
            return dg.SkipReason(
                f"{total_stale} stale partition(s) already requested for the current value(s); waiting for those reruns to land."
            ), new_cursor

        return self._build_requests(picked, meta_by_asset, sensor_context), new_cursor

    def _tags(self, current: dict[str, str]) -> dict[str, str]:
        tags = {
            f"{_TAG_PREFIX}/sensor": self.sensor_name,
            f"{_TAG_PREFIX}/current": json.dumps(current, sort_keys=True)[:200],
        }
        tags.update(self.run_tags or {})
        return tags

    def _selection_for(self, asset_str: str) -> list["dg.AssetKey"]:
        keys = self.asset_selection or [asset_str]
        return [dg.AssetKey.from_user_string(k) for k in keys]

    def _build_requests(self, picked, meta_by_asset, sensor_context) -> list["dg.RunRequest"]:
        if self.mode == "backfill":
            backfill = self._backfill_request(picked, meta_by_asset, sensor_context)
            if backfill is not None:
                return [backfill]
            sensor_context.log.warning(f"{self.sensor_name}: backfill requests unavailable here; falling back to one run per stale partition.")
        requests = []
        for asset_str, pk in picked:
            fp, current = meta_by_asset[asset_str]
            run_key = f"{self.sensor_name}|{asset_str}|{pk if pk is not None else _UNPARTITIONED}|{fp}"
            kwargs: dict[str, Any] = {"run_key": run_key, "tags": self._tags(current)}
            if pk is not None:
                kwargs["partition_key"] = pk
            if not self.job_name:
                kwargs["asset_selection"] = self._selection_for(asset_str)
            requests.append(dg.RunRequest(**kwargs))
        return requests

    def _backfill_request(self, picked, meta_by_asset, sensor_context) -> Optional["dg.RunRequest"]:
        builder = getattr(dg.RunRequest, "for_asset_graph_subset", None)
        repo = sensor_context.repository_def
        if builder is None or repo is None:
            return None
        try:
            from dagster._core.definitions.assets.graph.asset_graph_subset import (
                AssetGraphSubset,
            )
        except ImportError:
            try:
                from dagster._core.definitions.asset_graph_subset import (
                    AssetGraphSubset,  # type: ignore
                )
            except ImportError:
                return None
        parts = set()
        for asset_str, pk in picked:
            for key in self._selection_for(asset_str):
                parts.add(_asset_key_partition_key(key, pk))
        subset = AssetGraphSubset.from_asset_partition_set(parts, repo.asset_graph)
        current_all = {a: meta_by_asset[a][1] for a in sorted({a for a, _ in picked})}
        tags = self._tags(current_all if len(current_all) > 1 else next(iter(current_all.values())))
        return builder(subset, tags=tags)

    # ------------------------------------------------------------------ defs

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        base_dir = Path(context.path) if context is not None and getattr(context, "path", None) else None
        default_status = (
            dg.DefaultSensorStatus.RUNNING
            if component.default_status.lower() == "running"
            else dg.DefaultSensorStatus.STOPPED
        )
        target_kwargs: dict[str, Any] = {}
        if component.job_name:
            target_kwargs["job_name"] = component.job_name
        else:
            keys = list(dict.fromkeys(_as_list(component.asset_keys) + list(component.asset_selection or [])))
            target_kwargs["asset_selection"] = dg.AssetSelection.assets(*[dg.AssetKey.from_user_string(k) for k in keys])

        @dg.sensor(
            name=component.sensor_name,
            minimum_interval_seconds=component.minimum_interval_seconds,
            default_status=default_status,
            description="Reruns partitions whose latest materialization recorded a different "
            f"{', '.join(_as_list(component.metadata_keys))} than the current value.",
            **target_kwargs,
        )
        def _stale_partition_rerun_sensor(sensor_context: dg.SensorEvaluationContext):
            result, new_cursor = component.evaluate(sensor_context, base_dir)
            if isinstance(result, dg.SkipReason):
                if new_cursor is None:  # dry run: leave the cursor alone
                    return result
                return dg.SensorResult(skip_reason=result, cursor=json.dumps(new_cursor, sort_keys=True))
            return dg.SensorResult(run_requests=result, cursor=json.dumps(new_cursor, sort_keys=True))

        return dg.Definitions(sensors=[_stale_partition_rerun_sensor])
