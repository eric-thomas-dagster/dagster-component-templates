"""Polytomic Sync Asset Component.

Extends StateBackedComponent so the Polytomic API is called once at prepare time
(write_state_to_path) and cached on disk. build_defs_from_state builds one Dagster
asset per Polytomic sync with zero network calls, keeping code-server reloads fast.

At execution time each asset triggers the corresponding Polytomic sync run and
optionally polls until it completes.

On first load (state_path is None) returns empty Definitions — run
`dg utils refresh-defs-state` or `dagster dev` to populate the cache.
"""
import logging
import json
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import dagster as dg
import requests

try:
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.utils.defs_state import (
        DefsStateConfig,
        DefsStateConfigArgs,
        ResolvedDefsStateConfig,
    )
    _HAS_STATE_BACKED = True
except ImportError:
    StateBackedComponent = None
    _HAS_STATE_BACKED = False

_POLYTOMIC_BASE_URL = "https://app.polytomic.com/api"


# ── Helpers ───────────────────────────────────────────────────────────────────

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



def _sanitize_name(name: str) -> str:
    """Convert a Polytomic sync name to a valid Dagster asset key segment."""
    return re.sub(r"[^a-zA-Z0-9_]", "_", name).strip("_").lower()


def _polytomic_headers(api_key: str) -> dict:
    return {"Authorization": f"Bearer {api_key}"}


def _list_syncs(api_key: str) -> list[dict]:
    """Call GET /api/syncs and return the raw list of sync dicts."""
    resp = requests.get(
        f"{_POLYTOMIC_BASE_URL}/syncs",
        headers=_polytomic_headers(api_key),
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json().get("data", [])


def _merge_spec(base: dg.AssetSpec, ov: dict) -> dg.AssetSpec:
    """Merge an override dict into a base AssetSpec."""
    extra_deps = [dg.AssetKey.from_user_string(d) for d in ov.get("deps", [])]
    return dg.AssetSpec(
        key=dg.AssetKey.from_user_string(ov["key"]) if "key" in ov else base.key,
        description=ov.get("description", base.description),
        group_name=ov.get("group_name", base.group_name),
        metadata={**(base.metadata or {}), **(ov.get("metadata") or {})},
        tags={**(base.tags or {}), **(ov.get("tags") or {})},
        kinds=set(ov["kinds"]) if "kinds" in ov else base.kinds,
        deps=list(base.deps or []) + extra_deps,
    )


def _apply_item_overrides(
    default_spec: dg.AssetSpec,
    item_name: str,
    overrides: Optional[dict],
) -> list[dg.AssetSpec]:
    """Apply assets_by_X overrides. Returns list (usually 1, but >1 if one item → multiple assets)."""
    if not overrides or item_name not in overrides:
        return [default_spec]
    ov = overrides[item_name]
    if isinstance(ov, list):
        return [_merge_spec(default_spec, o) for o in ov]
    return [_merge_spec(default_spec, ov)]


# ── Core defs builder ─────────────────────────────────────────────────────────

def _build_polytomic_defs(
    syncs: list[dict],
    api_key_env_var: str,
    group_name: str,
    key_prefix: Optional[str],
    wait_for_completion: bool,
    poll_interval_seconds: int,
    sync_timeout_seconds: int,
    assets_by_sync_name: Optional[dict] = None,
    retry_policy_max_retries: Optional[int] = None,
    retry_policy_delay_seconds: Optional[int] = None,
    retry_policy_backoff: Optional[str] = "fixed",
) -> dg.Definitions:
    """Build Definitions from a cached list of Polytomic sync dicts (no network calls)."""
    from dagster import AssetExecutionContext

    assets = []

    for sync in syncs:
        sync_id: str = sync["id"]
        name: str = sync["name"]
        mode: str = sync.get("mode", "unknown")
        target_connection: str = sync.get("target_connection", "")
        target_object: str = sync.get("target_object", "")

        sanitized = _sanitize_name(name)
        if key_prefix:
            asset_key = dg.AssetKey([key_prefix, sanitized])
        else:
            asset_key = dg.AssetKey([sanitized])

        description = (
            f"Polytomic sync: {name} \u2192 {target_connection}/{target_object} ({mode})"
        )

        # Capture loop variables for the closure
        _sync_id = sync_id
        _name = name
        _mode = mode
        _target_connection = target_connection
        _target_object = target_object

        default_spec = dg.AssetSpec(
            key=asset_key,
            description=description,
            group_name=group_name,
            kinds={"polytomic"},
            metadata={
                "polytomic/sync_id": dg.MetadataValue.text(_sync_id),
                "polytomic/mode": dg.MetadataValue.text(_mode),
                "polytomic/target_connection": dg.MetadataValue.text(_target_connection),
                "polytomic/target_object": dg.MetadataValue.text(_target_object),
            },
        )
        expanded_specs = _apply_item_overrides(default_spec, name, assets_by_sync_name)

        if len(expanded_specs) == 1:
            spec = expanded_specs[0]

            # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).

            _retry_policy = None

            if retry_policy_max_retries is not None:

                from dagster import Backoff, RetryPolicy

                _backoff_name = (retry_policy_backoff or "fixed").lower()
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]

                _retry_policy = RetryPolicy(

                    max_retries=retry_policy_max_retries,

                    delay=retry_policy_delay_seconds or 1,

                    backoff=_backoff,

                )


            @dg.asset(retry_policy=_retry_policy, 
                key=spec.key,
                group_name=spec.group_name,
                description=spec.description,
                metadata=dict(spec.metadata or {}),
                tags=dict(spec.tags or {}),
                kinds=spec.kinds or {"polytomic"},
                deps=list(spec.deps or []),
            )
            def _asset_fn(
                context: AssetExecutionContext,
                *,
                __sync_id=_sync_id,
                __name=_name,
                __api_key_env_var=api_key_env_var,
                __wait=wait_for_completion,
                __poll=poll_interval_seconds,
                __timeout=sync_timeout_seconds,
            ) -> dg.MaterializeResult:
                api_key = _require_env(__api_key_env_var)
                headers = _polytomic_headers(api_key)

                context.log.info(f"Starting Polytomic sync '{__name}' (id={__sync_id})")
                start_resp = requests.post(
                    f"{_POLYTOMIC_BASE_URL}/syncs/{__sync_id}/executions",
                    headers=headers,
                    timeout=30,
                )
                start_resp.raise_for_status()
                sync_run_id: str = start_resp.json()["data"]["sync_run_id"]
                context.log.info(f"Polytomic sync run started: {sync_run_id}")

                if not __wait:
                    return dg.MaterializeResult(
                        metadata={
                            "sync_id": dg.MetadataValue.text(__sync_id),
                            "sync_run_id": dg.MetadataValue.text(sync_run_id),
                            "status": dg.MetadataValue.text("triggered"),
                            "records_processed": dg.MetadataValue.int(0),
                        }
                    )

                elapsed = 0
                status = "pending"
                records_processed = 0
                while elapsed < __timeout:
                    time.sleep(__poll)
                    elapsed += __poll
                    status_resp = requests.get(
                        f"{_POLYTOMIC_BASE_URL}/syncs/{__sync_id}/executions/{sync_run_id}",
                        headers=headers,
                        timeout=30,
                    )
                    status_resp.raise_for_status()
                    run_data = status_resp.json().get("data", {})
                    status = run_data.get("status", "unknown")
                    records_processed = run_data.get("records_processed", 0) or 0
                    errors = run_data.get("errors") or []
                    context.log.info(
                        f"Polytomic sync run {sync_run_id} status: {status} "
                        f"(records_processed={records_processed})"
                    )
                    if status == "succeeded":
                        break
                    if status in ("failed", "cancelled", "error"):
                        error_detail = "; ".join(str(e) for e in errors) if errors else status
                        raise Exception(
                            f"Polytomic sync run {sync_run_id} ended with status '{status}': "
                            f"{error_detail}"
                        )

                if elapsed >= __timeout and status not in ("succeeded",):
                    raise Exception(
                        f"Polytomic sync run {sync_run_id} timed out after {__timeout}s "
                        f"(last status: {status})"
                    )

                return dg.MaterializeResult(
                    metadata={
                        "sync_id": dg.MetadataValue.text(__sync_id),
                        "sync_run_id": dg.MetadataValue.text(sync_run_id),
                        "records_processed": dg.MetadataValue.int(records_processed),
                        "status": dg.MetadataValue.text(status),
                    }
                )

            assets.append(_asset_fn)

        else:
            # One sync → multiple Dagster assets
            _expanded_specs = expanded_specs
            _safe_name = sanitized

            @dg.multi_asset(specs=_expanded_specs, name=f"{_safe_name}_multi")
            def _multi_asset_fn(
                context: AssetExecutionContext,
                *,
                __sync_id=_sync_id,
                __name=_name,
                __api_key_env_var=api_key_env_var,
                __wait=wait_for_completion,
                __poll=poll_interval_seconds,
                __timeout=sync_timeout_seconds,
                __specs=_expanded_specs,
            ):
                api_key = _require_env(__api_key_env_var)
                headers = _polytomic_headers(api_key)

                context.log.info(f"Starting Polytomic sync '{__name}' (id={__sync_id})")
                start_resp = requests.post(
                    f"{_POLYTOMIC_BASE_URL}/syncs/{__sync_id}/executions",
                    headers=headers,
                    timeout=30,
                )
                start_resp.raise_for_status()
                sync_run_id: str = start_resp.json()["data"]["sync_run_id"]
                context.log.info(f"Polytomic sync run started: {sync_run_id}")

                if not __wait:
                    for spec in __specs:
                        yield dg.MaterializeResult(
                            asset_key=spec.key,
                            metadata={
                                "sync_id": dg.MetadataValue.text(__sync_id),
                                "sync_run_id": dg.MetadataValue.text(sync_run_id),
                                "status": dg.MetadataValue.text("triggered"),
                                "records_processed": dg.MetadataValue.int(0),
                            },
                        )
                    return

                elapsed = 0
                status = "pending"
                records_processed = 0
                while elapsed < __timeout:
                    time.sleep(__poll)
                    elapsed += __poll
                    status_resp = requests.get(
                        f"{_POLYTOMIC_BASE_URL}/syncs/{__sync_id}/executions/{sync_run_id}",
                        headers=headers,
                        timeout=30,
                    )
                    status_resp.raise_for_status()
                    run_data = status_resp.json().get("data", {})
                    status = run_data.get("status", "unknown")
                    records_processed = run_data.get("records_processed", 0) or 0
                    errors = run_data.get("errors") or []
                    context.log.info(
                        f"Polytomic sync run {sync_run_id} status: {status} "
                        f"(records_processed={records_processed})"
                    )
                    if status == "succeeded":
                        break
                    if status in ("failed", "cancelled", "error"):
                        error_detail = "; ".join(str(e) for e in errors) if errors else status
                        raise Exception(
                            f"Polytomic sync run {sync_run_id} ended with status '{status}': "
                            f"{error_detail}"
                        )

                if elapsed >= __timeout and status not in ("succeeded",):
                    raise Exception(
                        f"Polytomic sync run {sync_run_id} timed out after {__timeout}s "
                        f"(last status: {status})"
                    )

                for spec in __specs:
                    yield dg.MaterializeResult(
                        asset_key=spec.key,
                        metadata={
                            "sync_id": dg.MetadataValue.text(__sync_id),
                            "sync_run_id": dg.MetadataValue.text(sync_run_id),
                            "records_processed": dg.MetadataValue.int(records_processed),
                            "status": dg.MetadataValue.text(status),
                        },
                    )

            assets.append(_multi_asset_fn)

    if not assets:
        return dg.Definitions()

    return dg.Definitions(assets=assets)


# ── Component ─────────────────────────────────────────────────────────────────

if _HAS_STATE_BACKED:
    @dataclass
    class PolytomicAssetComponent(StateBackedComponent, dg.Resolvable):
        """Polytomic reverse-ETL component — one Dagster asset per Polytomic sync.

        Uses StateBackedComponent to cache the sync list from the Polytomic API so
        code-server reloads require no network calls. Populate or refresh the cache
        with:
          dagster dev                      (automatic in dev)
          dg utils refresh-defs-state      (CI/CD or image build)

        At execution time each asset triggers the Polytomic sync via
        POST /api/syncs/{id}/executions and (by default) polls until the run
        completes.

        Example:
            ```yaml
            type: dagster_community_components.PolytomicAssetComponent
            attributes:
              api_key_env_var: POLYTOMIC_API_KEY
              group_name: reverse_etl
              wait_for_completion: true
              poll_interval_seconds: 15
            ```
        """

        api_key_env_var: str
        organization_id: Optional[str] = None
        name_filter: Optional[str] = None
        exclude_sync_ids: Optional[list[str]] = None
        group_name: str = "polytomic"
        key_prefix: Optional[str] = None
        wait_for_completion: bool = True
        poll_interval_seconds: int = 15
        sync_timeout_seconds: int = 7200
        assets_by_sync_name: Optional[dict] = None
        retry_policy_max_retries: Optional[int] = None
        retry_policy_delay_seconds: Optional[int] = None
        retry_policy_backoff: Optional[str] = "fixed"
        defs_state: ResolvedDefsStateConfig = field(
            default_factory=DefsStateConfigArgs.local_filesystem
        )

        @property
        def defs_state_config(self) -> DefsStateConfig:
            return DefsStateConfig.from_args(
                self.defs_state,
                default_key=f"PolytomicAssetComponent[{self.api_key_env_var}]",
            )

        async def refresh_state(self, project_root: Path) -> str:
            """Refresh LOCAL_FILESYSTEM state atomically.

            The stock ``StateBackedComponent.refresh_state`` does ``shutil.rmtree(state_path)`` and only then
            runs ``write_state_to_path`` (network calls, seconds long), so for the whole fetch -- and again
            while the file is half-written -- a concurrent reader (run worker, step subprocess, ``dg list defs``;
            every ``dg`` command refreshes in dev mode) sees missing/partial state: empty Definitions or a
            JSONDecodeError. Here the new state is built beside the old and swapped in with a rename, so the
            previous state stays readable until the new one is complete (and survives a failed refresh)."""
            import os
            import shutil
            import uuid

            from dagster._core.storage.defs_state.base import DefsStateStorage
            from dagster.components.utils.project_paths import get_local_state_path
            from dagster_shared.serdes.objects.models.defs_state_info import (
                LOCAL_STATE_VERSION,
                DefsStateManagementType,
            )

            config = self.defs_state_config
            if config.management_type != DefsStateManagementType.LOCAL_FILESYSTEM:
                return await super().refresh_state(project_root)
            state_path = get_local_state_path(config.key, project_root)
            state_path.parent.mkdir(parents=True, exist_ok=True)
            token = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
            work = state_path.parent / f".{state_path.name}.refresh-{token}"
            old = state_path.parent / f".{state_path.name}.old-{token}"
            try:
                await self._write_state_to_path_async(work)
                if work.exists():
                    if work.is_dir() and state_path.is_dir():
                        try:
                            os.rename(state_path, old)
                            os.rename(work, state_path)
                        except OSError:  # e.g. Windows: directory held open by another process
                            shutil.rmtree(state_path, ignore_errors=True)
                            os.rename(work, state_path)
                    else:
                        if state_path.is_dir():
                            shutil.rmtree(state_path, ignore_errors=True)
                        elif work.is_dir() and state_path.exists():
                            state_path.unlink()
                        os.replace(work, state_path)
            finally:
                for _p in (work, old):
                    if _p.is_dir():
                        shutil.rmtree(_p, ignore_errors=True)
                    else:
                        _p.unlink(missing_ok=True)
            state_storage = DefsStateStorage.get()
            if state_storage:
                state_storage.set_latest_version(config.key, LOCAL_STATE_VERSION)
            return LOCAL_STATE_VERSION

        def write_state_to_path(self, state_path: Path) -> None:
            """Fetch all Polytomic syncs via the API and cache them to disk.

            A missing env var or unreachable API must not crash the whole code
            location load (state refresh runs on every `dagster dev` reload) --
            fall back to an empty cached state instead, same as `talend_cloud_workspace`.
            """
            try:
                api_key = dg.EnvVar(self.api_key_env_var).get_value()
                if not api_key:
                    raise ValueError(f"{self.api_key_env_var} is not set")
                all_syncs = _list_syncs(api_key)

                # Normalise each sync to the fields we actually need
                records = []
                for s in all_syncs:
                    target = s.get("target") or {}
                    records.append({
                        "id": s["id"],
                        "name": s.get("name", s["id"]),
                        "mode": s.get("mode", "unknown"),
                        "target_connection": target.get("connection_name", ""),
                        "target_object": target.get("object", ""),
                        "status": s.get("status", ""),
                    })

                # Apply optional filters
                if self.organization_id:
                    records = [r for r in records if s.get("organization_id") == self.organization_id]
                if self.name_filter:
                    records = [r for r in records if self.name_filter in r["name"]]
                if self.exclude_sync_ids:
                    excluded = set(self.exclude_sync_ids)
                    records = [r for r in records if r["id"] not in excluded]
            except Exception:  # noqa: BLE001
                records = []

            state_path.write_text(json.dumps(records, indent=2), encoding="utf-8")

        def build_defs_from_state(
            self,
            context: dg.ComponentLoadContext,
            state_path: Optional[Path],
        ) -> dg.Definitions:
            """Build asset specs from the cached sync list — no network calls."""
            if state_path is None or not state_path.exists():
                if hasattr(context, "log"):
                    context.log.warning(  # type: ignore[union-attr]
                        "PolytomicAssetComponent: no cached state found. "
                        "Run `dg utils refresh-defs-state` or `dagster dev` to populate."
                    )
                return dg.Definitions()

            syncs = json.loads(state_path.read_text(encoding="utf-8"))
            return _build_polytomic_defs(
                syncs=syncs,
                api_key_env_var=self.api_key_env_var,
                group_name=self.group_name,
                key_prefix=self.key_prefix,
                wait_for_completion=self.wait_for_completion,
                poll_interval_seconds=self.poll_interval_seconds,
                sync_timeout_seconds=self.sync_timeout_seconds,
                assets_by_sync_name=self.assets_by_sync_name,
                retry_policy_max_retries=self.retry_policy_max_retries,
                retry_policy_delay_seconds=self.retry_policy_delay_seconds,
                retry_policy_backoff=self.retry_policy_backoff,
            )

else:
    # Fallback: StateBackedComponent is not available in this Dagster version.
    # Falls back to calling the Polytomic API on every build_defs (no caching).
    class PolytomicAssetComponent(dg.Component, dg.Model, dg.Resolvable):  # type: ignore[no-redef]
        """Polytomic reverse-ETL component (fallback — no state caching).

        Upgrade to dagster>=1.8 to get StateBackedComponent caching.
        """
        api_key_env_var: str
        organization_id: Optional[str] = None
        name_filter: Optional[str] = None
        exclude_sync_ids: Optional[list[str]] = None
        group_name: str = "polytomic"
        key_prefix: Optional[str] = None
        wait_for_completion: bool = True
        poll_interval_seconds: int = 15
        sync_timeout_seconds: int = 7200
        assets_by_sync_name: Optional[dict] = None
        retry_policy_max_retries: Optional[int] = None
        retry_policy_delay_seconds: Optional[int] = None
        retry_policy_backoff: Optional[str] = "fixed"
        @classmethod
        def get_form_config(cls):
            from dagster.components.resolved.form_config import ComponentFormConfig
            return ComponentFormConfig(label='Polytomic Asset', editable=True)

        def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
            api_key = dg.EnvVar(self.api_key_env_var).get_value()
            if not api_key:
                logging.getLogger(__name__).warning(
                    f"{self.api_key_env_var} is not set; skipping Polytomic sync discovery. "
                    "No assets will be created for this component until the env var is set "
                    "and the code location is reloaded."
                )
                return dg.Definitions()
            all_syncs = _list_syncs(api_key)

            records = []
            for s in all_syncs:
                target = s.get("target") or {}
                records.append({
                    "id": s["id"],
                    "name": s.get("name", s["id"]),
                    "mode": s.get("mode", "unknown"),
                    "target_connection": target.get("connection_name", ""),
                    "target_object": target.get("object", ""),
                    "status": s.get("status", ""),
                })

            if self.name_filter:
                records = [r for r in records if self.name_filter in r["name"]]
            if self.exclude_sync_ids:
                excluded = set(self.exclude_sync_ids)
                records = [r for r in records if r["id"] not in excluded]

            return _build_polytomic_defs(
                syncs=records,
                api_key_env_var=self.api_key_env_var,
                group_name=self.group_name,
                key_prefix=self.key_prefix,
                wait_for_completion=self.wait_for_completion,
                poll_interval_seconds=self.poll_interval_seconds,
                sync_timeout_seconds=self.sync_timeout_seconds,
                assets_by_sync_name=self.assets_by_sync_name,
                retry_policy_max_retries=self.retry_policy_max_retries,
                retry_policy_delay_seconds=self.retry_policy_delay_seconds,
                retry_policy_backoff=self.retry_policy_backoff,
            )
