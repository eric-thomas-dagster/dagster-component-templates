"""GcsCopyAssetComponent.

Copy GCS object(s) as a Dagster asset -- mirrors Airflow's `GCSToGCSOperator` (single object)
and `GCSSynchronizeBucketsOperator` (prefix/bucket sync). Verified against the real
`google-cloud-storage` API before writing anything: `Bucket.copy_blob(blob, destination_bucket,
new_name=None, ...)` is the real server-side copy method (confirmed via
`inspect.signature(google.cloud.storage.Bucket.copy_blob)`), and `Blob.md5_hash`/`Blob.size` are
populated directly from a `list_blobs` listing with no need to download object content --
so a sync comparison never reads object bytes.

Two modes:
- `mode: object` (default) -- copy exactly one object, single-shot. Mirrors `GCSToGCSOperator`'s
  simple (non-wildcard) case.
- `mode: prefix` -- copy every object under `source_prefix` to the equivalent path under
  `dest_prefix`, comparing dest objects by `md5_hash`+`size` to skip identical ones (an
  rsync-like sync, matching Airflow's own doc comparison of `GCSSynchronizeBucketsOperator` to
  `rsync`). `allow_overwrite`/`delete_extra_files` use Airflow's own field names for 1:1
  converter mapping -- confirmed via Airflow's `gcs_to_gcs` docs, which show both default to
  `False` (a full mirror sync explicitly passes `delete_extra_files=True, allow_overwrite=True`).
"""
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


# BEGIN generic timeout wrapper (inlined per component; keep copies identical — see tests/test_generic_timeout_drift.py)
def _run_with_timeout(fn, timeout_seconds, *args, **kwargs):
    """Bounds how long this step waits for `fn`, raising dg.Failure past timeout_seconds.
    Python threads can't be forcibly killed -- fn keeps running in the background past the
    deadline (same documented trade-off as this repo's own @timeout decorator); this bounds
    the STEP's wait, not the underlying call itself. Deliberately NOT `with ThreadPoolExecutor()`
    -- that form's __exit__ calls shutdown(wait=True), which blocks until the background call
    finishes anyway, silently defeating the timeout for a call that hangs indefinitely."""
    if not timeout_seconds:
        return fn(*args, **kwargs)
    import concurrent.futures
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(fn, *args, **kwargs)
    try:
        result = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError:
        executor.shutdown(wait=False)
        raise dg.Failure(description=f"Exceeded timeout_seconds={timeout_seconds}.") from None
    executor.shutdown(wait=False)
    return result
# END generic timeout wrapper


def _parse_gs_url(url: str) -> "tuple[str, str]":
    if not url.startswith("gs://"):
        raise ValueError(f"expected a 'gs://bucket/key' URL, got {url!r}")
    rest = url[len("gs://"):]
    bucket, _, key = rest.partition("/")
    if not bucket or not key:
        raise ValueError(f"expected a 'gs://bucket/key' URL, got {url!r}")
    return bucket, key


class GcsCopyAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deprecated: use object_store_copy_asset. Copy GCS object(s) as a Dagster asset: one object
    (`mode: object`) or a prefix sync (`mode: prefix`)."""

    asset_name: str = Field(description="Dagster asset key.")
    mode: str = Field(default="object", description="'object' (default) -- copy exactly one object. 'prefix' -- sync every object under source_prefix to dest_prefix.")

    # mode: object
    source_gs_url: Optional[str] = Field(default=None, description="Source object as 'gs://bucket/key'. Set this or source_bucket+source_key. Only used in mode=object.")
    source_bucket: Optional[str] = Field(default=None, description="Source bucket name. In mode=object, set with source_key (or use source_gs_url instead). In mode=prefix, required.")
    source_key: Optional[str] = Field(default=None, description="Source object key. Set with source_bucket, or use source_gs_url instead. Only used in mode=object.")
    dest_gs_url: Optional[str] = Field(default=None, description="Destination object as 'gs://bucket/key'. Set this or dest_bucket+dest_key. Only used in mode=object.")
    dest_bucket: Optional[str] = Field(default=None, description="Destination bucket name. In mode=object, set with dest_key (or use dest_gs_url instead). In mode=prefix, required.")
    dest_key: Optional[str] = Field(default=None, description="Destination object key. Set with dest_bucket, or use dest_gs_url instead. Only used in mode=object.")

    # mode: prefix
    source_prefix: Optional[str] = Field(default=None, description="Source prefix ('' for the whole bucket). Required in mode=prefix; must not be set in mode=object.")
    dest_prefix: Optional[str] = Field(default=None, description="Destination prefix ('' for the whole bucket). Required in mode=prefix; must not be set in mode=object.")
    allow_overwrite: bool = Field(default=False, description="mode=prefix only. False (default): an object that already exists at the destination (by key) is left untouched, even if its content differs from the source. True: overwrite it. mode=object always overwrites the destination.")
    delete_extra_files: bool = Field(default=False, description="mode=prefix only. Delete destination objects (under dest_prefix) that have no corresponding object under source_prefix -- a full mirror rather than an additive sync.")
    skip_if_identical: bool = Field(default=True, description="mode=prefix only. Before copying, compare an existing destination object's md5_hash+size against the source object (read from a plain list_blobs() listing -- never downloads object content) and skip the copy if they match. Avoids needless re-copies on a repeated sync. Only takes effect when allow_overwrite=True (otherwise an existing destination object is already skipped unconditionally).")

    credentials_env_var: Optional[str] = Field(default=None, description="Env var holding a path to a GCP service account JSON key file. Unset uses application-default credentials (same convention as gcs_bucket_resource/gcs_object_resource).", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(default=None, description="Optional key of a registered gcs_object_resource (or any resource exposing a `_client()`-style google-cloud-storage Client). When set, credentials come from that resource instead of credentials_env_var.")

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient GCS/network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (a fixed number of slots shared "
            "across every asset/op using the same pool name). The pool's own slot count "
            "is configured at the deployment level (dagster.yaml's concurrency: pools:, "
            "or the Dagster+ UI), not here."
        ),
    )
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Kill the wait and fail the run if the copy/sync hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying google-cloud-storage calls may continue running past the deadline (Python threads can't be forcibly killed); this bounds the step's wait, not the call itself.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=(), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_mode_fields(self):
        if self.mode not in ("object", "prefix"):
            raise ValueError(f"GcsCopyAssetComponent: mode must be 'object' or 'prefix'; got {self.mode!r}")
        if self.mode == "object":
            if self.source_prefix is not None or self.dest_prefix is not None:
                raise ValueError("GcsCopyAssetComponent: source_prefix/dest_prefix only apply to mode=prefix.")
            if bool(self.source_gs_url) == bool(self.source_bucket or self.source_key):
                raise ValueError("GcsCopyAssetComponent: set exactly one of source_gs_url or source_bucket+source_key.")
            if not self.source_gs_url and (bool(self.source_bucket) != bool(self.source_key)):
                raise ValueError("GcsCopyAssetComponent: source_bucket and source_key must be set together.")
            if bool(self.dest_gs_url) == bool(self.dest_bucket or self.dest_key):
                raise ValueError("GcsCopyAssetComponent: set exactly one of dest_gs_url or dest_bucket+dest_key.")
            if not self.dest_gs_url and (bool(self.dest_bucket) != bool(self.dest_key)):
                raise ValueError("GcsCopyAssetComponent: dest_bucket and dest_key must be set together.")
        else:
            if self.source_gs_url or self.source_key or self.dest_gs_url or self.dest_key:
                raise ValueError("GcsCopyAssetComponent: source_gs_url/source_key/dest_gs_url/dest_key only apply to mode=object; use source_bucket+source_prefix / dest_bucket+dest_prefix instead.")
            if not self.source_bucket or not self.dest_bucket:
                raise ValueError("GcsCopyAssetComponent: mode=prefix requires source_bucket and dest_bucket.")
            if self.source_prefix is None or self.dest_prefix is None:
                raise ValueError("GcsCopyAssetComponent: mode=prefix requires source_prefix and dest_prefix (use '' for a whole-bucket sync).")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="GCS Copy Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        import warnings

        warnings.warn(
            "gcs_copy_asset is deprecated: use object_store_copy_asset (gs:// source_url / dest_url; for a prefix sync add wildcard: '*', recursive: true, mode: sync, overwrite: <allow_overwrite>, delete_extra: <delete_extra_files>).",
            DeprecationWarning,
            stacklevel=2,
        )
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
        required_resource_keys = {component.resource_key} if component.resource_key else set()

        if component.mode == "object":
            src_bucket, src_key = (_parse_gs_url(component.source_gs_url) if component.source_gs_url else (component.source_bucket, component.source_key))
            dst_bucket, dst_key = (_parse_gs_url(component.dest_gs_url) if component.dest_gs_url else (component.dest_bucket, component.dest_key))
            default_description = f"Copy gs://{src_bucket}/{src_key} -> gs://{dst_bucket}/{dst_key}"
        else:
            src_bucket, dst_bucket = component.source_bucket, component.dest_bucket
            default_description = f"Sync gs://{src_bucket}/{component.source_prefix} -> gs://{dst_bucket}/{component.dest_prefix}"

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        def _get_client(context: dg.AssetExecutionContext):
            if component.resource_key:
                res = getattr(context.resources, component.resource_key)
                if hasattr(res, "get_client"):
                    return res.get_client()
                if hasattr(res, "_client"):
                    return res._client()
                raise ValueError(
                    f"GcsCopyAssetComponent: resource {component.resource_key!r} exposes "
                    "neither get_client() nor _client() -- can't obtain a google-cloud-storage Client from it."
                )
            import os
            from google.cloud import storage
            if component.credentials_env_var:
                value = dg.EnvVar(component.credentials_env_var).get_value()
                if value:
                    os.environ.setdefault("GOOGLE_APPLICATION_CREDENTIALS", value)
            return storage.Client()

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or default_description,
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else None,
            required_resource_keys=required_resource_keys,
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _gcs_copy(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            if component.mode == "object":
                def _do_copy_object():
                    client = _get_client(context)
                    src_bucket_obj = client.bucket(src_bucket)
                    blob = src_bucket_obj.blob(src_key)
                    dst_bucket_obj = client.bucket(dst_bucket) if dst_bucket != src_bucket else src_bucket_obj
                    src_bucket_obj.copy_blob(blob, dst_bucket_obj, new_name=dst_key)
                    context.log.info(f"Copied gs://{src_bucket}/{src_key} -> gs://{dst_bucket}/{dst_key}")

                _run_with_timeout(_do_copy_object, component.timeout_seconds)
                return dg.MaterializeResult(metadata={
                    "mode": dg.MetadataValue.text("object"),
                    "source": dg.MetadataValue.text(f"gs://{src_bucket}/{src_key}"),
                    "destination": dg.MetadataValue.text(f"gs://{dst_bucket}/{dst_key}"),
                })

            def _do_sync_prefix():
                client = _get_client(context)
                src_bucket_obj = client.bucket(src_bucket)
                dst_bucket_obj = client.bucket(dst_bucket) if dst_bucket != src_bucket else src_bucket_obj

                src_prefix = component.source_prefix
                dst_prefix = component.dest_prefix

                src_blobs = {b.name[len(src_prefix):]: b for b in client.list_blobs(src_bucket, prefix=src_prefix)}
                dst_blobs = {b.name[len(dst_prefix):]: b for b in client.list_blobs(dst_bucket, prefix=dst_prefix)}

                copied, skipped, deleted = 0, 0, 0
                for rel_key, src_blob in src_blobs.items():
                    dst_name = f"{dst_prefix}{rel_key}"
                    existing = dst_blobs.get(rel_key)
                    if existing is not None:
                        if not component.allow_overwrite:
                            skipped += 1
                            continue
                        if component.skip_if_identical and existing.md5_hash == src_blob.md5_hash and existing.size == src_blob.size:
                            skipped += 1
                            continue
                    src_bucket_obj.copy_blob(src_blob, dst_bucket_obj, new_name=dst_name)
                    copied += 1

                if component.delete_extra_files:
                    for rel_key, dst_blob in dst_blobs.items():
                        if rel_key not in src_blobs:
                            dst_blob.delete()
                            deleted += 1

                context.log.info(
                    f"Synced gs://{src_bucket}/{src_prefix} -> gs://{dst_bucket}/{dst_prefix}: "
                    f"{copied} copied, {skipped} skipped, {deleted} deleted"
                )
                return copied, skipped, deleted

            copied, skipped, deleted = _run_with_timeout(_do_sync_prefix, component.timeout_seconds)
            return dg.MaterializeResult(metadata={
                "mode": dg.MetadataValue.text("prefix"),
                "source": dg.MetadataValue.text(f"gs://{src_bucket}/{component.source_prefix}"),
                "destination": dg.MetadataValue.text(f"gs://{dst_bucket}/{component.dest_prefix}"),
                "objects_copied": dg.MetadataValue.int(copied),
                "objects_skipped": dg.MetadataValue.int(skipped),
                "objects_deleted": dg.MetadataValue.int(deleted),
            })

        return dg.Definitions(assets=[_gcs_copy])
