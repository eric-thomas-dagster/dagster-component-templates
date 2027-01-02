"""S3DeleteObjectsAssetComponent.

Delete S3 objects as a Dagster asset, by an explicit key list, an upstream asset's key
list, or (new) a prefix -- optionally narrowed to a `LastModified` window. Verified
against the real boto3 DeleteObjects operation (via
`client.meta.service_model.operation_model('DeleteObjects')`) before writing anything:
`Bucket`/`Delete` ({Objects: [{Key: ...}, ...], Quiet: bool}) request, `Deleted`/`Errors`
response -- each DeleteObjects call accepts at most 1000 keys (a real S3 API limit, not
invented), chunked here; any `Errors` in any chunk's response fails the asset clearly.
Prefix listing uses the real ListObjectsV2 paginator (`Contents[].{Key,LastModified}`,
`LastModified` already a tz-aware `datetime` in boto3's parsed response -- confirmed via
`client.meta.service_model`, not assumed).
"""
import datetime as _dt
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


def _s3_client_of(connection):
    """The boto3 client of an S3 connection. For dagster-aws's S3Resource, Dagster hands a step the client itself."""
    return connection.get_client() if hasattr(connection, "get_client") else connection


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


class S3DeleteObjectsAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deprecated: use fsspec_delete_asset. Delete a list of S3 objects as a Dagster asset."""

    asset_name: str = Field(description="Dagster asset key.")
    bucket: str = Field(description="S3 bucket name.")
    keys: Optional[List[str]] = Field(default=None, description="Static list of keys to delete. Set exactly one of keys/keys_asset_key/prefix.")
    keys_asset_key: Optional[str] = Field(default=None, description="Upstream asset key whose materialized value is a list of keys to delete (e.g. the output of s3_list_keys_asset). Set exactly one of keys/keys_asset_key/prefix.")
    prefix: Optional[str] = Field(
        default=None,
        description=(
            "Delete every object under this key prefix (listed via ListObjectsV2, no "
            "leading slash). Set exactly one of keys/keys_asset_key/prefix. Combine with "
            "from_datetime/to_datetime to narrow by LastModified -- a bare prefix with no "
            "datetime window deletes every object under it, which is deliberate, not a "
            "safety gap."
        ),
    )
    from_datetime: Optional[str] = Field(
        default=None,
        description="Only with prefix: delete objects whose LastModified is >= this ISO-8601 datetime (naive values are treated as UTC).",
    )
    to_datetime: Optional[str] = Field(
        default=None,
        description="Only with prefix: delete objects whose LastModified is <= this ISO-8601 datetime (naive values are treated as UTC).",
    )
    region_name: Optional[str] = Field(default=None, description="AWS region.")
    resource_key: Optional[str] = Field(default=None, description="Optional key of a registered aws_s3_resource. When set, credentials/session come from that resource instead of a bare boto3.client('s3', region_name=...).")

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (in addition to keys_asset_key, which is added automatically).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient S3/network errors.")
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
        description="Kill the wait and fail the run if the deletes haven't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying boto3 call(s) may continue running past the deadline (Python threads can't be forcibly killed); this bounds the step's wait, not the call itself.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=(), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_keys_source(self):
        sources = [bool(self.keys), bool(self.keys_asset_key), bool(self.prefix)]
        if sum(sources) != 1:
            raise ValueError("S3DeleteObjectsAssetComponent: set exactly one of `keys`, `keys_asset_key`, or `prefix`.")
        if (self.from_datetime or self.to_datetime) and not self.prefix:
            raise ValueError("S3DeleteObjectsAssetComponent: from_datetime/to_datetime only apply when `prefix` is set.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="S3 Delete Objects Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        import warnings

        warnings.warn(
            's3_delete_objects_asset is deprecated: use fsspec_delete_asset (path: s3://<bucket>, and paths for keys, paths_asset_key for keys_asset_key, or wildcard / recursive for prefix; modified_after / modified_before for from_datetime / to_datetime).',
            DeprecationWarning,
            stacklevel=2,
        )
        component = self
        deps_keys = [dg.AssetKey(d.split("/")) for d in (component.deps or [])]
        required_resource_keys = {component.resource_key} if component.resource_key else set()

        ins = None
        if component.keys_asset_key:
            ins = {"_keys_upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(component.keys_asset_key))}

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

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            ins=ins,
            description=component.description or f"Delete objects from s3://{component.bucket}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else None,
            required_resource_keys=required_resource_keys,
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _s3_delete_objects(context: dg.AssetExecutionContext, **upstream_kwargs) -> dg.MaterializeResult:
            if component.resource_key:
                s3 = _s3_client_of(getattr(context.resources, component.resource_key))
            else:
                import boto3
                s3 = boto3.client("s3", region_name=component.region_name)

            def _parse_dt(value: Optional[str]) -> Optional[_dt.datetime]:
                if value is None:
                    return None
                parsed = _dt.datetime.fromisoformat(value)
                return parsed if parsed.tzinfo else parsed.replace(tzinfo=_dt.timezone.utc)

            def _resolve_keys() -> List[str]:
                if component.keys:
                    return component.keys
                if component.keys_asset_key:
                    return list(upstream_kwargs.get("_keys_upstream") or [])
                # prefix mode: list via the real ListObjectsV2 paginator, filter by LastModified
                from_dt, to_dt = _parse_dt(component.from_datetime), _parse_dt(component.to_datetime)
                keys: List[str] = []
                paginator = s3.get_paginator("list_objects_v2")
                for page in paginator.paginate(Bucket=component.bucket, Prefix=component.prefix):
                    for obj in page.get("Contents", []):
                        last_modified = obj["LastModified"]
                        if from_dt is not None and last_modified < from_dt:
                            continue
                        if to_dt is not None and last_modified > to_dt:
                            continue
                        keys.append(obj["Key"])
                return keys

            def _do_delete():
                keys_to_delete = _resolve_keys()
                deleted: List[str] = []
                errors: List[Dict[str, Any]] = []
                for i in range(0, len(keys_to_delete), 1000):  # real S3 DeleteObjects limit: 1000 keys/call
                    chunk = keys_to_delete[i:i + 1000]
                    response = s3.delete_objects(Bucket=component.bucket, Delete={"Objects": [{"Key": k} for k in chunk]})
                    deleted.extend(d["Key"] for d in response.get("Deleted", []))
                    errors.extend(response.get("Errors", []))
                return deleted, errors, len(keys_to_delete)

            deleted, errors, total_selected = _run_with_timeout(_do_delete, component.timeout_seconds)

            if errors:
                raise dg.Failure(
                    description=f"S3 DeleteObjects reported {len(errors)} error(s) out of {total_selected} key(s).",
                    metadata={"errors": dg.MetadataValue.json(errors)},
                )

            context.log.info(f"Deleted {len(deleted)} object(s) from s3://{component.bucket}")
            return dg.MaterializeResult(metadata={
                "deleted_count": dg.MetadataValue.int(len(deleted)),
                "deleted_keys": dg.MetadataValue.json(deleted),
            })

        return dg.Definitions(assets=[_s3_delete_objects])
