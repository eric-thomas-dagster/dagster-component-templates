"""ObjectStoreCopyAssetComponent.

Copy a file/object from one object store to a DIFFERENT one as a Dagster asset -- `s3_copy_object_asset`
and `gcs_copy_asset` are each single-scheme (S3->S3, GCS->GCS only); nothing in this registry copies
S3->GCS, GCS->Azure Blob, a local path->S3, etc. Uses `fsspec` (this registry's established
provider-agnostic storage mechanism -- confirmed against `assets/ai/checkpoint`'s and
`assets/ai/knowledge_graph_builder`'s own `fsspec.core.url_to_fs(url, **storage_options)` convention)
instead of per-vendor SDK calls, so any scheme with an installed fsspec filesystem implementation
(`s3://` via s3fs, `gs://` via gcsfs, `az://`/`abfs://` via adlfs, `file://`/a plain path, `http(s)://`
read-only, ...) works without this component knowing about it specifically.

Streams in `chunk_size_bytes`-sized chunks between two fsspec file-like objects opened in binary mode
-- deliberately NOT `fsspec.core.url_to_fs(...).get()`/a single filesystem's own copy method, since
those assume source and destination are on the SAME filesystem; a cross-scheme copy has no single
filesystem to call a native copy on. This never buffers the whole object in memory regardless of size.

File transfer (SFTP/FTP/FTPS): fsspec ships `sftp://` (needs paramiko) and `ftp://` filesystems, so
`sftp://user@host/path` and `ftp://host/path` work as source or destination; credentials go in
source_storage_options/dest_storage_options (`password`, `key_filename`, `port`, and `tls: true` for FTPS
on ftp://). `wildcard` turns the copy into an mget/mput of every matching file; `after_transfer` deletes,
renames or archives each source file once every file was transferred; `dry_run` lists without touching.

`source_storage_options`/`dest_storage_options` each go through the same bare-`region_name` ->
`client_kwargs.region_name` normalization `checkpoint`'s `_fsspec_storage_options` already fixed (s3fs
has no top-level `region_name` constructor kwarg; it silently discards one passed directly) -- inlined
fresh here per this repo's no-shared-helper-files convention.
"""
from typing import Any, Dict, List, Literal, Optional, Union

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


def _fsspec_storage_options(options: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """A bare top-level `region_name` is silently discarded by s3fs (it has no such constructor
    kwarg -- it only honors one nested inside `client_kwargs`, which is what botocore's S3 client
    itself takes). Maps it into `client_kwargs.region_name` so it actually reaches the client,
    without overwriting an explicitly-provided `client_kwargs.region_name`. A no-op for any other
    fsspec filesystem (gcsfs/adlfs/local simply never look for a `region_name` key at all)."""
    out = dict(options or {})
    region_name = out.pop("region_name", None)
    if region_name is not None:
        client_kwargs = dict(out.get("client_kwargs") or {})
        client_kwargs.setdefault("region_name", region_name)
        out["client_kwargs"] = client_kwargs
    return out


class ObjectStoreCopyAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Copy a file/object from one object store to a possibly DIFFERENT one (any two fsspec
    URLs) as a Dagster asset."""

    asset_name: str = Field(description="Dagster asset key.")

    source_url: str = Field(description="Source as any fsspec URL, e.g. 's3://bucket/key', 'gs://bucket/key', 'az://container/key', 'https://host/path', or a plain local path.")
    dest_url: str = Field(description="Destination as any fsspec URL. The destination filesystem must support writing (an http(s):// destination will fail at copy time -- fsspec's HTTP filesystem is read-only).")

    source_storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Extra fsspec storage_options for the SOURCE url (credentials, endpoint_url, nested client_kwargs -- e.g. a MinIO-style S3-compatible override). A bare region_name is mapped into client_kwargs.region_name automatically.",
    )
    dest_storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Extra fsspec storage_options for the DESTINATION url. Same shape/normalization as source_storage_options -- set independently since source and destination are commonly different providers/accounts.",
    )

    wildcard: Optional[str] = Field(
        default=None,
        description=(
            "Glob pattern (e.g. '*.csv'). When set, source_url and dest_url are DIRECTORIES: every file under "
            "source_url matching the pattern is copied to the same relative path under dest_url (an mget/mput). "
            "Leave unset for the default single-object copy."
        ),
    )
    recursive: bool = Field(default=False, description="wildcard only. Match files in subdirectories of source_url too (a '**/' prefix on wildcard).")
    after_transfer: Literal["none", "delete", "rename", "archive"] = Field(
        default="none",
        description=(
            "What to do with each source file once EVERY file was copied: 'none' (default) leaves it, 'delete' "
            "removes it, 'rename' renames it in place by appending after_transfer_suffix, 'archive' moves it under "
            "archive_url (same relative path, same source filesystem and storage options)."
        ),
    )
    after_transfer_suffix: str = Field(default=".done", description="after_transfer='rename' only. Suffix appended to each source file name.")
    archive_url: Optional[str] = Field(
        default=None,
        description="after_transfer='archive' only (required then). Directory URL on the SOURCE filesystem the copied source files are moved into, e.g. 'sftp://host/outbound/archive'.",
    )
    dry_run: bool = Field(default=False, description="List what would be copied (and the after_transfer action) without reading, writing, deleting or renaming anything.")
    overwrite: bool = Field(default=True, description="If false, the asset fails rather than overwriting an existing object already at dest_url (checked via the destination filesystem's own .exists(), before any bytes are read from the source).")
    chunk_size_bytes: int = Field(default=8 * 1024 * 1024, description="Streaming copy chunk size (default 8 MiB). The whole object is never buffered in memory regardless of its size.")

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
    )
    pool: Optional[str] = Field(
        default=None,
        description="Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.",
    )
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Kill the wait and fail the run if the copy hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying copy may continue running past the deadline (Python threads can't be forcibly killed); this bounds the step's wait, not the call itself.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=(), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_urls(self):
        if not self.source_url:
            raise ValueError("ObjectStoreCopyAssetComponent: source_url is required.")
        if not self.dest_url:
            raise ValueError("ObjectStoreCopyAssetComponent: dest_url is required.")
        if self.after_transfer == "archive" and not self.archive_url:
            raise ValueError("ObjectStoreCopyAssetComponent: after_transfer='archive' requires archive_url.")
        if self.after_transfer == "rename" and not self.after_transfer_suffix:
            raise ValueError("ObjectStoreCopyAssetComponent: after_transfer='rename' requires a non-empty after_transfer_suffix.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Object Store Copy Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"Copy {component.source_url} -> {component.dest_url}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else None,
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _object_store_copy(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            if component.wildcard:
                return _run_with_timeout(_transfer_matching, component.timeout_seconds, component, context)

            if component.dry_run:
                context.log.info(f"[dry_run] would copy {component.source_url} -> {component.dest_url}" + (f", then {component.after_transfer} the source" if component.after_transfer != "none" else ""))
                return dg.MaterializeResult(metadata={
                    "source": dg.MetadataValue.text(component.source_url),
                    "destination": dg.MetadataValue.text(component.dest_url),
                    "dry_run": dg.MetadataValue.bool(True),
                })

            def _do_copy():
                import fsspec

                src_fs, src_path = fsspec.core.url_to_fs(component.source_url, **_fsspec_storage_options(component.source_storage_options))
                dst_fs, dst_path = fsspec.core.url_to_fs(component.dest_url, **_fsspec_storage_options(component.dest_storage_options))

                if not component.overwrite and dst_fs.exists(dst_path):
                    raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: overwrite=false and an object already exists at {component.dest_url!r}.")

                # A real, flat object store (S3/GCS/Azure) has no actual directories -- makedirs()
                # on one is a safe no-op. A local filesystem destination DOES need its parent
                # directory to exist before open(..., "wb") will succeed (unlike a cloud PUT,
                # which has no such precondition) -- without this, writing to a path whose parent
                # doesn't exist yet raises FileNotFoundError.
                _ensure_parent(dst_fs, dst_path)

                with src_fs.open(src_path, "rb") as sf, dst_fs.open(dst_path, "wb") as df:
                    bytes_copied = _copy_stream(sf, df, component.chunk_size_bytes)
                context.log.info(f"Copied {component.source_url} -> {component.dest_url} ({bytes_copied} bytes)")
                if component.after_transfer != "none":
                    import posixpath
                    _after_transfer(component, src_fs, src_path, posixpath.basename(src_path))
                return bytes_copied

            bytes_copied = _run_with_timeout(_do_copy, component.timeout_seconds)
            metadata = {
                "source": dg.MetadataValue.text(component.source_url),
                "destination": dg.MetadataValue.text(component.dest_url),
                "bytes_copied": dg.MetadataValue.int(bytes_copied),
            }
            if component.after_transfer != "none":
                metadata["after_transfer"] = dg.MetadataValue.text(component.after_transfer)
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_object_store_copy])


def _ensure_parent(fs, path: str) -> None:
    import posixpath
    parent = posixpath.dirname(path)
    if parent:
        try:
            fs.makedirs(parent, exist_ok=True)
        except NotImplementedError:
            pass  # some fsspec filesystems (e.g. memory://) don't implement makedirs at all


def _after_transfer(component, src_fs, src_path: str, rel: str) -> None:
    """Apply after_transfer to one source file (on the SOURCE filesystem)."""
    if component.after_transfer == "delete":
        src_fs.rm(src_path)
    elif component.after_transfer == "rename":
        src_fs.mv(src_path, src_path + component.after_transfer_suffix)
    elif component.after_transfer == "archive":
        import fsspec
        _afs, archive_root = fsspec.core.url_to_fs(component.archive_url, **_fsspec_storage_options(component.source_storage_options))
        target = archive_root.rstrip("/") + "/" + rel
        _ensure_parent(src_fs, target)
        src_fs.mv(src_path, target)


def _transfer_matching(component, context) -> "dg.MaterializeResult":
    """wildcard mode: copy every file under source_url matching wildcard to the same relative path under
    dest_url, then apply after_transfer to each source file once ALL were copied (a failed copy leaves every
    source file in place)."""
    import fsspec

    src_fs, src_root = fsspec.core.url_to_fs(component.source_url, **_fsspec_storage_options(component.source_storage_options))
    dst_fs, dst_root = fsspec.core.url_to_fs(component.dest_url, **_fsspec_storage_options(component.dest_storage_options))
    src_root = src_root.rstrip("/")
    dst_root = dst_root.rstrip("/")
    pattern = f"{src_root}/" + ("**/" if component.recursive else "") + component.wildcard
    matches = [m for m in sorted(src_fs.glob(pattern)) if not src_fs.isdir(m)]
    plan = [(m, m[len(src_root):].lstrip("/")) for m in matches]

    if component.dry_run:
        for _m, rel in plan:
            context.log.info(f"[dry_run] would copy {rel} -> {component.dest_url.rstrip('/')}/{rel}" + (f", then {component.after_transfer} the source" if component.after_transfer != "none" else ""))
        return dg.MaterializeResult(metadata={
            "source": dg.MetadataValue.text(component.source_url),
            "destination": dg.MetadataValue.text(component.dest_url),
            "wildcard": dg.MetadataValue.text(component.wildcard),
            "files_matched": dg.MetadataValue.int(len(plan)),
            "files": dg.MetadataValue.json([rel for _m, rel in plan]),
            "dry_run": dg.MetadataValue.bool(True),
        })

    if not component.overwrite:
        existing = [rel for _m, rel in plan if dst_fs.exists(f"{dst_root}/{rel}")]
        if existing:
            raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: overwrite=false and these already exist under {component.dest_url!r}: {existing}")

    total = 0
    for src_path, rel in plan:
        dst_path = f"{dst_root}/{rel}"
        _ensure_parent(dst_fs, dst_path)
        with src_fs.open(src_path, "rb") as sf, dst_fs.open(dst_path, "wb") as df:
            total += _copy_stream(sf, df, component.chunk_size_bytes)
    context.log.info(f"Copied {len(plan)} file(s) matching {component.wildcard!r} under {component.source_url} -> {component.dest_url} ({total} bytes)")

    if component.after_transfer != "none":
        for src_path, rel in plan:
            _after_transfer(component, src_fs, src_path, rel)

    metadata = {
        "source": dg.MetadataValue.text(component.source_url),
        "destination": dg.MetadataValue.text(component.dest_url),
        "wildcard": dg.MetadataValue.text(component.wildcard),
        "files_copied": dg.MetadataValue.int(len(plan)),
        "files": dg.MetadataValue.json([rel for _m, rel in plan]),
        "bytes_copied": dg.MetadataValue.int(total),
    }
    if component.after_transfer != "none":
        metadata["after_transfer"] = dg.MetadataValue.text(component.after_transfer)
    return dg.MaterializeResult(metadata=metadata)


def _copy_stream(src_file, dst_file, chunk_size_bytes: int) -> int:
    """Streams `src_file` -> `dst_file` in `chunk_size_bytes` chunks -- never the whole object in
    memory at once. Returns the total byte count copied. A thin wrapper (rather than a bare
    `shutil.copyfileobj(src_file, dst_file, length=chunk_size_bytes)` call) only so tests can assert
    on the real byte count without depending on shutil's own return value (it returns None)."""
    total = 0
    while True:
        chunk = src_file.read(chunk_size_bytes)
        if not chunk:
            break
        dst_file.write(chunk)
        total += len(chunk)
    return total
