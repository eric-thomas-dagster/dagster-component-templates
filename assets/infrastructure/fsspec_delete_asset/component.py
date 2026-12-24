"""FsspecDeleteAssetComponent.

Delete files from any fsspec filesystem as a Dagster asset -- Azure Data Factory's Delete activity and the
"remove the processed files" step of a file-transfer job, for any storage: `abfss://` / `az://` (ADLS Gen2,
Blob), `s3://`, `gs://`, `sftp://`, `ftp://`, `memory://` or a local path. It goes through fsspec, so every
scheme with an installed fsspec driver works the same way.

Pick the files with `path` (one file, or a folder) plus an optional `wildcard` (e.g. '*.tmp'), `recursive`,
and `modified_after` / `modified_before` -- or give an explicit list: `paths` in YAML, or `paths_asset_key`
for a list produced by an upstream asset (e.g. file_lister's `path` column), relative to `path` or full URLs. `dry_run` lists what would be deleted and deletes nothing.
`fail_if_missing` fails the asset when nothing matched. Azure credentials come from env vars (account key,
connection string, SAS token or a service principal); other schemes take `storage_options`.
"""
import datetime as _dt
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


def _require_env(name: str) -> str:
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _storage_options(component, url: str) -> Dict[str, Any]:
    """storage_options plus, for an abfs://, abfss:// or az:// URL, the Azure credentials named by the
    *_env_var fields, and for an s3:// URL the S3 key/secret/session token ones (none configured -> fsspec's
    ambient credential discovery). A bare region_name is moved
    into client_kwargs.region_name (s3fs ignores a top-level one)."""
    opts: Dict[str, Any] = dict(component.storage_options or {})
    region_name = opts.pop("region_name", None)
    if region_name is not None:
        client_kwargs = dict(opts.get("client_kwargs") or {})
        client_kwargs.setdefault("region_name", region_name)
        opts["client_kwargs"] = client_kwargs
    if url.lower().startswith(("abfs://", "abfss://", "az://")):
        if component.azure_account_name_env_var:
            opts["account_name"] = _require_env(component.azure_account_name_env_var)
        if component.azure_connection_string_env_var:
            opts["connection_string"] = _require_env(component.azure_connection_string_env_var)
        elif component.azure_account_key_env_var:
            opts["account_key"] = _require_env(component.azure_account_key_env_var)
        if component.azure_sas_token_env_var:
            opts["sas_token"] = _require_env(component.azure_sas_token_env_var).lstrip("?")
        if component.azure_client_id_env_var:
            opts["tenant_id"] = _require_env(component.azure_tenant_id_env_var)
            opts["client_id"] = _require_env(component.azure_client_id_env_var)
            opts["client_secret"] = _require_env(component.azure_client_secret_env_var)
    elif url.lower().startswith(("s3://", "s3a://")):
        if component.s3_access_key_id_env_var:
            opts["key"] = _require_env(component.s3_access_key_id_env_var)
        if component.s3_secret_access_key_env_var:
            opts["secret"] = _require_env(component.s3_secret_access_key_env_var)
        if component.s3_session_token_env_var:
            opts["token"] = _require_env(component.s3_session_token_env_var)
    return opts


def _parse_utc(value: Optional[str]) -> Optional[_dt.datetime]:
    """ISO-8601 date/datetime -> tz-aware UTC datetime (naive values are taken as UTC; 'Z' accepted)."""
    if value is None:
        return None
    parsed = _dt.datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_dt.timezone.utc)
    return parsed.astimezone(_dt.timezone.utc)


def _file_modified(fs, path: str) -> _dt.datetime:
    """A file's last-modified time as a tz-aware UTC datetime, across fsspec backends."""
    value = None
    try:
        value = fs.modified(path)
    except Exception:  # noqa: BLE001 -- not every backend implements modified(); fall back to info()
        info = fs.info(path)
        for k in ("mtime", "LastModified", "last_modified", "updated", "modified", "created"):
            if info.get(k) is not None:
                value = info[k]
                break
    if value is None:
        raise ValueError(f"Could not read a modified time for {path!r} (needed by modified_after/modified_before).")
    if isinstance(value, (int, float)):
        value = _dt.datetime.fromtimestamp(value, tz=_dt.timezone.utc)
    elif isinstance(value, str):
        value = _dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=_dt.timezone.utc)
    return value


def _select_files(fs, root: str, wildcard: Optional[str], recursive: bool, after, before) -> Dict[str, Any]:
    """The files to delete. `root` a file (no wildcard) -> that file; a folder -> files matching wildcard
    (default '*') in it, or under it when recursive. Folders themselves are never deleted."""
    root = root.rstrip("/") or "/"
    if not wildcard and fs.isfile(root):
        candidates = [root]
    elif fs.isdir(root):
        pattern = root.rstrip("/") + "/" + ("**/" if recursive else "") + (wildcard or "*")
        candidates = sorted(fs.glob(pattern))
    else:
        candidates = []
    files: List[str] = []
    skipped = 0
    for p in candidates:
        if fs.isdir(p):
            continue
        if after is not None or before is not None:
            mtime = _file_modified(fs, p)
            if (after is not None and mtime < after) or (before is not None and mtime >= before):
                skipped += 1
                continue
        files.append(p)
    return {"files": files, "skipped_by_modified": skipped}


def _listed_entries(value, column: str) -> List[str]:
    """The paths an upstream asset produced: a list/tuple/set of strings, one string, or a DataFrame
    (its `column`, else a 'path' / 'FullPath' column)."""
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    columns = getattr(value, "columns", None)
    if columns is not None:
        for name in (column, "path", "FullPath"):
            if name in list(columns):
                return [str(v) for v in value[name].tolist() if v is not None and str(v).strip()]
        raise dg.Failure(description=f"FsspecDeleteAssetComponent: the upstream DataFrame has no {column!r} column (columns: {list(columns)}).")
    if isinstance(value, dict):
        for name in ("paths", "keys", column):
            if name in value:
                return _listed_entries(value[name], column)
        raise dg.Failure(description="FsspecDeleteAssetComponent: the upstream value is a dict without a 'paths' or 'keys' entry.")
    try:
        return [str(v) for v in value if v is not None and str(v).strip()]
    except TypeError:
        raise dg.Failure(description=f"FsspecDeleteAssetComponent: can't read a list of paths from an upstream value of type {type(value).__name__}.") from None


def _select_listed(fs, root: str, entries: List[str], after, before) -> Dict[str, Any]:
    """`paths` / `paths_asset_key` mode: each entry is a full URL / absolute path, or a path relative to `root`.
    Entries that don't exist are reported in `missing`; folders are never deleted."""
    import os

    root = root.rstrip("/")
    files: List[str] = []
    missing: List[str] = []
    skipped = 0
    seen = set()
    for entry in entries:
        entry = str(entry).strip()
        if "://" in entry or os.path.isabs(entry):
            p = fs._strip_protocol(entry)
        else:
            p = (root + "/" + entry.lstrip("/")) if root else entry
        if p in seen:
            continue
        seen.add(p)
        if not fs.exists(p):
            missing.append(entry)
            continue
        if fs.isdir(p):
            continue
        if after is not None or before is not None:
            mtime = _file_modified(fs, p)
            if (after is not None and mtime < after) or (before is not None and mtime >= before):
                skipped += 1
                continue
        files.append(p)
    return {"files": files, "skipped_by_modified": skipped, "missing": missing}


def _plan_folder_removal(fs, root: str, files: List[str], include_root: bool) -> List[str]:
    """Folders left empty once `files` are deleted: every folder that held a deleted file, and its parents up to
    `root` (root itself only when include_root), whose remaining entries are all deleted files or folders also
    being removed. Deepest first, so they can be removed in order. Folders that held no deleted file are kept,
    even when already empty."""
    import posixpath
    root = root.rstrip("/") or "/"
    deleted = {f.rstrip("/") for f in files}
    prefix = root.rstrip("/") + "/"
    candidates = set()
    for f in deleted:
        d = posixpath.dirname(f)
        while d and d != root and d.startswith(prefix):
            candidates.add(d)
            d = posixpath.dirname(d)
    if include_root and root not in deleted and fs.isdir(root):
        candidates.add(root)
    removable: List[str] = []
    gone = set(deleted)
    for d in sorted(candidates, key=lambda p: (-p.count("/"), p)):
        try:
            entries = [e.rstrip("/") for e in fs.ls(d, detail=False)]
        except FileNotFoundError:
            continue
        if all(e in gone or e == d for e in entries):
            removable.append(d)
            gone.add(d)
    return removable


def _remove_folder(fs, d: str) -> None:
    """Remove one (now empty) folder. Object stores without real folders (S3, GCS, flat Blob) may already
    have dropped it with its last file; then this is a no-op."""
    try:
        if not fs.exists(d):
            return
    except Exception:  # noqa: BLE001
        pass
    try:
        fs.rmdir(d)
    except (FileNotFoundError, NotImplementedError):
        pass


class FsspecDeleteAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Delete files from any fsspec filesystem (ADLS/Blob, S3, GCS, SFTP, FTP, local, ...) as a Dagster asset.

    ```yaml
    type: dagster_community_components.FsspecDeleteAssetComponent
    attributes:
      asset_name: cleanup_staging_tmp
      path: abfss://staging@myacct.dfs.core.windows.net/landing
      wildcard: "*.tmp"
      recursive: true
      azure_account_name_env_var: AZURE_STORAGE_ACCOUNT
      azure_sas_token_env_var: AZURE_STORAGE_SAS_TOKEN
    ```
    """

    asset_name: str = Field(description="Dagster asset key.")
    path: str = Field(
        description=(
            "fsspec URL of one file or a folder, e.g. 'abfss://container@account.dfs.core.windows.net/landing', "
            "'s3://bucket/tmp', 'sftp://host/outbound', 'memory://dir' or a local path. A file (and no wildcard) "
            "deletes just that file; a folder deletes the files in it matching wildcard (every file when unset)."
        ),
    )
    wildcard: Optional[str] = Field(default=None, description="Glob pattern for file names under path, e.g. '*.tmp' or 'part-*.csv'. Unset: every file in the folder. Not with paths / paths_asset_key.")
    recursive: bool = Field(default=False, description="Also match files in subfolders of path (a '**/' prefix on wildcard). Folders themselves are never removed. Not with paths / paths_asset_key.")
    paths: Optional[List[str]] = Field(
        default=None,
        description=(
            "Explicit files to delete instead of a wildcard match: each entry is relative to path (e.g. path "
            "'s3://bucket' and 'logs/a.json') or a full URL / absolute path on the same filesystem. Entries that "
            "don't exist are skipped and listed in metadata as `missing`. Set at most one of paths / paths_asset_key."
        ),
    )
    paths_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Upstream asset whose value is the list of files to delete, read through its IO manager: a list of "
            "strings, or a DataFrame such as file_lister's output (column paths_column). Same entry rules as "
            "paths; the asset is added as a dependency automatically. An empty list deletes nothing."
        ),
    )
    paths_column: str = Field(
        default="path",
        description="paths_asset_key only. Column holding the paths when the upstream value is a DataFrame (falls back to 'path', then 'FullPath').",
    )
    modified_after: Optional[str] = Field(default=None, description="Delete only files last modified at or after this ISO-8601 date/datetime (naive = UTC).")
    modified_before: Optional[str] = Field(default=None, description="Delete only files last modified before this ISO-8601 date/datetime (naive = UTC, exclusive) -- e.g. files older than a retention cutoff.")
    remove_empty_folders: bool = Field(
        default=False,
        description=(
            "After deleting, also remove the subfolders of path that the delete left empty (deepest first) -- "
            "ADF's Delete activity removing folders on a recursive delete. Only folders that held a deleted file "
            "(and their parents) are considered; path itself is kept unless remove_root_folder_if_empty. Most "
            "useful with recursive. Object stores without real folders (S3, GCS) usually drop such 'folders' on "
            "their own; then this changes nothing. dry_run lists the folders that would be removed."
        ),
    )
    remove_root_folder_if_empty: bool = Field(
        default=False,
        description="remove_empty_folders only. Also remove path itself when the delete left it empty.",
    )
    fail_if_missing: bool = Field(default=False, description="Fail the asset when path does not exist or nothing matched (default: succeed with deleted_count 0). With paths / paths_asset_key: also fail when any listed file does not exist.")
    dry_run: bool = Field(default=False, description="List the files that would be deleted (as metadata and in the log) and delete nothing.")

    storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Extra fsspec storage_options (credentials, endpoint_url, client_kwargs, an SFTP password/key_filename/port, ftp tls: true for FTPS). A bare region_name is mapped into client_kwargs.region_name.",
    )
    azure_account_name_env_var: Optional[str] = Field(default=None, description="Env var holding the Azure storage account name. Only used for abfs://, abfss:// and az:// paths.", json_schema_extra={"ui:widget": "env_var"})
    azure_account_key_env_var: Optional[str] = Field(default=None, description="Env var holding the Azure storage account key (ignored if azure_connection_string_env_var is set).", json_schema_extra={"ui:widget": "env_var"})
    azure_connection_string_env_var: Optional[str] = Field(default=None, description="Env var holding an Azure storage connection string. Takes precedence over azure_account_key_env_var.", json_schema_extra={"ui:widget": "env_var"})
    azure_sas_token_env_var: Optional[str] = Field(default=None, description="Env var holding an Azure SAS token (with or without the leading '?'); pair with azure_account_name_env_var.", json_schema_extra={"ui:widget": "env_var"})
    azure_tenant_id_env_var: Optional[str] = Field(default=None, description="Service principal: env var holding the Entra ID (Azure AD) tenant id. Set together with azure_client_id_env_var and azure_client_secret_env_var.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_id_env_var: Optional[str] = Field(default=None, description="Service principal: env var holding the application (client) id.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_secret_env_var: Optional[str] = Field(default=None, description="Service principal: env var holding the client secret.", json_schema_extra={"ui:widget": "env_var"})
    s3_access_key_id_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS access key id, used for s3:// paths (ambient AWS credentials apply when unset). Overrides a 'key' in storage_options.", json_schema_extra={"ui:widget": "env_var"})
    s3_secret_access_key_env_var: Optional[str] = Field(default=None, description="Env var holding the AWS secret access key, used for s3:// paths.", json_schema_extra={"ui:widget": "env_var"})
    s3_session_token_env_var: Optional[str] = Field(default=None, description="Optional env var holding an AWS session token (temporary credentials), used for s3:// paths.", json_schema_extra={"ui:widget": "env_var"})

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys (e.g. the copy that must finish before its source files are removed).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level).")
    timeout_seconds: Optional[float] = Field(default=None, description="Fail the step if listing and deleting haven't finished after this many seconds (bounds the step's wait; the underlying call may keep running).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @model_validator(mode="after")
    def _validate(self):
        if not self.path:
            raise ValueError("FsspecDeleteAssetComponent: path is required.")
        for name in ("modified_after", "modified_before"):
            value = getattr(self, name)
            if value:
                try:
                    _parse_utc(value)
                except ValueError:
                    raise ValueError(f"FsspecDeleteAssetComponent: {name}={value!r} is not an ISO-8601 date/datetime.") from None
        sp = [self.azure_tenant_id_env_var, self.azure_client_id_env_var, self.azure_client_secret_env_var]
        if any(sp) and not all(sp):
            raise ValueError("FsspecDeleteAssetComponent: a service principal needs all of azure_tenant_id_env_var, azure_client_id_env_var and azure_client_secret_env_var.")
        if self.paths and self.paths_asset_key:
            raise ValueError("FsspecDeleteAssetComponent: set at most one of paths or paths_asset_key.")
        if (self.paths or self.paths_asset_key) and (self.wildcard or self.recursive):
            raise ValueError("FsspecDeleteAssetComponent: wildcard / recursive select files by pattern; leave them unset with paths / paths_asset_key.")
        if self.remove_root_folder_if_empty and not self.remove_empty_folders:
            raise ValueError("FsspecDeleteAssetComponent: remove_root_folder_if_empty requires remove_empty_folders.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Delete Files (fsspec)", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()],
            )

        ins = None
        if component.paths_asset_key:
            ins = {"_paths_upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(component.paths_asset_key))}

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            ins=ins,
            description=component.description or f"Delete {component.wildcard or 'files'} under {component.path}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else {"fsspec"},
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _fsspec_delete(context: dg.AssetExecutionContext, **upstream) -> dg.MaterializeResult:
            listed = None
            if component.paths:
                listed = list(component.paths)
            elif component.paths_asset_key:
                listed = _listed_entries(upstream.get("_paths_upstream"), component.paths_column)

            def _do():
                import fsspec

                fs, root = fsspec.core.url_to_fs(component.path, **_storage_options(component, component.path))
                after, before = _parse_utc(component.modified_after), _parse_utc(component.modified_before)
                if listed is not None:
                    selected = _select_listed(fs, root, listed, after, before)
                    if selected["missing"]:
                        context.log.info(f"{len(selected['missing'])} listed file(s) don't exist: {selected['missing'][:20]}")
                        if component.fail_if_missing:
                            raise dg.Failure(description=f"FsspecDeleteAssetComponent: these listed files don't exist and fail_if_missing is true: {selected['missing'][:50]}")
                else:
                    selected = _select_files(fs, root, component.wildcard, component.recursive, after, before)
                files = selected["files"]
                if not files and component.fail_if_missing:
                    raise dg.Failure(description=f"FsspecDeleteAssetComponent: nothing to delete under {component.path!r} (wildcard={component.wildcard!r}) and fail_if_missing is true.")
                folders: List[str] = []
                if component.remove_empty_folders and files:
                    folders = _plan_folder_removal(fs, root, files, component.remove_root_folder_if_empty)
                selected["folders"] = folders
                if component.dry_run:
                    for f in files:
                        context.log.info(f"[dry_run] would delete {f}")
                    for d in folders:
                        context.log.info(f"[dry_run] would remove empty folder {d}")
                else:
                    for f in files:
                        fs.rm_file(f) if hasattr(fs, "rm_file") else fs.rm(f)
                    context.log.info(f"Deleted {len(files)} file(s) under {component.path}")
                    for d in folders:
                        _remove_folder(fs, d)
                    if folders:
                        context.log.info(f"Removed {len(folders)} empty folder(s) under {component.path}")
                return selected

            selected = _run_with_timeout(_do, component.timeout_seconds)
            files = selected["files"]
            metadata = {
                "path": dg.MetadataValue.text(component.path),
                "deleted_count": dg.MetadataValue.int(0 if component.dry_run else len(files)),
                "files": dg.MetadataValue.json(files[:500]),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
            }
            if component.dry_run:
                metadata["would_delete_count"] = dg.MetadataValue.int(len(files))
            if component.remove_empty_folders:
                metadata["folders_removed"] = dg.MetadataValue.json(selected["folders"][:500])
                metadata["folders_removed_count"] = dg.MetadataValue.int(0 if component.dry_run else len(selected["folders"]))
                if component.dry_run:
                    metadata["would_remove_folders_count"] = dg.MetadataValue.int(len(selected["folders"]))
            if listed is not None:
                metadata["listed_count"] = dg.MetadataValue.int(len(listed))
                metadata["missing"] = dg.MetadataValue.json(selected["missing"][:500])
            if component.modified_after or component.modified_before:
                metadata["skipped_by_modified"] = dg.MetadataValue.int(selected["skipped_by_modified"])
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_fsspec_delete])
