"""FtpTransferAssetComponent.

Send, receive or delete files over FTP / FTPS / SFTP as a Dagster asset, through the registry's existing
`ftp_resource` (`FTPResource`, stdlib `ftplib`) or `sftp_resource` (`SFTPResource`, paramiko) -- the SSIS FTP Task (`Send files`, `Receive files`,
`Delete remote files`) and Airflow's `FTPFileTransmitOperator` and `SFTPOperator`. Wildcards (`*`, `?`, `[...]`) in the
last part of the source path transfer every matching file (an mget / mput), `overwrite` decides what
happens when the destination file already exists, `transfer_mode: ascii` is the FTP ASCII transfer
type (line endings converted), and `dry_run` logs the plan without connecting.

The destination is always a directory (SSIS's convention): `send` copies local_path's file(s) into
the remote directory remote_dir; `receive` copies remote_path's file(s) into the local directory
local_dir. Credentials, host, TLS and passive mode live on the ftp_resource.
"""
import fnmatch
import posixpath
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


_WILDCARD_CHARS = set("*?[")


def _has_wildcard(name: str) -> bool:
    return any(c in _WILDCARD_CHARS for c in name)


class FtpTransferAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Send / receive / delete files over FTP, FTPS or SFTP as a Dagster asset."""

    asset_name: str = Field(description="Dagster asset key.")
    resource_key: str = Field(
        default="ftp_resource",
        description="The saved connection to use: an FTP Resource or an SFTP Resource. Address and login come from it.",
    )
    operation: Literal["send", "receive", "delete_remote"] = Field(
        description=(
            "'send': upload local_path's file(s) into the remote directory remote_dir. 'receive': download "
            "remote_path's file(s) into the local directory local_dir. 'delete_remote': delete remote_path's "
            "file(s) on the server."
        ),
    )
    local_path: Optional[str] = Field(
        default=None,
        description="operation='send' only (required then): the local file to upload, or a wildcard in its last part (e.g. '/data/out/*.csv') for every matching file.",
    )
    remote_dir: Optional[str] = Field(
        default=None,
        description="operation='send' only (required then): the remote directory the file(s) are uploaded into (e.g. '/inbound').",
    )
    remote_path: Optional[str] = Field(
        default=None,
        description="operation='receive' / 'delete_remote' only (required then): the remote file, or a wildcard in its last part (e.g. '/outbound/orders_*.csv') for every matching file in that directory.",
    )
    local_dir: Optional[str] = Field(
        default=None,
        description="operation='receive' only (required then): the local directory the file(s) are downloaded into (created if missing).",
    )
    overwrite: bool = Field(
        default=False,
        description="If false (default, SSIS's OverwriteDestination default), the asset fails before transferring anything when a destination file already exists. If true, existing files are replaced.",
    )
    transfer_mode: Literal["binary", "ascii"] = Field(
        default="binary",
        description=(
            "'binary' (default): bytes are transferred unchanged (TYPE I). 'ascii': the FTP ASCII transfer type "
            "(TYPE A) -- send converts local line endings to CRLF on the wire; receive writes each line with "
            "`newline`. For text files only."
        ),
    )
    newline: Literal["lf", "crlf"] = Field(
        default="lf",
        description="transfer_mode='ascii' with operation='receive' only: the line ending written to the local files -- 'lf' (default) or 'crlf'.",
    )
    fail_if_no_files: bool = Field(
        default=False,
        description="A wildcard that matches no file: false (default) materializes with files: 0; true fails the run. A path without a wildcard that does not exist always fails.",
    )
    dry_run: bool = Field(
        default=False,
        description="Log the planned operation (paths, wildcard, overwrite, mode) and materialize with dry_run: true -- no connection is made, nothing is listed, transferred or deleted.",
    )

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Default ['ftp'].")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
    )
    pool: Optional[str] = Field(
        default=None,
        description="Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name), e.g. to cap concurrent sessions on one FTP server. The slot count is configured at the deployment level, not here.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=(), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_operation_fields(self):
        required = {
            "send": ("local_path", "remote_dir"),
            "receive": ("remote_path", "local_dir"),
            "delete_remote": ("remote_path",),
        }[self.operation]
        for name in required:
            if not getattr(self, name):
                raise ValueError(f"FtpTransferAssetComponent: operation={self.operation!r} requires `{name}`.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="FTP Transfer Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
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
            description=component.description or f"FTP {component.operation}",
            group_name=component.group_name,
            deps=[dg.AssetKey.from_user_string(k) for k in (component.deps or [])],
            owners=component.owners or None,
            tags=component.asset_tags or None,
            kinds=set(component.kinds or ["ftp"]),
            retry_policy=_retry_policy,
            pool=component.pool,
            # dry_run never connects, so it needs no resource either.
            required_resource_keys=set() if component.dry_run else {component.resource_key},
        )
        def _ftp_transfer(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            plan = _describe(component)
            if component.dry_run:
                context.log.info(f"[dry_run] ftp {plan} -- not connecting.")
                return dg.MaterializeResult(metadata={
                    "operation": dg.MetadataValue.text(component.operation),
                    "plan": dg.MetadataValue.text(plan),
                    "dry_run": dg.MetadataValue.bool(True),
                })
            ftp = getattr(context.resources, component.resource_key)
            if hasattr(ftp, "_connect"):
                conn = ftp._connect()  # FTPResource's ftplib connection (TLS/passive already applied)
            elif hasattr(ftp, "get_client"):
                conn = _SftpConnection(ftp.get_client())
            else:
                raise ValueError(
                    f"ftp_transfer_asset: resource {component.resource_key!r} ({type(ftp).__name__}) is neither an "
                    "FTP connection (ftp_resource) nor an SFTP one (sftp_resource)."
                )
            try:
                files, total = _run(component, conn, context)
            finally:
                try:
                    conn.quit()
                except Exception:  # noqa: BLE001
                    conn.close()
            context.log.info(f"ftp {component.operation}: {len(files)} file(s), {total} bytes")
            metadata = {
                "operation": dg.MetadataValue.text(component.operation),
                "files": dg.MetadataValue.json(files),
                "file_count": dg.MetadataValue.int(len(files)),
                "transfer_mode": dg.MetadataValue.text(component.transfer_mode),
                "dry_run": dg.MetadataValue.bool(False),
            }
            if component.operation != "delete_remote":
                metadata["bytes_transferred"] = dg.MetadataValue.int(total)
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_ftp_transfer])


class _SftpConnection:
    """An SFTP client behind the few ftplib calls this component makes."""

    encoding = "utf-8"

    def __init__(self, client):
        self._client = client

    def mlsd(self, directory):
        import stat

        return [(a.filename, {"type": "dir" if stat.S_ISDIR(a.st_mode or 0) else "file"}) for a in self._client.listdir_attr(directory)]

    def nlst(self, directory):
        return self._client.listdir(directory)

    def size(self, path):
        import ftplib

        try:
            return self._client.stat(path).st_size
        except FileNotFoundError as e:
            raise ftplib.error_perm(f"550 {path}: {e}") from e

    def delete(self, path):
        self._client.remove(path)

    def retrbinary(self, command, write):
        with self._client.open(command.split(" ", 1)[1], "rb") as fh:
            fh.prefetch()
            while chunk := fh.read(262144):
                write(chunk)

    def retrlines(self, command, each):
        with self._client.open(command.split(" ", 1)[1], "rb") as fh:
            for line in fh:
                each(line.decode(self.encoding).rstrip("\r\n"))

    def storbinary(self, command, fh):
        self._client.putfo(fh, command.split(" ", 1)[1])

    def storlines(self, command, fh):  # SFTP has no text mode: FTP's sends lines ending in CR LF, servers store their own
        import io

        self._client.putfo(io.BytesIO(fh.read().replace(b"\r\n", b"\n")), command.split(" ", 1)[1])

    def quit(self):
        channel = self._client.get_channel()
        transport = channel.get_transport() if channel is not None else None
        self._client.close()
        if transport is not None:
            transport.close()

    close = quit


def _describe(component) -> str:
    if component.operation == "send":
        return f"send {component.local_path} -> {component.remote_dir} (overwrite={component.overwrite}, {component.transfer_mode})"
    if component.operation == "receive":
        return f"receive {component.remote_path} -> {component.local_dir} (overwrite={component.overwrite}, {component.transfer_mode})"
    return f"delete_remote {component.remote_path}"


def _remote_files(conn, remote_path: str, fail_if_no_files: bool) -> List[str]:
    """Remote file paths for remote_path: the path itself, or every FILE in its directory whose name
    matches the wildcard in its last part."""
    import ftplib

    directory, pattern = posixpath.split(remote_path)
    if not _has_wildcard(pattern):
        return [remote_path]
    names = None
    try:  # MLSD tells files from directories
        names = [n for n, facts in conn.mlsd(directory or ".") if facts.get("type", "file") == "file"]
    except (ftplib.error_perm, ftplib.error_reply, ftplib.error_temp, AttributeError):
        try:
            names = [posixpath.basename(n.rstrip("/")) for n in conn.nlst(directory or ".")]
        except ftplib.error_perm:  # some servers answer 550 for an empty directory
            names = []
    matched = sorted(n for n in names if n not in (".", "..") and fnmatch.fnmatchcase(n, pattern))
    if not matched and fail_if_no_files:
        raise dg.Failure(description=f"FtpTransferAssetComponent: no remote file matches {remote_path!r}.")
    return [posixpath.join(directory, n) if directory else n for n in matched]


def _local_files(local_path: str, fail_if_no_files: bool) -> List[str]:
    import glob
    import os

    if not _has_wildcard(os.path.basename(local_path)):
        if not os.path.isfile(local_path):
            raise dg.Failure(description=f"FtpTransferAssetComponent: local file {local_path!r} does not exist.")
        return [local_path]
    matched = sorted(p for p in glob.glob(local_path) if os.path.isfile(p))
    if not matched and fail_if_no_files:
        raise dg.Failure(description=f"FtpTransferAssetComponent: no local file matches {local_path!r}.")
    return matched


def _remote_exists(conn, path: str) -> bool:
    import ftplib

    try:
        conn.size(path)
        return True
    except (ftplib.error_perm, ftplib.error_reply, ftplib.error_temp):
        pass
    directory, name = posixpath.split(path)
    try:
        return name in [posixpath.basename(n.rstrip("/")) for n in conn.nlst(directory or ".")]
    except ftplib.error_perm:
        return False


def _run(component, conn, context):
    """Returns (file names transferred/deleted, bytes transferred)."""
    import os

    if component.operation == "delete_remote":
        targets = _remote_files(conn, component.remote_path, component.fail_if_no_files)
        for path in targets:
            conn.delete(path)
            context.log.info(f"deleted remote {path}")
        return [posixpath.basename(p) for p in targets], 0

    if component.operation == "receive":
        sources = _remote_files(conn, component.remote_path, component.fail_if_no_files)
        os.makedirs(component.local_dir, exist_ok=True)
        plan = [(src, os.path.join(component.local_dir, posixpath.basename(src))) for src in sources]
        if not component.overwrite:
            existing = [dst for _src, dst in plan if os.path.exists(dst)]
            if existing:
                raise dg.Failure(description=f"FtpTransferAssetComponent: overwrite=false and these local files already exist: {existing}")
        total = 0
        newline = "\r\n" if component.newline == "crlf" else "\n"
        for src, dst in plan:
            if component.transfer_mode == "ascii":
                with open(dst, "w", encoding=getattr(conn, "encoding", None) or "utf-8", newline="") as fh:
                    conn.retrlines(f"RETR {src}", lambda line: fh.write(line + newline))
                total += os.path.getsize(dst)
            else:
                with open(dst, "wb") as fh:
                    conn.retrbinary(f"RETR {src}", fh.write)
                total += os.path.getsize(dst)
            context.log.info(f"received {src} -> {dst}")
        return [posixpath.basename(s) for s, _d in plan], total

    # send
    sources = _local_files(component.local_path, component.fail_if_no_files)
    remote_dir = component.remote_dir.rstrip("/") or "/"
    plan = [(src, posixpath.join(remote_dir, os.path.basename(src))) for src in sources]
    if not component.overwrite:
        existing = [dst for _src, dst in plan if _remote_exists(conn, dst)]
        if existing:
            raise dg.Failure(description=f"FtpTransferAssetComponent: overwrite=false and these remote files already exist: {existing}")
    total = 0
    for src, dst in plan:
        with open(src, "rb") as fh:
            if component.transfer_mode == "ascii":
                conn.storlines(f"STOR {dst}", fh)
            else:
                conn.storbinary(f"STOR {dst}", fh)
        total += os.path.getsize(src)
        context.log.info(f"sent {src} -> {dst}")
    return [os.path.basename(s) for s, _d in plan], total
