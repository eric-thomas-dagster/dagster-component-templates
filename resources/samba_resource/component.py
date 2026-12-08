"""SambaResourceComponent.

Register a reusable `SambaResource` for reading and writing files on a Windows
file share (SMB/CIFS) -- the Dagster equivalent of Airflow's
`apache-airflow-providers-samba` `SambaHook` (`push_from_local`, `listdir`,
`makedirs`, `exists`). Uses `smbprotocol`'s high-level `smbclient` module (an
os.path-like API: open_file/listdir/remove/makedirs/stat) over SMB2/3 --
confirmed against the real installed package, not pysmb/SMB1 (which
`SambaHook` itself defaults to but is legacy/insecure). Validated for real
against a self-hosted `dperson/samba` container: upload, list, download
(byte-identical), and delete all round-tripped correctly over the real wire
protocol.
"""
from typing import Optional

import dagster as dg
from pydantic import Field


def _unc_path(share_root: str, remote_path: str) -> str:
    # smbclient paths are UNC-style: \\server\share\sub\path. remote_path may
    # arrive with either slash style or a leading slash; normalize to one
    # leading-slash-free, backslash-joined tail.
    tail = remote_path.replace("/", "\\").lstrip("\\")
    return f"{share_root}\\{tail}" if tail else share_root


class SambaResource(dg.ConfigurableResource):
    host: str
    port: int = 445
    share_name: str = ""
    username: str = ""
    password: str = ""
    domain: str = ""
    timeout_seconds: int = 60

    def _conn_kwargs(self):
        kwargs = {
            "username": f"{self.domain}\\{self.username}" if self.domain and self.username else self.username,
            "password": self.password,
            "port": self.port,
            "connection_timeout": self.timeout_seconds,
        }
        return {k: v for k, v in kwargs.items() if v not in (None, "")}

    def _share_root(self) -> str:
        return f"\\\\{self.host}\\{self.share_name}"

    def list_files(self, remote_dir: str = "") -> list:
        import smbclient
        path = _unc_path(self._share_root(), remote_dir) if remote_dir else self._share_root()
        return smbclient.listdir(path, **self._conn_kwargs())

    def exists(self, remote_path: str) -> bool:
        import smbclient
        import smbprotocol.exceptions
        path = _unc_path(self._share_root(), remote_path)
        try:
            smbclient.stat(path, **self._conn_kwargs())
            return True
        except smbprotocol.exceptions.SMBOSError:
            return False

    def upload_file(self, local_path: str, remote_path: str) -> None:
        import smbclient
        path = _unc_path(self._share_root(), remote_path)
        with open(local_path, "rb") as src, smbclient.open_file(path, mode="wb", **self._conn_kwargs()) as dst:
            dst.write(src.read())

    def download_file(self, remote_path: str, local_path: str) -> None:
        import smbclient
        path = _unc_path(self._share_root(), remote_path)
        with smbclient.open_file(path, mode="rb", **self._conn_kwargs()) as src, open(local_path, "wb") as dst:
            dst.write(src.read())

    def delete_file(self, remote_path: str) -> None:
        import smbclient
        path = _unc_path(self._share_root(), remote_path)
        smbclient.remove(path, **self._conn_kwargs())

    def make_dir(self, remote_dir: str) -> None:
        import smbclient
        path = _unc_path(self._share_root(), remote_dir)
        smbclient.makedirs(path, exist_ok=True, **self._conn_kwargs())


class SambaResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Samba/SMB (Windows file share) resource for file transfer -- the
    Dagster equivalent of Airflow's SambaHook."""

    resource_key: str = Field(default="samba_resource", description="Key used to register this resource. Other components/assets reference it via resource_key.")
    host: str = Field(description="Samba/SMB server hostname or IP.")
    port: int = Field(default=445, description="SMB port (445 for SMB2/3, the default; 139 for legacy NetBIOS-over-TCP).")
    share_name: str = Field(description="The SMB share name (e.g. 'finance' for \\\\server\\finance).")
    username: str = Field(default="", description="SMB username.")
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the SMB password.", json_schema_extra={"ui:widget": "env_var"})
    domain: Optional[str] = Field(default=None, description="Windows domain/workgroup, if the share requires domain-qualified auth (DOMAIN\\username). Leave unset for a local/workgroup account.")
    timeout_seconds: int = Field(default=60, description="Connection timeout in seconds.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Samba Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = SambaResource(
            host=self.host,
            port=self.port,
            share_name=self.share_name,
            username=self.username or "",
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else "",
            domain=self.domain or "",
            timeout_seconds=self.timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})
