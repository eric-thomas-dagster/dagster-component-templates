"""FTP Resource component.

Plain/legacy FTP (RFC 959), the Airflow `apache-airflow-providers-ftp` analog
(`FTPHook`/`FTPSHook`). Distinct from `sftp_resource` (SFTP runs entirely over
SSH; FTP/FTPS is its own older protocol with a separate control+data channel
model) -- kept as a separate component since some legacy DAGs specifically
use `FTPHook`, not SFTP.

Uses only the Python stdlib `ftplib` -- no extra pip dependency. Plain FTP
sends the username/password and all data in cleartext; `use_tls=True` (FTPS,
`ftplib.FTP_TLS`) is supported and should be preferred whenever the server
offers it. Passive mode (`passive_mode=True`, the default) works through NAT/
firewalls without extra server-side port configuration; active mode requires
the client to be reachable back from the server, rarely viable from inside a
Dagster run's network, so it is opt-in only.
"""
from typing import List, Optional

import dagster as dg
from pydantic import Field


class FTPResource(dg.ConfigurableResource):
    resource_key: str = "ftp_resource"
    host: str
    port: int = 21
    username: str = ""
    password: str = ""
    use_tls: bool = False
    passive_mode: bool = True
    timeout_seconds: int = 30

    def _connect(self):
        import ftplib

        cls = ftplib.FTP_TLS if self.use_tls else ftplib.FTP
        conn = cls()
        conn.connect(self.host, self.port, timeout=self.timeout_seconds)
        conn.login(self.username, self.password)
        if self.use_tls:
            conn.prot_p()
        conn.set_pasv(self.passive_mode)
        return conn

    def list_files(self, remote_dir: str = ".") -> List[str]:
        """Equivalent of `FTPHook.list_directory`."""
        conn = self._connect()
        try:
            return conn.nlst(remote_dir)
        finally:
            conn.quit()

    def download_file(self, remote_path: str, local_path: str) -> None:
        """Equivalent of `FTPHook.retrieve_file`."""
        conn = self._connect()
        try:
            with open(local_path, "wb") as f:
                conn.retrbinary(f"RETR {remote_path}", f.write)
        finally:
            conn.quit()

    def upload_file(self, local_path: str, remote_path: str) -> None:
        """Equivalent of `FTPHook.store_file`."""
        conn = self._connect()
        try:
            with open(local_path, "rb") as f:
                conn.storbinary(f"STOR {remote_path}", f)
        finally:
            conn.quit()

    def delete_file(self, remote_path: str) -> None:
        conn = self._connect()
        try:
            conn.delete(remote_path)
        finally:
            conn.quit()

    def file_exists(self, remote_path: str) -> bool:
        """Equivalent of `FTPHook.path_exists`. Uses SIZE (most servers) and
        falls back to listing the parent directory when SIZE isn't supported
        (e.g. the path is a directory)."""
        import ftplib

        conn = self._connect()
        try:
            try:
                conn.size(remote_path)
                return True
            except (ftplib.error_perm, ftplib.error_reply, ftplib.error_temp):
                import posixpath
                parent = posixpath.dirname(remote_path) or "."
                name = posixpath.basename(remote_path)
                return name in [posixpath.basename(p) for p in conn.nlst(parent)]
        finally:
            conn.quit()


class FTPResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an FTP (or FTPS) resource for reading and writing files over the legacy FTP protocol."""

    resource_key: str = Field(default="ftp_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    host: str = Field(description="FTP server hostname or IP")
    port: int = Field(default=21, description="FTP control port")
    username: Optional[str] = Field(default=None, description="FTP username")
    username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the FTP username. Set this OR username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the FTP password", json_schema_extra={"ui:widget": "env_var"})
    use_tls: bool = Field(
        default=False,
        description="Use FTPS (explicit TLS, ftplib.FTP_TLS) instead of plain FTP. Plain FTP sends credentials and data in cleartext -- prefer FTPS whenever the server supports it.",
    )
    passive_mode: bool = Field(
        default=True,
        description="Passive mode (recommended, works through NAT/firewalls without extra server config). Active mode requires the server to connect back to the client, rarely viable from a Dagster run.",
    )
    timeout_seconds: int = Field(default=30, description="Connection + command timeout in seconds.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="FTP Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = FTPResource(
            resource_key=self.resource_key,
            host=self.host,
            port=self.port,
            username=self.username or (dg.EnvVar(self.username_env_var) if self.username_env_var else ""),
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else "",
            use_tls=self.use_tls,
            passive_mode=self.passive_mode,
            timeout_seconds=self.timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})
