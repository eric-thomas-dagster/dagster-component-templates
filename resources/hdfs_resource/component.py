"""HDFS Resource component.

Talks to Hadoop HDFS via its WebHDFS REST API (confirmed against Apache's own
WebHDFS.html reference) rather than a native Hadoop client library -- this is the
same mechanism Airflow's own `WebHDFSHook` has historically used, and needs nothing
beyond `requests` (no JVM, no native `libhdfs`, no `hdfs3`/`pyarrow` HDFS driver).

Two real WebHDFS quirks this resource handles, both confirmed against the real
reference doc and a live cluster, not guessed:
  - OPEN (read) and CREATE (write) are two-step: the NameNode replies with a 307
    redirect (or, with `noredirect=true`, a 200 JSON body containing a `Location`
    key) pointing at the DataNode that actually holds/will hold the data. This
    resource always passes `noredirect=true` and follows the returned `Location`
    itself, rather than relying on `requests`' automatic redirect-following, since
    CREATE's step 1 must be a bodyless PUT and step 2 a PUT WITH the file body to a
    *different* URL -- an auto-followed redirect would replay the same (bodyless)
    request against the datanode instead.
  - MKDIRS/DELETE/RENAME return `{"boolean": true/false}`, not an HTTP error code,
    for an unsuccessful-but-not-exceptional outcome (e.g. deleting a path that
    doesn't exist returns `{"boolean": false}` with a 200, not a 404).
"""
from typing import Optional

import dagster as dg
from pydantic import Field


class HDFSResource(dg.ConfigurableResource):
    webhdfs_url: str
    username: str = ""
    timeout_seconds: int = 30

    def _url(self, hdfs_path: str, op: str, **params) -> str:
        import urllib.parse

        if not hdfs_path.startswith("/"):
            hdfs_path = "/" + hdfs_path
        query = {"op": op}
        if self.username:
            query["user.name"] = self.username
        query.update(params)
        return f"{self.webhdfs_url.rstrip('/')}/webhdfs/v1{hdfs_path}?{urllib.parse.urlencode(query)}"

    def list_files(self, hdfs_path: str) -> list:
        """Returns a list of dicts (WebHDFS's own FileStatus shape) for each entry
        under hdfs_path. Raises for a path that doesn't exist (FileNotFoundException,
        surfaced as a non-200 by WebHDFS)."""
        import requests

        resp = requests.get(self._url(hdfs_path, "LISTSTATUS"), timeout=self.timeout_seconds)
        resp.raise_for_status()
        return resp.json()["FileStatuses"]["FileStatus"]

    def file_exists(self, hdfs_path: str) -> bool:
        import requests

        resp = requests.get(self._url(hdfs_path, "GETFILESTATUS"), timeout=self.timeout_seconds)
        if resp.status_code == 404:
            return False
        resp.raise_for_status()
        return True

    def make_dir(self, hdfs_path: str, permission: Optional[str] = None) -> bool:
        import requests

        params = {"permission": permission} if permission else {}
        resp = requests.put(self._url(hdfs_path, "MKDIRS", **params), timeout=self.timeout_seconds)
        resp.raise_for_status()
        return resp.json()["boolean"]

    def delete_file(self, hdfs_path: str, recursive: bool = False) -> bool:
        import requests

        resp = requests.delete(
            self._url(hdfs_path, "DELETE", recursive=str(recursive).lower()), timeout=self.timeout_seconds
        )
        resp.raise_for_status()
        return resp.json()["boolean"]

    def download_file(self, hdfs_path: str, local_path: str) -> None:
        """Real two-step OPEN: NameNode (noredirect=true) returns {"Location": <datanode url>},
        then the actual bytes are read from that datanode URL -- not from the NameNode."""
        import requests

        resp = requests.get(
            self._url(hdfs_path, "OPEN", **{"noredirect": "true"}), timeout=self.timeout_seconds, allow_redirects=False
        )
        resp.raise_for_status()
        datanode_url = resp.json()["Location"]
        data_resp = requests.get(datanode_url, timeout=self.timeout_seconds)
        data_resp.raise_for_status()
        with open(local_path, "wb") as f:
            f.write(data_resp.content)

    def upload_file(self, local_path: str, hdfs_path: str, overwrite: bool = True) -> None:
        """Real two-step CREATE: step 1 is a bodyless PUT to the NameNode
        (noredirect=true) which returns {"Location": <datanode url>}; step 2 PUTs the
        actual file bytes to that datanode URL. A plain requests.put with
        allow_redirects=True would replay the FIRST (bodyless) request against the
        datanode instead of sending the file -- confirmed against the real WebHDFS
        CREATE two-step flow, this is why noredirect+explicit second PUT is used."""
        import requests

        resp = requests.put(
            self._url(hdfs_path, "CREATE", **{"noredirect": "true", "overwrite": str(overwrite).lower()}),
            timeout=self.timeout_seconds,
            allow_redirects=False,
        )
        resp.raise_for_status()
        datanode_url = resp.json()["Location"]
        with open(local_path, "rb") as f:
            data_resp = requests.put(datanode_url, data=f, timeout=self.timeout_seconds)
        data_resp.raise_for_status()


class HDFSResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an HDFS resource for reading and writing files over WebHDFS -- the
    Dagster equivalent of Airflow's `apache-airflow-providers-apache-hdfs`
    (`WebHDFSHook`). Common in on-prem/legacy Hadoop shops migrating off Airflow."""

    resource_key: str = Field(default="hdfs_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    webhdfs_url: Optional[str] = Field(default=None, description="Base URL of the HDFS NameNode's WebHDFS endpoint, e.g. 'http://namenode:9870'. Set this OR webhdfs_url_env_var.")
    webhdfs_url_env_var: Optional[str] = Field(default=None, description="Env var holding the WebHDFS base URL. Set this OR webhdfs_url.", json_schema_extra={"ui:widget": "env_var"})
    username: Optional[str] = Field(
        default=None,
        description="HDFS user to act as, sent as the 'user.name' query parameter (WebHDFS's own simple-auth mechanism -- NOT a real password-checked login; any string is accepted when the cluster has security/Kerberos off, which is the common case for a dev/test cluster). Leave unset to use WebHDFS's default web user.",
    )
    timeout_seconds: int = Field(default=30, description="HTTP request timeout in seconds for every call this resource makes.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="HDFS Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        url = self.webhdfs_url if self.webhdfs_url else (dg.EnvVar(self.webhdfs_url_env_var) if self.webhdfs_url_env_var else "")
        resource = HDFSResource(
            webhdfs_url=url,
            username=self.username or "",
            timeout_seconds=self.timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})
