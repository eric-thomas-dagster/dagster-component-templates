"""AdlsResourceComponent -- a saved Azure Data Lake Storage Gen2 connection other
components' `resource_key` fields can reference (e.g. `adls_ingestion`), the same
role `sftp_resource`/`s3_bucket_resource`/`gcs_bucket_resource` already play for
their own sources.

Four authentication methods, tried in this order (matching `adls_ingestion`'s own
inline-auth fallback chain exactly, for consistency across the two ways to configure
ADLS access in this repo): `connection_string_env_var` (primary, via
`DataLakeServiceClient.from_connection_string`) > `account_key_env_var` (paired with
`storage_account_name`, via `azure.core.credentials.AzureNamedKeyCredential`) >
`sas_token_env_var` (via `azure.core.credentials.AzureSasCredential`) > service
principal (`tenant_id_env_var`/`client_id_env_var`/`client_secret_env_var`, via
`azure.identity.ClientSecretCredential`) -- falling back to `DefaultAzureCredential()`
when none of the above are set (managed identity, Azure CLI, etc.).
"""
from typing import Optional

import dagster as dg
from pydantic import Field


def _require_env(name: str) -> str:
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


class AdlsResource(dg.ConfigurableResource):
    """An ADLS Gen2 `DataLakeServiceClient`, injectable into any op or asset.

    ```python
    @dg.asset
    def my_asset(adls_resource: AdlsResource):
        client = adls_resource.get_client()
        fs_client = client.get_file_system_client("my-container")
    ```
    """

    storage_account_name: str = ""
    connection_string_env_var: str = ""
    account_key_env_var: str = ""
    sas_token_env_var: str = ""
    tenant_id_env_var: str = ""
    client_id_env_var: str = ""
    client_secret_env_var: str = ""

    def _connect(self, client_class, service: str):
        """A client of one storage service, from the first login that is filled in: connection string, account key,
        SAS token, service principal, else the machine's own Azure login."""
        if self.connection_string_env_var:
            return client_class.from_connection_string(_require_env(self.connection_string_env_var))

        if self.account_key_env_var:
            from azure.core.credentials import AzureNamedKeyCredential
            credential = AzureNamedKeyCredential(self.storage_account_name, _require_env(self.account_key_env_var))
        elif self.sas_token_env_var:
            from azure.core.credentials import AzureSasCredential
            credential = AzureSasCredential(_require_env(self.sas_token_env_var))
        elif self.tenant_id_env_var and self.client_id_env_var and self.client_secret_env_var:
            from azure.identity import ClientSecretCredential
            credential = ClientSecretCredential(
                tenant_id=_require_env(self.tenant_id_env_var),
                client_id=_require_env(self.client_id_env_var),
                client_secret=_require_env(self.client_secret_env_var),
            )
        else:
            from azure.identity import DefaultAzureCredential
            credential = DefaultAzureCredential()
        address = "endpoint" if service == "table" else "account_url"  # the tables library has its own name for it
        return client_class(**{address: f"https://{self.storage_account_name}.{service}.core.windows.net"}, credential=credential)

    def get_client(self):
        """Files and folders (Data Lake Storage Gen2): a DataLakeServiceClient."""
        from azure.storage.filedatalake import DataLakeServiceClient
        return self._connect(DataLakeServiceClient, "dfs")

    def get_blob_client(self):
        """Blobs: a BlobServiceClient."""
        from azure.storage.blob import BlobServiceClient
        return self._connect(BlobServiceClient, "blob")

    def get_table_client(self):
        """Tables: a TableServiceClient (needs azure-data-tables)."""
        from azure.data.tables import TableServiceClient
        return self._connect(TableServiceClient, "table")

    def get_queue_client(self):
        """Queues: a QueueServiceClient (needs azure-storage-queue)."""
        from azure.storage.queue import QueueServiceClient
        return self._connect(QueueServiceClient, "queue")


class AdlsResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an AdlsResource (one saved Azure storage connection, for files, blobs, tables and
    queues) for use by other components via `resource_key` -- e.g. `adls_ingestion`'s own `resource_key` field.

    ```yaml
    type: dagster_community_components.AdlsResourceComponent
    attributes:
      resource_key: adls_resource
      storage_account_name: mydatalake
      connection_string_env_var: AZURE_STORAGE_CONNECTION_STRING
    ```
    """

    resource_key: str = Field(default="adls_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    storage_account_name: Optional[str] = Field(default=None, description="Azure Storage account name (e.g. 'mydatalake'). Required unless connection_string_env_var is set.")
    connection_string_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the storage account connection string. Tried first. If unset, falls through account_key_env_var / sas_token_env_var / service-principal fields / DefaultAzureCredential, in that order.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    account_key_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the storage account access key, used with storage_account_name via AzureNamedKeyCredential. Tried after connection_string_env_var.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    sas_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a SAS token, used via AzureSasCredential. Tried after account_key_env_var.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    tenant_id_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the Entra tenant ID for service-principal auth (with client_id_env_var + client_secret_env_var, via ClientSecretCredential). Tried after sas_token_env_var; falls back to DefaultAzureCredential if any of the three service-principal fields is unset.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    client_id_env_var: Optional[str] = Field(default=None, description="Env var holding the Entra application (service principal) client ID. See tenant_id_env_var.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="Env var holding the Entra application (service principal) client secret. See tenant_id_env_var.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="ADLS Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = AdlsResource(
            storage_account_name=self.storage_account_name or "",
            connection_string_env_var=self.connection_string_env_var or "",
            account_key_env_var=self.account_key_env_var or "",
            sas_token_env_var=self.sas_token_env_var or "",
            tenant_id_env_var=self.tenant_id_env_var or "",
            client_id_env_var=self.client_id_env_var or "",
            client_secret_env_var=self.client_secret_env_var or "",
        )
        return dg.Definitions(resources={self.resource_key: resource})
