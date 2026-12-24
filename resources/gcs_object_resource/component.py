"""GcsObjectResourceComponent -- GCS operations as a reusable resource, injectable into any op
or asset: objects (upload, download, list, delete, exists, copy) and bucket lifecycle
(create_bucket, ensure_bucket, delete_bucket). `gcs_resource` only registers the official
`dagster-gcp` `GCSResource` (a raw client).

ensure_bucket() creates the bucket if missing and is a no-op if it already exists and is
owned by the caller. create_bucket() expects the bucket NOT to already exist and raises
(google.api_core.exceptions.Conflict) if it does. delete_bucket() is idempotent: deleting
an already-absent bucket succeeds; deleting a non-empty bucket requires force=True
(destructive, off by default).
"""
import os
from typing import List, Optional, Union

import dagster as dg
from pydantic import Field


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


class GcsObjectResource(dg.ConfigurableResource):
    """A GCS object-level client, injectable into any op or asset.

    ```python
    @dg.asset
    def my_asset(gcs_object_resource: GcsObjectResource):
        gcs_object_resource.upload("my-bucket", "path/to/obj.json", b'{"a": 1}')
        data = gcs_object_resource.download("my-bucket", "path/to/obj.json")
    ```
    """

    credentials_env_var: Optional[str] = None

    def _client(self):
        from google.cloud import storage

        if self.credentials_env_var:
            os.environ.setdefault("GOOGLE_APPLICATION_CREDENTIALS", _require_env(self.credentials_env_var))
        return storage.Client()

    def get_client(self):
        """Public alias for `_client()` -- lets this resource be used via another
        component's `resource_key` field (e.g. `gcs_monitor`/`gcs_ingestion`'s own
        documented `resource_key` contract, which calls `.get_client()`)."""
        return self._client()

    def upload(
        self,
        bucket_name: str,
        blob_name: str,
        data: Union[str, bytes],
        content_type: Optional[str] = None,
    ) -> None:
        """Upload raw string/bytes content to an object (overwrites if it already exists)."""
        client = self._client()
        blob = client.bucket(bucket_name).blob(blob_name)
        blob.upload_from_string(data, content_type=content_type or "application/octet-stream")

    def upload_file(
        self,
        bucket_name: str,
        blob_name: str,
        local_path: str,
        content_type: Optional[str] = None,
    ) -> None:
        """Upload a local file's contents to an object (overwrites if it already exists)."""
        client = self._client()
        blob = client.bucket(bucket_name).blob(blob_name)
        blob.upload_from_filename(local_path, content_type=content_type)

    def download(self, bucket_name: str, blob_name: str) -> bytes:
        """Download an object's content as bytes."""
        client = self._client()
        blob = client.bucket(bucket_name).blob(blob_name)
        return blob.download_as_bytes()

    def download_to_file(self, bucket_name: str, blob_name: str, local_path: str) -> None:
        """Download an object's content directly to a local file path."""
        client = self._client()
        blob = client.bucket(bucket_name).blob(blob_name)
        blob.download_to_filename(local_path)

    def list_objects(self, bucket_name: str, prefix: Optional[str] = None) -> List[str]:
        """List object names in a bucket, optionally filtered by prefix."""
        client = self._client()
        return [blob.name for blob in client.list_blobs(bucket_name, prefix=prefix)]

    def delete(self, bucket_name: str, blob_name: str, missing_ok: bool = True) -> bool:
        """Delete an object. Idempotent by default: deleting an already-absent object is a
        no-op (returns False) rather than raising, unless missing_ok=False.

        Returns True if an object was actually deleted, False if it didn't exist.
        """
        from google.api_core.exceptions import NotFound

        client = self._client()
        blob = client.bucket(bucket_name).blob(blob_name)
        try:
            blob.delete()
            return True
        except NotFound:
            if missing_ok:
                return False
            raise

    def exists(self, bucket_name: str, blob_name: str) -> bool:
        """Whether an object exists."""
        client = self._client()
        blob = client.bucket(bucket_name).blob(blob_name)
        return blob.exists()

    def copy(
        self,
        source_bucket: str,
        source_blob_name: str,
        dest_bucket: str,
        dest_blob_name: str,
    ) -> None:
        """Server-side copy of one object to another bucket/key -- never downloads the
        object's content. Real `google-cloud-storage` API: `Bucket.copy_blob(blob,
        destination_bucket, new_name=...)` (confirmed via
        `inspect.signature(google.cloud.storage.Bucket.copy_blob)` before writing this)."""
        client = self._client()
        src_bucket_obj = client.bucket(source_bucket)
        blob = src_bucket_obj.blob(source_blob_name)
        dst_bucket_obj = client.bucket(dest_bucket) if dest_bucket != source_bucket else src_bucket_obj
        src_bucket_obj.copy_blob(blob, dst_bucket_obj, new_name=dest_blob_name)

    def create_bucket(self, bucket_name: str, location: str = "US", storage_class: str = "STANDARD", project: Optional[str] = None) -> None:
        """Create a bucket. Raises google.api_core.exceptions.Conflict if it already exists.

        project overrides which GCP project owns/bills the bucket; omit to use the client's
        default project (from the credentials).
        """
        client = self._client()
        bucket = client.bucket(bucket_name)
        bucket.storage_class = storage_class
        client.create_bucket(bucket, location=location, project=project)

    def ensure_bucket(self, bucket_name: str, location: str = "US", storage_class: str = "STANDARD", project: Optional[str] = None) -> dict:
        """Idempotent create: a no-op if the bucket already exists and is owned by the caller.

        Returns {"already_existed": bool}.
        """
        from google.api_core.exceptions import Conflict

        client = self._client()
        bucket = client.bucket(bucket_name)
        bucket.storage_class = storage_class
        try:
            client.create_bucket(bucket, location=location, project=project)
            return {"already_existed": False}
        except Conflict:
            # A 409 doesn't say whether the name is yours or someone else's; get_bucket()
            # raises Forbidden/NotFound when it isn't ours, so only the former is swallowed.
            client.get_bucket(bucket_name)
            return {"already_existed": True}

    def delete_bucket(self, bucket_name: str, force: bool = False) -> dict:
        """Idempotent delete: deleting an already-absent bucket succeeds.

        force=True deletes every object first (Google advises against it for buckets with
        more than about 256 objects; empty larger buckets out of band).

        Returns {"existed": bool, "objects_deleted": int}.
        """
        from google.api_core.exceptions import NotFound

        client = self._client()
        deleted_objects = 0
        try:
            bucket = client.get_bucket(bucket_name)
            if force:
                blobs = list(client.list_blobs(bucket_name))
                deleted_objects = len(blobs)
                for blob in blobs:
                    blob.delete()
            bucket.delete(force=False)
            return {"existed": True, "objects_deleted": deleted_objects}
        except NotFound:
            return {"existed": False, "objects_deleted": 0}


class GcsObjectResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a GcsObjectResource (upload/download/list/delete/exists/copy for objects, and
    create_bucket/ensure_bucket/delete_bucket for buckets) for use by other components.

    ```yaml
    type: dagster_community_components.GcsObjectResourceComponent
    attributes:
      resource_key: gcs_object_resource
      credentials_env_var: GCP_SERVICE_ACCOUNT_JSON_PATH
    ```
    """

    resource_key: str = Field(default="gcs_object_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    credentials_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a path to a GCP service account JSON key file. Unset uses application-default credentials (same convention as gcs_to_database_asset's credentials_env_var).",
        json_schema_extra={"ui:widget": "env_var"},
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="GCS Object Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = GcsObjectResource(credentials_env_var=self.credentials_env_var)
        return dg.Definitions(resources={self.resource_key: resource})
