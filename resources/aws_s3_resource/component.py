"""AWS S3 Resource component.

Registers dagster-aws's S3Resource (get_client() returns a boto3 S3 client), plus bucket
lifecycle helpers on the same resource: create_bucket(), ensure_bucket() and delete_bucket().
"""
from typing import Literal, Optional
import dagster as dg
from pydantic import Field


class _S3BucketHelpers:
    """Bucket lifecycle methods shared by every S3 resource class this component registers.

    ensure_bucket() creates the bucket if missing and is a no-op if it already exists and is
    owned by the caller. create_bucket() expects the bucket NOT to already exist and raises
    (botocore.exceptions.ClientError) if it does. delete_bucket() is idempotent: deleting an
    already-absent bucket succeeds; deleting a non-empty bucket requires force=True
    (destructive, off by default). Every method takes an optional region that overrides the
    resource's region_name for that call.
    """

    def _bucket_client(self, region: Optional[str] = None):
        if not region or region == getattr(self, "region_name", None):
            return self.get_client()
        return self.model_copy(update={"region_name": region}).get_client()

    @staticmethod
    def _bucket_exists(client, bucket_name: str) -> bool:
        from botocore.exceptions import ClientError
        try:
            client.head_bucket(Bucket=bucket_name)
            return True
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            if code in ("404", "NoSuchBucket"):
                return False
            raise

    @staticmethod
    def _create_bucket_call(client, bucket_name: str, region: Optional[str]) -> None:
        """us-east-1 must not get a LocationConstraint (IllegalLocationConstraintException)."""
        if region and region != "us-east-1":
            client.create_bucket(Bucket=bucket_name, CreateBucketConfiguration={"LocationConstraint": region})
        else:
            client.create_bucket(Bucket=bucket_name)

    @staticmethod
    def _empty_bucket(client, bucket_name: str) -> int:
        """Delete every object version and delete marker so delete_bucket won't fail with BucketNotEmpty."""
        deleted = 0
        paginator = client.get_paginator("list_object_versions")
        for page in paginator.paginate(Bucket=bucket_name):
            to_delete = [{"Key": v["Key"], "VersionId": v["VersionId"]} for v in page.get("Versions", [])]
            to_delete += [{"Key": v["Key"], "VersionId": v["VersionId"]} for v in page.get("DeleteMarkers", [])]
            if to_delete:
                client.delete_objects(Bucket=bucket_name, Delete={"Objects": to_delete})
                deleted += len(to_delete)
        return deleted

    def create_bucket(self, bucket_name: str, region: Optional[str] = None) -> None:
        """Create a bucket. Raises botocore.exceptions.ClientError if it already exists."""
        client = self._bucket_client(region)
        self._create_bucket_call(client, bucket_name, region or getattr(self, "region_name", None))

    def ensure_bucket(self, bucket_name: str, region: Optional[str] = None) -> dict:
        """Idempotent create: a no-op if the bucket already exists and is owned by the caller.

        Returns {"already_existed": bool}.
        """
        from botocore.exceptions import ClientError

        client = self._bucket_client(region)
        try:
            self._create_bucket_call(client, bucket_name, region or getattr(self, "region_name", None))
            return {"already_existed": False}
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            if code == "BucketAlreadyOwnedByYou":
                return {"already_existed": True}
            if code == "BucketAlreadyExists" and self._bucket_exists(client, bucket_name):
                # us-east-1 can answer BucketAlreadyExists for a bucket you own; head_bucket confirms it.
                return {"already_existed": True}
            raise

    def delete_bucket(self, bucket_name: str, force: bool = False, region: Optional[str] = None) -> dict:
        """Idempotent delete: deleting an already-absent bucket succeeds.

        force=True empties every object/version/delete-marker first (destructive, irreversible).

        Returns {"existed": bool, "objects_deleted": int}.
        """
        client = self._bucket_client(region)
        existed = self._bucket_exists(client, bucket_name)
        deleted_objects = 0
        if existed:
            if force:
                deleted_objects = self._empty_bucket(client, bucket_name)
            client.delete_bucket(Bucket=bucket_name)
        return {"existed": existed, "objects_deleted": deleted_objects}


def _bucket_s3_resource_class():
    """dagster-aws's S3Resource plus the bucket helpers (same class name, same get_client())."""
    from dagster_aws.s3 import S3Resource as _AwsS3Resource

    class S3Resource(_S3BucketHelpers, _AwsS3Resource):
        pass

    return S3Resource


def _addressed_s3_resource_class():
    """dagster-aws's S3Resource with an S3 addressing style (path-style for MinIO, Ceph, older S3-compatible stores)."""
    import boto3
    from botocore.config import Config
    from dagster_aws.s3 import S3Resource
    from dagster_aws.s3.utils import disable_signing

    class AddressedS3Resource(_S3BucketHelpers, S3Resource):
        addressing_style: str = "auto"

        def get_client(self):
            session = boto3.session.Session(profile_name=self.profile_name)
            config = Config(retries={"max_attempts": self.max_attempts, "mode": "standard"},
                            s3={"addressing_style": self.addressing_style})
            client = session.resource("s3", region_name=self.region_name, use_ssl=self.use_ssl, verify=self.verify,
                                      endpoint_url=self.endpoint_url, aws_access_key_id=self.aws_access_key_id,
                                      aws_secret_access_key=self.aws_secret_access_key,
                                      aws_session_token=self.aws_session_token, config=config).meta.client
            if self.use_unsigned_session:
                client.meta.events.register("choose-signer.s3.*", disable_signing)
            return client

    return AddressedS3Resource


_MISSING_DAGSTER_AWS = "S3ResourceComponent needs the 'dagster-aws' package: pip install dagster-aws"


class _DeferredS3Resource(_S3BucketHelpers, dg.ConfigurableResource):
    """Stands in for dagster-aws's S3Resource when dagster_aws can't be imported at load time, so
    the code location still loads (a project that declares the resource but never uses it keeps
    working). The first get_client() imports dagster_aws again and builds the real resource, or
    raises ImportError with the pip install hint."""

    region_name: Optional[str] = None
    profile_name: Optional[str] = None
    aws_access_key_id: Optional[str] = None
    aws_secret_access_key: Optional[str] = None
    aws_session_token: Optional[str] = None
    endpoint_url: Optional[str] = None
    addressing_style: str = "auto"

    def _real(self):
        try:
            import dagster_aws.s3  # noqa: F401
        except ImportError as e:
            raise ImportError(_MISSING_DAGSTER_AWS) from e
        kwargs = {k: getattr(self, k) for k in ("region_name", "profile_name", "aws_access_key_id",
                                                 "aws_secret_access_key", "aws_session_token", "endpoint_url")
                  if getattr(self, k) is not None}
        if self.addressing_style != "auto":
            return _addressed_s3_resource_class()(addressing_style=self.addressing_style, **kwargs)
        return _bucket_s3_resource_class()(**kwargs)

    def get_client(self):
        return self._real().get_client()


class S3ResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-aws S3Resource for use by other components.

    The registered resource is a dagster-aws S3Resource (get_client() returns a boto3 S3
    client) that also offers create_bucket(), ensure_bucket() and delete_bucket():

    ```python
    @dg.asset
    def my_asset(s3_resource):
        s3_resource.ensure_bucket("my-bucket", region="us-west-2")
    ```
    """

    resource_key: str = Field(default="s3_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    region_name: Optional[str] = Field(default=None, description="AWS region, e.g. 'us-east-1'")
    profile_name: Optional[str] = Field(default=None, description="Named AWS CLI/SDK profile (from ~/.aws/credentials) to source credentials from. Mutually exclusive in practice with the access-key-id/secret env vars and role_arn -- whichever credential source is set, boto3's own resolution order applies.")
    aws_access_key_id_env_var: Optional[str] = Field(default=None, description="Environment variable holding the AWS access key ID", json_schema_extra={"ui:widget": "env_var"})
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, description="Environment variable holding the AWS secret access key", json_schema_extra={"ui:widget": "env_var"})
    aws_session_token_env_var: Optional[str] = Field(default=None, description="Environment variable holding a temporary AWS session token (paired with the access key/secret above for STS-issued temporary credentials you already have -- for assuming a role yourself, use role_arn instead).", json_schema_extra={"ui:widget": "env_var"})
    role_arn: Optional[str] = Field(
        default=None,
        description=(
            "ARN of an IAM role to assume via STS (dagster-aws's S3Resource has no native "
            "assume-role support -- this component calls sts:AssumeRole itself and passes the "
            "resulting temporary credentials to S3Resource). IMPORTANT: the role is assumed ONCE, "
            "when this code location loads, not per-materialization -- the temporary credentials "
            "are good for role_duration_seconds (default 3600s/1h). A long-lived code server "
            "process may need to reload before they expire. Not a continuously-refreshing "
            "credential provider; for that, assume the role outside Dagster and set the access "
            "key/secret/session-token env vars above instead."
        ),
    )
    role_session_name: str = Field(default="dagster-community-components", description="RoleSessionName for the assumed-role session. Only used when role_arn is set.")
    role_external_id: Optional[str] = Field(default=None, description="ExternalId for the assumed-role call, if the role's trust policy requires one. Only used when role_arn is set.")
    role_duration_seconds: int = Field(default=3600, description="Requested STS session duration in seconds for role_arn (default 3600/1h; up to 43200/12h if the role's maximum session duration allows it).")
    endpoint_url: Optional[str] = Field(default=None, description="Custom endpoint URL for MinIO or LocalStack, e.g. 'http://localhost:9000'")
    addressing_style: Literal["auto", "path", "virtual"] = Field(
        default="auto",
        description="S3 addressing: 'path' (https://host/bucket/key) for MinIO, Ceph, LocalStack and other S3-compatible "
                    "stores that don't do virtual-hosted buckets, or buckets with dots in their names; 'virtual' "
                    "(https://bucket.host/key); 'auto' lets boto3 choose (virtual on AWS).")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='S3 Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        try:
            from dagster_aws.s3 import S3Resource
        except ImportError:
            S3Resource = None  # deferred: the first get_client() raises the pip install hint
        kwargs: dict = {}
        if self.region_name:
            kwargs["region_name"] = self.region_name
        if self.profile_name:
            kwargs["profile_name"] = self.profile_name
        if self.role_arn:
            import boto3
            sts = boto3.client("sts", region_name=self.region_name)
            assume_kwargs = {
                "RoleArn": self.role_arn,
                "RoleSessionName": self.role_session_name,
                "DurationSeconds": self.role_duration_seconds,
            }
            if self.role_external_id:
                assume_kwargs["ExternalId"] = self.role_external_id
            creds = sts.assume_role(**assume_kwargs)["Credentials"]
            kwargs["aws_access_key_id"] = creds["AccessKeyId"]
            kwargs["aws_secret_access_key"] = creds["SecretAccessKey"]
            kwargs["aws_session_token"] = creds["SessionToken"]
        else:
            if self.aws_access_key_id_env_var:
                kwargs["aws_access_key_id"] = dg.EnvVar(self.aws_access_key_id_env_var)
            if self.aws_secret_access_key_env_var:
                kwargs["aws_secret_access_key"] = dg.EnvVar(self.aws_secret_access_key_env_var)
            if self.aws_session_token_env_var:
                kwargs["aws_session_token"] = dg.EnvVar(self.aws_session_token_env_var)
        if self.endpoint_url:
            kwargs["endpoint_url"] = self.endpoint_url
        if S3Resource is None:
            resource = _DeferredS3Resource(addressing_style=self.addressing_style, **kwargs)
        elif self.addressing_style != "auto":
            resource = _addressed_s3_resource_class()(addressing_style=self.addressing_style, **kwargs)
        else:
            resource = _bucket_s3_resource_class()(**kwargs)
        return dg.Definitions(resources={self.resource_key: resource})
