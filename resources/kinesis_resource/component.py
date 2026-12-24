"""AWS Kinesis Resource component: one AWS Kinesis login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class KinesisResource(dg.ConfigurableResource):
    """AWS Kinesis login."""

    region_name: str = ""
    aws_access_key_id: str = ""
    aws_secret_access_key: str = ""
    aws_session_token: str = ""
    endpoint_url: str = ""

    def get_client(self):
        """A boto3 Kinesis client."""
        import boto3

        login = {
            "region_name": self.region_name,
            "aws_access_key_id": self.aws_access_key_id,
            "aws_secret_access_key": self.aws_secret_access_key,
            "aws_session_token": self.aws_session_token,
            "endpoint_url": self.endpoint_url,
        }
        return boto3.client("kinesis", **{k: v for k, v in login.items() if v})


class KinesisResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a AWS Kinesis connection that other components use through `resource_key`."""

    resource_key: str = Field(default="kinesis_resource", description="Name of this connection. Other components choose it in their resource_key.")
    region_name: Optional[str] = Field(default=None, description="AWS region, e.g. 'us-east-1'. Leave empty to use the machine's own AWS setting.")
    aws_access_key_id_env_var: Optional[str] = Field(default=None, description="Environment variable holding the AWS access key ID. Leave empty to use the login the machine already has (IAM role, ~/.aws).", json_schema_extra={"ui:widget": "env_var"})
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, description="Environment variable holding the AWS secret access key.", json_schema_extra={"ui:widget": "env_var"})
    aws_session_token_env_var: Optional[str] = Field(default=None, description="Environment variable holding the session token, for temporary AWS keys only.", json_schema_extra={"ui:widget": "env_var"})
    endpoint_url: Optional[str] = Field(default=None, description="Address of a stand-in for Kinesis, such as LocalStack ('http://localhost:4566'). Leave empty for AWS.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="AWS Kinesis Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = KinesisResource(
            region_name=self.region_name or "",
            aws_access_key_id=dg.EnvVar(self.aws_access_key_id_env_var) if self.aws_access_key_id_env_var else "",
            aws_secret_access_key=dg.EnvVar(self.aws_secret_access_key_env_var) if self.aws_secret_access_key_env_var else "",
            aws_session_token=dg.EnvVar(self.aws_session_token_env_var) if self.aws_session_token_env_var else "",
            endpoint_url=self.endpoint_url or "",
        )
        return dg.Definitions(resources={self.resource_key: resource})
