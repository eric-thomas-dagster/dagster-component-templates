"""Real, committed tests for S3ResourceComponent -- builds the real dagster_aws.s3.S3Resource
throughout. The one external call (sts:AssumeRole) is mocked via monkeypatch, matching this
repo's "mock only the paid/external call" convention.
"""
import pytest


def _resource(mod, **attrs):
    component = mod.S3ResourceComponent(**attrs)
    defs = component.build_defs(context=None)
    return defs.resources[component.resource_key]


def test_profile_name_passes_through(mod):
    resource = _resource(mod, profile_name="my-profile")
    assert resource.profile_name == "my-profile"


def test_session_token_env_var_resolves(mod, monkeypatch):
    monkeypatch.setenv("MY_SESSION_TOKEN", "tok-abc")
    resource = _resource(mod, aws_session_token_env_var="MY_SESSION_TOKEN")
    assert resource.aws_session_token.get_value() == "tok-abc"


def test_role_arn_calls_sts_assume_role_and_wires_temporary_credentials(mod, monkeypatch):
    calls = []

    class _FakeSTS:
        def assume_role(self, **kwargs):
            calls.append(kwargs)
            return {"Credentials": {"AccessKeyId": "AKIA-TEMP", "SecretAccessKey": "sek-temp", "SessionToken": "tok-temp"}}

    import boto3
    monkeypatch.setattr(boto3, "client", lambda *a, **k: _FakeSTS())

    resource = _resource(
        mod, role_arn="arn:aws:iam::123456789012:role/my-role", role_session_name="my-session",
        role_external_id="ext-id", role_duration_seconds=1800,
    )
    assert resource.aws_access_key_id == "AKIA-TEMP"
    assert resource.aws_secret_access_key == "sek-temp"
    assert resource.aws_session_token == "tok-temp"
    assert calls[0] == {
        "RoleArn": "arn:aws:iam::123456789012:role/my-role",
        "RoleSessionName": "my-session",
        "DurationSeconds": 1800,
        "ExternalId": "ext-id",
    }


def test_role_arn_takes_precedence_over_env_var_credentials(mod, monkeypatch):
    monkeypatch.setenv("MY_ACCESS_KEY", "should-not-be-used")

    class _FakeSTS:
        def assume_role(self, **kwargs):
            return {"Credentials": {"AccessKeyId": "AKIA-ROLE", "SecretAccessKey": "sek-role", "SessionToken": "tok-role"}}

    import boto3
    monkeypatch.setattr(boto3, "client", lambda *a, **k: _FakeSTS())

    resource = _resource(mod, role_arn="arn:aws:iam::123456789012:role/my-role", aws_access_key_id_env_var="MY_ACCESS_KEY")
    assert resource.aws_access_key_id == "AKIA-ROLE"


def test_endpoint_url_for_minio_passes_through(mod):
    resource = _resource(mod, endpoint_url="http://localhost:9000")
    assert resource.endpoint_url == "http://localhost:9000"


def test_default_resource_key(mod):
    component = mod.S3ResourceComponent()
    defs = component.build_defs(context=None)
    assert "s3_resource" in defs.resources


def test_path_style_addressing_builds_path_urls(mod, monkeypatch):
    """addressing_style: path puts the bucket in the URL path (MinIO, Ceph); the default leaves boto3's choice."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    path = _resource(mod, region_name="us-east-1", endpoint_url="http://minio.local:9000", addressing_style="path").get_client()
    assert path.meta.config.s3["addressing_style"] == "path"
    url = path.generate_presigned_url("get_object", Params={"Bucket": "my-bucket", "Key": "a/b.csv"})
    assert url.startswith("http://minio.local:9000/my-bucket/a/b.csv")
    virt = _resource(mod, region_name="us-east-1", addressing_style="virtual").get_client()
    assert virt.generate_presigned_url("get_object", Params={"Bucket": "my-bucket", "Key": "k"}).startswith("https://my-bucket.s3.")
    plain = _resource(mod, region_name="us-east-1")
    assert type(plain).__name__ == "S3Resource"


def _block_dagster_aws(monkeypatch):
    import builtins
    import sys
    for name in [n for n in sys.modules if n == "dagster_aws" or n.startswith("dagster_aws.")]:
        monkeypatch.delitem(sys.modules, name)
    real_import = builtins.__import__

    def fake_import(name, *a, **k):
        if name == "dagster_aws" or name.startswith("dagster_aws."):
            raise ImportError(f"No module named {name!r}")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", fake_import)


def test_loads_without_dagster_aws_and_first_use_raises_clear_error(mod, monkeypatch):
    _block_dagster_aws(monkeypatch)
    resource = _resource(mod, region_name="us-east-1", addressing_style="path")
    assert resource.region_name == "us-east-1" and resource.addressing_style == "path"
    with pytest.raises(ImportError, match="pip install dagster-aws"):
        resource.get_client()


def test_deferred_resource_builds_the_real_one_once_dagster_aws_is_back(mod):
    from dagster_aws.s3 import S3Resource
    deferred = mod._DeferredS3Resource(region_name="us-east-1", addressing_style="path")
    real = deferred._real()
    assert isinstance(real, S3Resource) and real.addressing_style == "path" and real.region_name == "us-east-1"
    plain = mod._DeferredS3Resource(region_name="us-east-1")._real()
    assert isinstance(plain, S3Resource) and type(plain).__name__ == "S3Resource"
    assert type(plain).get_client is S3Resource.get_client  # dagster-aws's own client, untouched
