"""Bucket lifecycle on the resource S3ResourceComponent registers (create_bucket /
ensure_bucket / delete_bucket), same behaviour and signatures as the deprecated
s3_bucket_resource. Only the boto3 client (get_client) is mocked."""
from unittest.mock import MagicMock, patch

import pytest

_GET_CLIENT = "dagster_aws.s3.S3Resource.get_client"


def _resource(mod, **attrs):
    component = mod.S3ResourceComponent(**attrs)
    return component.build_defs(context=None).resources[component.resource_key]

@patch(_GET_CLIENT)
def test_create_bucket_us_east_1_omits_location_constraint(mock_boto_client, mod):
    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client

    resource = _resource(mod, region_name="us-east-1")
    resource.create_bucket("my-bucket")

    mock_client.create_bucket.assert_called_once_with(Bucket="my-bucket")


@patch(_GET_CLIENT)
def test_create_bucket_other_region_sets_location_constraint(mock_boto_client, mod):
    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client

    resource = _resource(mod, region_name="us-west-2")
    resource.create_bucket("my-bucket")

    mock_client.create_bucket.assert_called_once_with(
        Bucket="my-bucket", CreateBucketConfiguration={"LocationConstraint": "us-west-2"}
    )


@patch(_GET_CLIENT)
def test_ensure_bucket_creates_when_missing(mock_boto_client, mod):
    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client

    resource = _resource(mod, region_name="us-west-2")
    result = resource.ensure_bucket("my-bucket")

    assert result == {"already_existed": False}


@patch(_GET_CLIENT)
def test_ensure_bucket_noop_on_already_owned_by_you(mock_boto_client, mod):
    from botocore.exceptions import ClientError

    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client
    mock_client.create_bucket.side_effect = ClientError(
        {"Error": {"Code": "BucketAlreadyOwnedByYou"}}, "CreateBucket"
    )

    resource = _resource(mod)
    result = resource.ensure_bucket("my-bucket")

    assert result == {"already_existed": True}


@patch(_GET_CLIENT)
def test_ensure_bucket_us_east_1_already_exists_quirk(mock_boto_client, mod):
    """us-east-1 legacy behavior: re-creating a bucket you own can surface BucketAlreadyExists
    instead of BucketAlreadyOwnedByYou -- head_bucket confirms it's actually ours."""
    from botocore.exceptions import ClientError

    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client
    mock_client.create_bucket.side_effect = ClientError(
        {"Error": {"Code": "BucketAlreadyExists"}}, "CreateBucket"
    )
    mock_client.head_bucket.return_value = {}

    resource = _resource(mod, region_name="us-east-1")
    result = resource.ensure_bucket("my-bucket")

    assert result == {"already_existed": True}


@patch(_GET_CLIENT)
def test_ensure_bucket_other_region_already_exists_but_not_mine_raises(mock_boto_client, mod):
    from botocore.exceptions import ClientError

    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client
    mock_client.create_bucket.side_effect = ClientError(
        {"Error": {"Code": "BucketAlreadyExists"}}, "CreateBucket"
    )
    mock_client.head_bucket.side_effect = ClientError({"Error": {"Code": "403"}}, "HeadBucket")

    resource = _resource(mod)
    try:
        resource.ensure_bucket("my-bucket")
        assert False, "expected ClientError to propagate when the bucket isn't ours"
    except ClientError:
        pass


@patch(_GET_CLIENT)
def test_delete_bucket_absent_is_noop(mock_boto_client, mod):
    from botocore.exceptions import ClientError

    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client
    mock_client.head_bucket.side_effect = ClientError({"Error": {"Code": "404"}}, "HeadBucket")

    resource = _resource(mod)
    result = resource.delete_bucket("my-bucket")

    assert result == {"existed": False, "objects_deleted": 0}
    mock_client.delete_bucket.assert_not_called()


@patch(_GET_CLIENT)
def test_delete_bucket_force_empties_first(mock_boto_client, mod):
    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client
    mock_client.head_bucket.return_value = {}
    paginator = MagicMock()
    mock_client.get_paginator.return_value = paginator
    paginator.paginate.return_value = [
        {"Versions": [{"Key": "a", "VersionId": "v1"}], "DeleteMarkers": [{"Key": "b", "VersionId": "v2"}]}
    ]

    resource = _resource(mod)
    result = resource.delete_bucket("my-bucket", force=True)

    assert result == {"existed": True, "objects_deleted": 2}
    mock_client.delete_objects.assert_called_once_with(
        Bucket="my-bucket",
        Delete={"Objects": [{"Key": "a", "VersionId": "v1"}, {"Key": "b", "VersionId": "v2"}]},
    )
    mock_client.delete_bucket.assert_called_once_with(Bucket="my-bucket")


@patch(_GET_CLIENT)
def test_delete_bucket_without_force_skips_emptying(mock_boto_client, mod):
    mock_client = MagicMock()
    mock_boto_client.return_value = mock_client
    mock_client.head_bucket.return_value = {}

    resource = _resource(mod)
    result = resource.delete_bucket("my-bucket", force=False)

    assert result == {"existed": True, "objects_deleted": 0}
    mock_client.get_paginator.assert_not_called()
    mock_client.delete_bucket.assert_called_once_with(Bucket="my-bucket")


def test_region_override_builds_a_client_for_that_region(mod):
    seen = []

    def fake_get_client(self):
        seen.append(self.region_name)
        return MagicMock()

    with patch(_GET_CLIENT, fake_get_client):
        _resource(mod, region_name="us-east-1").create_bucket("b", region="eu-west-1")
    assert seen == ["eu-west-1"]


@pytest.mark.parametrize("attrs", [{}, {"addressing_style": "path"}])
def test_every_registered_resource_class_has_the_bucket_helpers(mod, attrs):
    resource = _resource(mod, **attrs)
    for name in ("get_client", "create_bucket", "ensure_bucket", "delete_bucket"):
        assert callable(getattr(resource, name))


def test_deferred_resource_has_the_bucket_helpers(mod):
    for name in ("create_bucket", "ensure_bucket", "delete_bucket"):
        assert callable(getattr(mod._DeferredS3Resource, name))


def test_bucket_helper_signatures_match_s3_bucket_resource(mod):
    import importlib.util
    import inspect
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[2] / "s3_bucket_resource" / "component.py"
    spec = importlib.util.spec_from_file_location("s3_bucket_resource_for_sig", path)
    old = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(old)
    new = type(_resource(mod))
    for name in ("create_bucket", "ensure_bucket", "delete_bucket"):
        new_sig, old_sig = inspect.signature(getattr(new, name)), inspect.signature(getattr(old.S3BucketResource, name))
        assert new_sig.parameters == old_sig.parameters, name


def test_the_documented_example_reaches_the_resource_and_not_the_client(mod, monkeypatch):
    """`context.resources.<key>` is the boto3 client; a parameter named after the key is the registered resource."""
    import dagster as dg

    monkeypatch.setattr("dagster_aws.s3.S3Resource.get_client", lambda self: object())
    resources = mod.S3ResourceComponent().build_defs(context=None).resources
    seen = {}

    @dg.asset
    def by_parameter(s3_resource: dg.ResourceParam[object]):
        seen["parameter"] = hasattr(s3_resource, "ensure_bucket")

    @dg.asset(required_resource_keys={"s3_resource"})
    def by_context(context):
        seen["client"] = hasattr(context.resources.s3_resource, "ensure_bucket")
        seen["original"] = hasattr(context.resources.original_resource_dict["s3_resource"], "ensure_bucket")

    assert dg.materialize([by_parameter, by_context], resources=resources).success
    assert seen == {"parameter": True, "client": False, "original": True}
