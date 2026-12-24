"""Bucket lifecycle on GcsObjectResource (create_bucket / ensure_bucket / delete_bucket),
same behaviour and signatures as the deprecated gcs_bucket_resource."""
from unittest.mock import MagicMock, patch


@patch("google.cloud.storage.Client")
def test_ensure_bucket_creates_when_missing(mock_client_cls, mod):
    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    bucket = MagicMock()
    mock_client.bucket.return_value = bucket

    resource = mod.GcsObjectResource()
    result = resource.ensure_bucket("my-bucket", location="US", storage_class="STANDARD")

    assert result == {"already_existed": False}
    mock_client.create_bucket.assert_called_once_with(bucket, location="US", project=None)
    assert bucket.storage_class == "STANDARD"


@patch("google.cloud.storage.Client")
def test_create_bucket_passes_project_through(mock_client_cls, mod):
    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    bucket = MagicMock()
    mock_client.bucket.return_value = bucket

    resource = mod.GcsObjectResource()
    resource.create_bucket("my-bucket", location="US", project="my-billing-project")

    mock_client.create_bucket.assert_called_once_with(bucket, location="US", project="my-billing-project")


@patch("google.cloud.storage.Client")
def test_ensure_bucket_passes_project_through(mock_client_cls, mod):
    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    bucket = MagicMock()
    mock_client.bucket.return_value = bucket

    resource = mod.GcsObjectResource()
    resource.ensure_bucket("my-bucket", project="my-billing-project")

    mock_client.create_bucket.assert_called_once_with(bucket, location="US", project="my-billing-project")


@patch("google.cloud.storage.Client")
def test_ensure_bucket_is_noop_when_already_owned(mock_client_cls, mod):
    from google.api_core.exceptions import Conflict

    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    mock_client.create_bucket.side_effect = Conflict("already exists")
    mock_client.get_bucket.return_value = MagicMock()

    resource = mod.GcsObjectResource()
    result = resource.ensure_bucket("my-bucket")

    assert result == {"already_existed": True}
    mock_client.get_bucket.assert_called_once_with("my-bucket")


@patch("google.cloud.storage.Client")
def test_create_bucket_raises_on_conflict(mock_client_cls, mod):
    from google.api_core.exceptions import Conflict

    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    mock_client.create_bucket.side_effect = Conflict("already exists")

    resource = mod.GcsObjectResource()
    try:
        resource.create_bucket("my-bucket")
        assert False, "expected Conflict to propagate"
    except Conflict:
        pass


@patch("google.cloud.storage.Client")
def test_delete_bucket_absent_is_noop(mock_client_cls, mod):
    from google.api_core.exceptions import NotFound

    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    mock_client.get_bucket.side_effect = NotFound("gone")

    resource = mod.GcsObjectResource()
    result = resource.delete_bucket("my-bucket")

    assert result == {"existed": False, "objects_deleted": 0}


@patch("google.cloud.storage.Client")
def test_delete_bucket_force_empties_first(mock_client_cls, mod):
    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    bucket = MagicMock()
    mock_client.get_bucket.return_value = bucket
    blob1, blob2 = MagicMock(), MagicMock()
    mock_client.list_blobs.return_value = [blob1, blob2]

    resource = mod.GcsObjectResource()
    result = resource.delete_bucket("my-bucket", force=True)

    assert result == {"existed": True, "objects_deleted": 2}
    blob1.delete.assert_called_once()
    blob2.delete.assert_called_once()
    bucket.delete.assert_called_once_with(force=False)


@patch("google.cloud.storage.Client")
def test_delete_bucket_without_force_does_not_list_blobs(mock_client_cls, mod):
    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    bucket = MagicMock()
    mock_client.get_bucket.return_value = bucket

    resource = mod.GcsObjectResource()
    result = resource.delete_bucket("my-bucket", force=False)

    assert result == {"existed": True, "objects_deleted": 0}
    mock_client.list_blobs.assert_not_called()


def test_bucket_method_signatures_match_gcs_bucket_resource(mod):
    import importlib.util
    import inspect
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[2] / "gcs_bucket_resource" / "component.py"
    spec = importlib.util.spec_from_file_location("gcs_bucket_resource_for_sig", path)
    old = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(old)
    for name in ("create_bucket", "ensure_bucket", "delete_bucket", "get_client"):
        new_sig = inspect.signature(getattr(mod.GcsObjectResource, name))
        old_sig = inspect.signature(getattr(old.GcsBucketResource, name))
        assert new_sig.parameters == old_sig.parameters, name
