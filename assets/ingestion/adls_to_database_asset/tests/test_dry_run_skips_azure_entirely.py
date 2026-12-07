"""dry_run must validate config without ever touching Azure: no BlobServiceClient download
call (and, for wildcard mode, no listing call either). Real materialize() against the same
FakeBlobServiceClient fixture as test_adls_to_database_asset.py -- the regression this guards
is dry_run resolving Azure credentials and downloading the real blob content before skipping
only the final database write, which defeated the purpose of a connectivity-free dry run.
"""
import dagster as dg
import pytest
from unittest.mock import patch

from .conftest import load_component_module
from .test_adls_to_database_asset import (
    FakeBlobServiceClient,
    _install_fake_azure_module,
    _make_component,
)


@pytest.fixture()
def mod():
    return load_component_module()


def test_dry_run_never_downloads_the_blob(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\n1,10.0\n2,20.0\n"})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv", dry_run=True,
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake) as from_conn_str:
        result = dg.materialize([asset_def])
    assert result.success
    # The real bug: today this downloads the blob, it just skips the final write. Confirm the
    # fake client's get_blob_client (and therefore download_blob) was never called at all, and
    # that the BlobServiceClient was never even constructed -- no Azure credentials resolved.
    assert fake.calls == []
    from_conn_str.assert_not_called()


def test_dry_run_never_lists_blobs_in_wildcard_mode(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({
        "my-container/orders/a.csv": "id,total\n1,10.0\n",
        "my-container/orders/b.csv": "id,total\n2,20.0\n",
    })
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders", wildcard="*.csv", dry_run=True,
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    # Patch get_container_client itself so a call would be observable even if from_connection_string
    # were (wrongly) still invoked -- the real listing call this test guards against.
    with patch.object(FakeBlobServiceClient, "get_container_client", side_effect=AssertionError("dry_run must not list blobs")):
        with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake) as from_conn_str:
            result = dg.materialize([asset_def])
    assert result.success
    assert fake.calls == []
    from_conn_str.assert_not_called()


def test_dry_run_reports_what_it_would_have_read(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\n1,10.0\n"})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv", dry_run=True,
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    mat = result.asset_materializations_for_node("adls_sales")[0]
    md = mat.metadata
    assert md["dry_run"].value is True
    assert "my-container/orders.csv" in str(md["would_read"].value)
    assert "sales" in str(md["table"].value)
