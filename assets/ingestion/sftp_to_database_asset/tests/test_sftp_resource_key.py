"""The asset previously took only env vars for its own SFTP connection --
only the sibling sftp_monitor sensor could use a registered
SFTPResourceComponent via resource_key. Fixed by adding sftp_resource_key
(named separately from the existing resource_key, which is reserved for
the SQL destination side), so one saved SFTP connection can serve both
components.
"""
from sqlalchemy import create_engine, text

import dagster as dg

from .conftest import load_component_module


def test_raises_without_sftp_resource_key_or_full_credentials(tmp_path):
    mod = load_component_module()
    import pytest
    with pytest.raises(ValueError, match="sftp_resource_key"):
        mod.SFTPToDatabaseAssetComponent(
            asset_name="x", database_url=f"sqlite:///{tmp_path/'t.db'}", table_name="t",
        )


def test_sftp_resource_key_path_is_used_instead_of_env_vars(tmp_path):
    mod = load_component_module()
    db_path = tmp_path / "test.db"

    component = mod.SFTPToDatabaseAssetComponent(
        asset_name="sftp_sales",
        sftp_resource_key="sftp",
        database_url=f"sqlite:///{db_path}",
        table_name="sales",
    )

    class FakeSFTP:
        closed = False

        def getfo(self, remote_path, buf):
            buf.write(b"id,amount\n1,10\n2,20\n")

        def close(self):
            FakeSFTP.closed = True

    class FakeSFTPResource:
        def get_client(self):
            return FakeSFTP()

    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize(
        [asset_def],
        resources={"sftp": FakeSFTPResource()},
        run_config={"ops": {"sftp_sales": {"config": {"remote_path": "/in/sales.csv", "filename": "sales.csv"}}}},
    )
    assert result.success

    engine = create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        rows = conn.execute(text("select count(*) from sales")).scalar()
    assert rows == 2
    # The resource owns its own connection lifecycle -- the asset must not close it.
    assert FakeSFTP.closed is False
