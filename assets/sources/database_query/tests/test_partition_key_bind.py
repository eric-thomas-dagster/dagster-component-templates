""":partition_key binds non-date partition keys (dynamic/static), so a per-record query filters instead of running unfiltered."""
import dagster as dg
import pandas as pd
from sqlalchemy import create_engine

from .conftest import load_component_module


def test_static_partition_key_binds(tmp_path):
    mod = load_component_module()
    url = f"sqlite:///{tmp_path / 'p.db'}"
    pd.DataFrame({"charge_id": ["ch_1", "ch_2", "ch_3"], "amount": [10, 20, 30]}).to_sql("refunds", create_engine(url), index=False)
    comp = mod.DatabaseQueryComponent(
        asset_name="refund_row",
        database_url=url,
        query="SELECT * FROM refunds WHERE charge_id = :partition_key",
        partition_type="static",
        partition_values="ch_1,ch_2,ch_3",
    )
    defs = comp.build_defs(context=None)
    result = dg.materialize(list(defs.assets), partition_key="ch_2",
                            resources={"io_manager": dg.InMemoryIOManager()}, selection=["refund_row"])
    assert result.success
    df = result.output_for_node("refund_row")
    assert list(df["charge_id"]) == ["ch_2"]
