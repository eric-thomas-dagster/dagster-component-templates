"""${OFFSET} substitution with a stored high-water mark (offset_column / initial_offset).
Real SQLite file and a real (ephemeral) Dagster instance carrying the materialization history."""
import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def db_url(tmp_path):
    url = f"sqlite:///{tmp_path / 'inc.db'}"
    pd.DataFrame({"id": [1, 2, 3], "v": ["a", "b", "c"]}).to_sql("t", create_engine(url), index=False)
    return url


def _run(comp, instance):
    defs = comp.build_defs(context=None)
    result = dg.materialize(list(defs.assets), instance=instance,
                            resources={"io_manager": dg.InMemoryIOManager()}, selection=[comp.asset_name])
    assert result.success
    df = result.output_for_node(comp.asset_name)
    md = result.asset_materializations_for_node(comp.asset_name)[0].metadata
    return df, md["dagster_community_components/last_offset"].value


def test_offset_round_trip(mod, db_url):
    comp = mod.DatabaseQueryComponent(
        asset_name="inc", database_url=db_url,
        query="SELECT id, v FROM t WHERE id > ${OFFSET} ORDER BY id",
        offset_column="id", initial_offset=0,
    )
    with dg.instance_for_test() as instance:
        df, offset = _run(comp, instance)
        assert df["id"].tolist() == [1, 2, 3]
        assert offset == "3"

        with create_engine(db_url).begin() as conn:
            conn.execute(text("INSERT INTO t VALUES (4, 'd')"))
        df, offset = _run(comp, instance)
        assert df["id"].tolist() == [4]
        assert offset == "4"

        # nothing new: empty result, offset kept
        df, offset = _run(comp, instance)
        assert len(df) == 0
        assert offset == "4"


def test_text_offset(mod, tmp_path):
    url = f"sqlite:///{tmp_path / 'ts.db'}"
    pd.DataFrame({"ts": ["2026-01-01", "2026-01-05"]}).to_sql("e", create_engine(url), index=False)
    comp = mod.DatabaseQueryComponent(
        asset_name="inc_ts", database_url=url, query="SELECT ts FROM e WHERE ts > ${OFFSET}",
        offset_column="ts", initial_offset="2026-01-02",
    )
    with dg.instance_for_test() as instance:
        df, offset = _run(comp, instance)
        assert df["ts"].tolist() == ["2026-01-05"]
        assert offset == "2026-01-05"


def test_offset_validation(mod, db_url):
    with pytest.raises(Exception, match="OFFSET"):
        mod.DatabaseQueryComponent(asset_name="x", database_url=db_url, query="SELECT 1",
                                   offset_column="id", initial_offset="0")
    with pytest.raises(Exception, match="initial_offset"):
        mod.DatabaseQueryComponent(asset_name="x", database_url=db_url, query="SELECT * FROM t WHERE id > ${OFFSET}",
                                   offset_column="id")
    with pytest.raises(Exception, match="mutually exclusive"):
        mod.DatabaseQueryComponent(asset_name="x", database_url=db_url, query="SELECT * FROM t WHERE id > ${OFFSET}",
                                   offset_column="id", initial_offset="0",
                                   partition_type="daily", partition_start="2026-01-01")


def test_typed_offset(mod):
    assert mod._typed_offset("3") == 3
    assert mod._typed_offset("2.5") == 2.5
    assert mod._typed_offset("2026-01-01") == "2026-01-01"
