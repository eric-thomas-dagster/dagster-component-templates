"""database_type='timescaledb' -- real reported roadmap item: postgres's own queries still apply
(hypertables already show up as regular 'table' rows), PLUS a new 'hypertable' object_type
surfacing chunk count / compressed-chunk count / size, confirmed against TimescaleDB's own real
docs (timescaledb_information.hypertables/.chunks, hypertable_size()), not guessed."""
import json

import pandas as pd

from .conftest import install_fakes

HYPERTABLE_ROWS = pd.DataFrame([
    ["hypertable", "public", "events", json.dumps({
        "num_chunks": 12, "compressed_chunks": 5, "compression_enabled": True, "size_bytes": 104857600,
    }), None],
])
TABLE_ROWS = pd.DataFrame([["table", "public", "events", None, 1000]])


def _comp(mod, **kw):
    defaults = dict(asset_name="inv", database_type="timescaledb", connection="postgresql://x/y")
    defaults.update(kw)
    return mod.DatabaseSchemaInventoryComponent(**defaults)


def test_timescaledb_dialect_includes_all_postgres_object_types_plus_hypertable(mod):
    queries = mod._INVENTORY_QUERIES["timescaledb"]
    assert set(queries) == {"table", "view", "procedure", "function", "sequence", "trigger", "hypertable"}
    # The non-hypertable queries are byte-identical to postgres's own (same information_schema SQL).
    for object_type in ("table", "view", "procedure", "function", "sequence", "trigger"):
        assert queries[object_type] == mod._INVENTORY_QUERIES["postgres"][object_type]


def test_hypertable_query_uses_the_real_public_timescaledb_information_views(mod):
    sql = mod._INVENTORY_QUERIES["timescaledb"]["hypertable"]
    assert "timescaledb_information.hypertables" in sql
    assert "timescaledb_information.chunks" in sql
    assert "is_compressed" in sql
    assert "hypertable_size(" in sql
    # Never the internal, unsupported catalog.
    assert "_timescaledb_catalog" not in sql


def test_materializes_both_table_and_hypertable_rows_with_packed_json_metadata(mod, monkeypatch):
    executed = install_fakes(monkeypatch, read_sql_by_marker={
        "timescaledb_information.hypertables": HYPERTABLE_ROWS,
        "information_schema.tables": TABLE_ROWS,
    })
    asset = _comp(mod).build_defs(None).assets[0]
    import dagster as dg
    result = dg.materialize([asset])
    assert result.success

    df = result.output_for_node("inv")
    hyper_rows = df[df["object_type"] == "hypertable"]
    assert len(hyper_rows) == 1
    meta = json.loads(hyper_rows.iloc[0]["definition"])
    assert meta == {"num_chunks": 12, "compressed_chunks": 5, "compression_enabled": True, "size_bytes": 104857600}

    table_rows = df[df["object_type"] == "table"]
    assert len(table_rows) == 1
    assert table_rows.iloc[0]["object_name"] == "events"

    assert any("timescaledb_information.hypertables" in s for s in executed)
