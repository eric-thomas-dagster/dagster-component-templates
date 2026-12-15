"""CdcEventsToDataframeComponent: fake change batches in each CDC monitor's real
run_config shape, run through dg.materialize with that run_config; plus an end to end
run from mysql_cdc_monitor (binlog reader faked at the library boundary) over both
transports, run_config (strings) and parquet (types kept)."""
import datetime as dt
from decimal import Decimal

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module, load_mysql_monitor_module


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(mod, run_config_ops=None, **attrs):
    attrs.setdefault("asset_name", "orders_changes")
    comp = mod.CdcEventsToDataframeComponent(**attrs)
    defs = comp.build_defs(None)
    asset = list(defs.assets)[0]
    rc = {"ops": run_config_ops} if run_config_ops is not None else None
    result = dg.materialize([asset], run_config=rc)
    assert result.success
    return result.output_for_node(asset.op.name), result


MYSQL_SINGLE = {
    "database": "sales",
    "tables": ["orders"],
    "event_count": 3,
    "events": [
        {"table": "orders", "_cdc_op": "insert", "before": None, "after": {"id": 1, "total": "9.99"}, "log_file": "mysql-bin.000001", "log_pos": 100},
        {"table": "orders", "_cdc_op": "update", "before": {"id": 1, "total": "9.99"}, "after": {"id": 1, "total": None}, "log_file": "mysql-bin.000001", "log_pos": 200},
        {"table": "orders", "_cdc_op": "delete", "before": {"id": 1, "total": None}, "after": None, "log_file": "mysql-bin.000001", "log_pos": 300},
    ],
}


def test_mysql_batch_becomes_image_then_op_then_metadata(mod):
    df, result = _materialize(
        mod, {"orders_changes": {"config": MYSQL_SINGLE}},
        metadata_columns=["table", "database", "log_file", "log_pos"],
    )
    assert list(df.columns) == ["id", "total", "_cdc_op", "table", "database", "log_file", "log_pos"]
    assert df["_cdc_op"].tolist() == ["insert", "update", "delete"]
    assert df["id"].tolist() == [1, 1, 1]  # the delete takes the before image
    assert df["total"].iloc[0] == "9.99"
    assert pd.isna(df["total"].iloc[1])  # update to NULL keeps the NULL, not the before value
    assert df["database"].tolist() == ["sales"] * 3
    assert df["log_pos"].tolist() == [100, 200, 300]
    mat = result.asset_materializations_for_node("orders_changes")[0]
    assert mat.metadata["inserts"].value == 1 and mat.metadata["deletes"].value == 1
    assert mat.metadata["batch_transport"].value == "run_config"


def test_no_metadata_columns_by_default(mod):
    df, _ = _materialize(mod, {"orders_changes": {"config": MYSQL_SINGLE}})
    assert list(df.columns) == ["id", "total", "_cdc_op"]


def test_mysql_multi_database_filter_and_database_from_schema(mod):
    cfg = {
        "databases": ["marketing", "sales"],
        "events": [
            {"table": "sales.orders", "schema": "sales", "_cdc_op": "insert", "before": None, "after": {"id": 1}, "log_file": "f", "log_pos": 1},
            {"table": "marketing.orders", "schema": "marketing", "_cdc_op": "insert", "before": None, "after": {"id": 2}, "log_file": "f", "log_pos": 2},
        ],
    }
    df, _ = _materialize(mod, {"orders_changes": {"config": cfg}}, tables=["sales.%"], metadata_columns=["database", "table"])
    assert df["id"].tolist() == [1]
    assert df["database"].tolist() == ["sales"]
    assert df["table"].tolist() == ["sales.orders"]


def test_postgres_oracle_sqlserver_shapes(mod):
    pg = {"database": "app", "schema": "public", "events": [
        {"table": "public.orders", "_cdc_op": "insert", "before": None, "after": {"id": 7}, "lsn": "0/16B3748"},
    ]}
    df, _ = _materialize(mod, {"orders_changes": {"config": pg}}, metadata_columns=["database", "lsn"])
    assert df.to_dict("records") == [{"id": 7, "_cdc_op": "insert", "database": "app", "lsn": "0/16B3748"}]

    ora = {"schema_name": "HR", "events": [
        {"table": "EMPLOYEES", "_cdc_op": "delete", "before": {"ID": 3}, "after": None, "scn": 991},
    ]}
    df, _ = _materialize(mod, {"orders_changes": {"config": ora}}, metadata_columns=["scn", "database"])
    assert df["ID"].tolist() == [3] and df["scn"].tolist() == [991]
    assert df["database"].isna().all()

    mssql = {"databases": ["a", "b"], "events": [
        {"table": "dbo.t", "_cdc_op": "insert", "before": None, "after": {"k": 1}, "database": "a"},
        {"table": "dbo.t", "_cdc_op": "update", "before": {"k": 2}, "after": {"k": 3}, "database": "b"},
    ]}
    df, _ = _materialize(mod, {"orders_changes": {"config": mssql}}, metadata_columns=["database"])
    assert df["k"].tolist() == [1, 3] and df["database"].tolist() == ["a", "b"]


def test_two_tables_keep_batch_order(mod):
    cfg = {"database": "s", "events": [
        {"table": "a", "_cdc_op": "insert", "before": None, "after": {"x": 1}},
        {"table": "b", "_cdc_op": "insert", "before": None, "after": {"y": 2}},
        {"table": "a", "_cdc_op": "insert", "before": None, "after": {"x": 3}},
    ]}
    df, _ = _materialize(mod, {"orders_changes": {"config": cfg}}, metadata_columns=["table"])
    assert df["table"].tolist() == ["a", "b", "a"]
    assert list(df.columns) == ["x", "y", "_cdc_op", "table"]


def test_no_batch_gives_empty_frame(mod):
    df, _ = _materialize(mod, None)
    assert len(df) == 0 and "_cdc_op" in df.columns


def test_asset_key_with_prefix_uses_double_underscore_op_name(mod):
    df, _ = _materialize(mod, {"cdc__orders_changes": {"config": MYSQL_SINGLE}}, asset_name="cdc/orders_changes")
    assert len(df) == 3


# ── End to end from mysql_cdc_monitor ─────────────────────────────────────────

def _patch_mysql(monkeypatch, events):
    import pymysql
    import pymysqlreplication
    from pymysqlreplication.row_event import DeleteRowsEvent, UpdateRowsEvent, WriteRowsEvent

    class _Cur:
        def execute(self, sql, params=None):
            self._r = [("orders",)] if "INFORMATION_SCHEMA" in sql.upper() else []

        def fetchall(self):
            return self._r

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class _Conn:
        def cursor(self):
            return _Cur()

        def close(self):
            pass

    def _ev(cls, rows):
        class _E(cls):
            def __init__(self):
                self.table, self.schema, self._rows = "orders", "sales", rows

            @property
            def rows(self):
                return self._rows
        return _E()

    built = [
        (_ev(WriteRowsEvent, [{"values": v}]) if op == "insert"
         else _ev(UpdateRowsEvent, [{"before_values": b, "after_values": v}]) if op == "update"
         else _ev(DeleteRowsEvent, [{"values": b}]), pos)
        for op, b, v, pos in events
    ]

    class _Reader:
        def __init__(self, **kw):
            self.log_file, self.log_pos = "mysql-bin.000001", 4

        def __iter__(self):
            for ev, pos in built:
                self.log_pos = pos
                yield ev

        def close(self):
            pass

    monkeypatch.setattr(pymysql, "connect", lambda **kw: _Conn())
    monkeypatch.setattr(pymysqlreplication, "BinLogStreamReader", lambda **kw: _Reader(**kw))


ROW1 = {"id": 1, "amount": Decimal("12.3400"), "created": dt.datetime(2026, 12, 14, 9, 30), "day": dt.date(2026, 12, 14), "blob": b"\x00\xff"}
ROW1_UPD = {**ROW1, "amount": Decimal("99.0100")}


def _sensor_run_config(monkeypatch, tmp_path, **monitor_attrs):
    pytest.importorskip("pymysqlreplication")
    pytest.importorskip("pyarrow")
    mon = load_mysql_monitor_module()
    _patch_mysql(monkeypatch, [("insert", None, ROW1, 100), ("update", ROW1, ROW1_UPD, 200), ("delete", ROW1_UPD, None, 300)])
    comp = mon.MySQLCDCMonitorSensorComponent(
        sensor_name="orders_cdc", host="h", username="u", server_id=1, database="sales",
        table_patterns=["orders"], job_name="apply_orders_cdc", op_name="orders_changes", **monitor_attrs,
    )
    sensor = list(comp.build_defs(None).sensors)[0]
    with dg.DagsterInstance.ephemeral() as inst:
        result = sensor(dg.build_sensor_context(instance=inst))
    return result.run_requests[0].run_config


def test_end_to_end_run_config_transport_coerces_to_strings(mod, monkeypatch, tmp_path):
    rc = _sensor_run_config(monkeypatch, tmp_path)
    df, _ = _materialize(mod, rc["ops"], metadata_columns=["log_pos"])
    assert df["_cdc_op"].tolist() == ["insert", "update", "delete"]
    assert df["amount"].tolist() == ["12.3400", "99.0100", "99.0100"]
    assert df["created"].iloc[0] == "2026-12-14T09:30:00"


def test_end_to_end_parquet_transport_keeps_types(mod, monkeypatch, tmp_path):
    rc = _sensor_run_config(monkeypatch, tmp_path, batch_transport="parquet", batch_path=str(tmp_path / "cdc"))
    cfg = rc["ops"]["orders_changes"]["config"]
    assert "events" not in cfg and cfg["batch_transport"] == "parquet" and cfg["event_count"] == 3
    assert len(cfg["batch_files"]) == 1 and cfg["batch_uri"].startswith(str(tmp_path / "cdc"))

    df, result = _materialize(mod, rc["ops"], metadata_columns=["table", "database", "log_file", "log_pos"])
    assert df["_cdc_op"].tolist() == ["insert", "update", "delete"]
    assert df["amount"].tolist() == [Decimal("12.3400"), Decimal("99.0100"), Decimal("99.0100")]
    assert isinstance(df["amount"].iloc[0], Decimal)
    assert pd.api.types.is_datetime64_any_dtype(df["created"])
    assert df["created"].iloc[0] == pd.Timestamp("2026-12-14 09:30:00")
    assert df["day"].iloc[0] == dt.date(2026, 12, 14)
    assert df["blob"].iloc[0] == b"\x00\xff"
    assert df["log_pos"].tolist() == [100, 200, 300]
    assert df["database"].tolist() == ["sales"] * 3
    mat = result.asset_materializations_for_node("orders_changes")[0]
    assert mat.metadata["batch_transport"].value == "parquet"


def test_parquet_transport_reads_batch_uri_without_file_list(mod, monkeypatch, tmp_path):
    rc = _sensor_run_config(monkeypatch, tmp_path, batch_transport="parquet", batch_path=str(tmp_path / "cdc"))
    rc["ops"]["orders_changes"]["config"].pop("batch_files")
    df, _ = _materialize(mod, rc["ops"])
    assert len(df) == 3 and isinstance(df["amount"].iloc[0], Decimal)


def test_parquet_transport_through_an_fsspec_url(mod, monkeypatch, tmp_path):
    pytest.importorskip("fsspec")
    rc = _sensor_run_config(monkeypatch, tmp_path, batch_transport="parquet", batch_path="memory://cdc-batches")
    cfg = rc["ops"]["orders_changes"]["config"]
    assert cfg["batch_uri"].startswith("memory://cdc-batches/orders_cdc/")
    df, _ = _materialize(mod, rc["ops"])
    assert df["amount"].tolist()[0] == Decimal("12.3400")


# ── Integer columns with nulls stay integers (nullable Int64), floats stay float ─────

INT_NULL_EVENTS = {
    "events": [
        {"table": "orders", "_cdc_op": "insert", "before": None, "after": {"id": 1, "qty": 5, "price": 1.5, "whole": 1.0}, "log_pos": 1},
        {"table": "orders", "_cdc_op": "update", "before": {"id": 1, "qty": 5, "price": 1.5, "whole": 1.0}, "after": {"id": 1, "qty": None, "price": None, "whole": None}, "log_pos": 2},
        {"table": "orders", "_cdc_op": "delete", "before": {"id": 2, "qty": 7, "price": 2.0, "whole": 2.0}, "after": None, "log_pos": 3},
        {"table": "returns", "_cdc_op": "insert", "before": None, "after": {"id": 3, "reason_code": 9}, "log_pos": 4},
    ],
}


def test_run_config_int_column_with_null_is_nullable_int64(mod):
    df, _ = _materialize(mod, {"orders_changes": {"config": INT_NULL_EVENTS}}, metadata_columns=["log_pos"])
    assert str(df["qty"].dtype) == "Int64"
    assert df["qty"].tolist()[0] == 5 and pd.isna(df["qty"].iloc[1]) and df["qty"].iloc[2] == 7
    assert str(df["reason_code"].dtype) == "Int64"  # null where the other table has no such column
    assert df["id"].dtype == "int64"  # integer column with no null left stays plain int64
    assert df["log_pos"].dtype == "int64"
    assert df["price"].dtype == "float64" and df["whole"].dtype == "float64"  # real floats untouched


def test_parquet_int_column_with_null_is_nullable_int(mod, tmp_path):
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    big = 2**62 + 1  # not representable as float64
    table = pa.table({
        "_seq": pa.array([0, 1, 2], pa.int64()),
        "table": pa.array(["orders"] * 3),
        "_cdc_op": pa.array(["insert", "update", "delete"]),
        "after.id": pa.array([big, big, None], pa.int64()),
        "after.qty": pa.array([5, None, None], pa.int32()),
        "after.price": pa.array([1.5, None, None], pa.float64()),
        "before.id": pa.array([None, big, big], pa.int64()),
        "before.qty": pa.array([None, 5, 7], pa.int32()),
        "before.price": pa.array([None, 1.5, 2.0], pa.float64()),
    })
    path = tmp_path / "orders.parquet"
    pq.write_table(table, path)
    df, _ = _materialize(mod, {"orders_changes": {"config": {"batch_transport": "parquet", "batch_files": [str(path)]}}})
    assert df["id"].dtype == "int64" and df["id"].tolist() == [big, big, big]  # every digit kept
    assert str(df["qty"].dtype) == "Int32"
    assert df["qty"].iloc[0] == 5 and pd.isna(df["qty"].iloc[1]) and df["qty"].iloc[2] == 7
    assert df["price"].dtype == "float64"


CLASH = {
    "database": "sales",
    "events": [
        {"table": "seating", "_cdc_op": "insert", "before": None, "after": {"id": 1, "table": "T7"}, "log_pos": 100},
    ],
}


def test_metadata_column_clash_warns_and_replaces_by_default(mod):
    df, _ = _materialize(mod, {"orders_changes": {"config": CLASH}}, metadata_columns=["table"])
    assert list(df.columns) == ["id", "table", "_cdc_op"]
    assert df["table"].tolist() == ["seating"]  # the old behaviour, now with a warning


def test_metadata_prefix_keeps_both(mod):
    df, _ = _materialize(mod, {"orders_changes": {"config": CLASH}}, metadata_columns=["table", "log_pos"], metadata_prefix="_cdc_")
    assert list(df.columns) == ["id", "table", "_cdc_op", "_cdc_table", "_cdc_log_pos"]
    assert df["table"].tolist() == ["T7"] and df["_cdc_table"].tolist() == ["seating"]


def test_metadata_column_clash_keep_source(mod):
    df, _ = _materialize(mod, {"orders_changes": {"config": CLASH}}, metadata_columns=["table", "log_pos"], on_metadata_collision="keep_source")
    assert list(df.columns) == ["id", "table", "_cdc_op", "log_pos"]
    assert df["table"].tolist() == ["T7"]


def test_metadata_column_clash_fail(mod):
    comp = mod.CdcEventsToDataframeComponent(asset_name="orders_changes", metadata_columns=["table"], on_metadata_collision="fail")
    asset = list(comp.build_defs(None).assets)[0]
    with pytest.raises(Exception, match="same name as column"):
        dg.materialize([asset], run_config={"ops": {"orders_changes": {"config": CLASH}}})
