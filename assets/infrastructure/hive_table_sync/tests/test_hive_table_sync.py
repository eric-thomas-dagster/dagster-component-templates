"""HiveTableSyncComponent: HiveServer2 is faked (stub `pyhive.hive` / `impala.dbapi` modules) by a
cursor that holds a table's state, answers SHOW TABLES / DESCRIBE / SHOW PARTITIONS from it, and
records every statement."""
import datetime as dt
import sys
import types
from decimal import Decimal

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


class FakeHive:
    """One table's state: None = missing, else {columns: [(name, type)], partition_columns, partitions}."""

    def __init__(self, table=None):
        self.table = table
        self.executed = []
        self.connect_kwargs = None


class FakeCursor:
    def __init__(self, hive):
        self.hive = hive
        self.rows = []

    def execute(self, sql):
        self.hive.executed.append(sql)
        t = self.hive.table
        up = sql.upper()
        if up.startswith("SHOW TABLES"):
            self.rows = [("orders",)] if t is not None else []
        elif up.startswith("DESCRIBE"):
            cols = [(n, ty, "") for n, ty in t["columns"]]
            parts = [(n, ty, "") for n, ty in t.get("partition_columns", [])]
            self.rows = cols + parts + ([("", None, None), ("# Partition Information", None, None), ("# col_name", "data_type", "comment")] + parts if parts else [])
        elif up.startswith("SHOW PARTITIONS"):
            self.rows = [(p,) for p in t.get("partitions", [])]
        else:
            self.rows = []

    def fetchall(self):
        return self.rows

    def close(self):
        pass


class FakeConn:
    def __init__(self, hive):
        self.hive = hive

    def cursor(self):
        return FakeCursor(self.hive)

    def close(self):
        pass


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def hive(monkeypatch):
    state = FakeHive()

    def _conn(**kw):
        state.connect_kwargs = kw
        return FakeConn(state)

    pyhive, hive_mod = types.ModuleType("pyhive"), types.ModuleType("pyhive.hive")
    hive_mod.Connection = _conn
    pyhive.hive = hive_mod
    impala, dbapi = types.ModuleType("impala"), types.ModuleType("impala.dbapi")
    dbapi.connect = _conn
    impala.dbapi = dbapi
    for name, m in {"pyhive": pyhive, "pyhive.hive": hive_mod, "impala": impala, "impala.dbapi": dbapi}.items():
        monkeypatch.setitem(sys.modules, name, m)
    return state


FRAME = pd.DataFrame({
    "id": pd.Series([1, 2, 3], dtype="int64"),
    "qty": pd.Series([1, 2, 3], dtype="int32"),
    "amount": [Decimal("12.34"), Decimal("1.50"), None],
    "price": [1.5, 2.5, 3.5],
    "active": [True, False, True],
    "created": pd.to_datetime(["2026-12-14 09:00", "2026-12-14 10:00", "2026-12-13 11:00"]),
    "day": [dt.date(2026, 12, 14)] * 3,
    "blob": [b"a", b"b", b"c"],
    "name": ["a", "b", "c"],
    "dt": ["2026-12-14", "2026-12-14", "2026-12-13"],
    "region": ["us", "eu", "us"],
})

BASE = dict(
    asset_name="orders_hive", upstream_asset_key="orders", host="hive.internal", database="sales",
    table="orders", partition_columns=["dt", "region"], location="hdfs://nn:8020/warehouse/sales.db/orders",
)


def _run(mod, frame=FRAME, **attrs):
    @dg.asset(name="orders")
    def orders():
        return frame

    comp = mod.HiveTableSyncComponent(**{**BASE, **attrs})
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([orders, asset])
    assert result.success
    return result.output_for_node("orders_hive"), result.asset_materializations_for_node("orders_hive")[0].metadata


def _ddl(hive):
    return [s for s in hive.executed if not s.upper().startswith(("SHOW", "DESCRIBE"))]


def test_missing_table_is_created_external_with_mapped_types_then_partitions(mod, hive):
    out, md = _run(mod, table_properties={"parquet.compression": "SNAPPY"})
    pd.testing.assert_frame_equal(out, FRAME)  # passthrough
    ddl = _ddl(hive)
    assert ddl[0] == (
        "CREATE EXTERNAL TABLE IF NOT EXISTS `sales`.`orders` (`id` BIGINT, `qty` INT, `amount` DECIMAL(4,2), "
        "`price` DOUBLE, `active` BOOLEAN, `created` TIMESTAMP, `day` DATE, `blob` BINARY, `name` STRING) "
        "PARTITIONED BY (`dt` STRING, `region` STRING) STORED AS PARQUET "
        "LOCATION 'hdfs://nn:8020/warehouse/sales.db/orders' TBLPROPERTIES ('parquet.compression'='SNAPPY')"
    )
    assert ddl[1:] == [
        "ALTER TABLE `sales`.`orders` ADD IF NOT EXISTS PARTITION (`dt`='2026-12-14', `region`='us') LOCATION 'hdfs://nn:8020/warehouse/sales.db/orders/dt=2026-12-14/region=us'",
        "ALTER TABLE `sales`.`orders` ADD IF NOT EXISTS PARTITION (`dt`='2026-12-14', `region`='eu') LOCATION 'hdfs://nn:8020/warehouse/sales.db/orders/dt=2026-12-14/region=eu'",
        "ALTER TABLE `sales`.`orders` ADD IF NOT EXISTS PARTITION (`dt`='2026-12-13', `region`='us') LOCATION 'hdfs://nn:8020/warehouse/sales.db/orders/dt=2026-12-13/region=us'",
    ]
    assert not any(s.upper().startswith("DESCRIBE") for s in hive.executed)  # nothing to describe
    assert md["created"].value is True and md["partitions_added"].value == 3


def test_existing_table_gets_new_columns_and_only_new_partitions(mod, hive):
    hive.table = {
        "columns": [("id", "bigint"), ("qty", "int"), ("AMOUNT", "decimal(4,2)"), ("price", "double")],
        "partition_columns": [("dt", "string"), ("region", "string")],
        "partitions": ["dt=2026-12-14/region=us", "dt=2026-12-13/region=us"],
    }
    _, md = _run(mod)
    assert _ddl(hive) == [
        "ALTER TABLE `sales`.`orders` ADD COLUMNS (`active` BOOLEAN, `created` TIMESTAMP, `day` DATE, `blob` BINARY, `name` STRING)",
        "ALTER TABLE `sales`.`orders` ADD IF NOT EXISTS PARTITION (`dt`='2026-12-14', `region`='eu') LOCATION 'hdfs://nn:8020/warehouse/sales.db/orders/dt=2026-12-14/region=eu'",
    ]
    assert md["created"].value is False
    assert md["columns_added"].value == ["active", "created", "day", "blob", "name"]


def test_table_in_step_runs_no_ddl(mod, hive):
    hive.table = {
        "columns": [(c, "string") for c in FRAME.columns if c not in ("dt", "region")],
        "partition_columns": [("dt", "string"), ("region", "string")],
        "partitions": ["dt=2026-12-14/region=us", "dt=2026-12-14/region=eu", "dt=2026-12-13/region=us"],
    }
    _run(mod)
    assert _ddl(hive) == []


def test_dry_run_reads_state_but_runs_no_ddl(mod, hive):
    hive.table = {"columns": [("id", "bigint")], "partition_columns": [("dt", "string")], "partitions": []}
    _, md = _run(mod, partition_columns=["dt"], dry_run=True)
    assert _ddl(hive) == []
    assert any(s.startswith("DESCRIBE") for s in hive.executed)
    assert "ADD COLUMNS" in md["statements"].value and "ADD IF NOT EXISTS PARTITION" in md["statements"].value
    assert md["dry_run"].value is True


def test_partition_location_template_matches_dataframe_to_parquet_paths(mod, hive):
    _run(mod, partition_columns=["dt"], partition_location="hdfs://nn:8020/landing/orders/{row.dt}")
    parts = [s for s in _ddl(hive) if "PARTITION" in s and s.startswith("ALTER")]
    assert parts == [
        "ALTER TABLE `sales`.`orders` ADD IF NOT EXISTS PARTITION (`dt`='2026-12-14') LOCATION 'hdfs://nn:8020/landing/orders/2026-12-14'",
        "ALTER TABLE `sales`.`orders` ADD IF NOT EXISTS PARTITION (`dt`='2026-12-13') LOCATION 'hdfs://nn:8020/landing/orders/2026-12-13'",
    ]


def test_column_types_override_int_partition_and_escaped_show_partitions(mod, hive):
    frame = pd.DataFrame({"v": ["x", "y"], "year": [2026, 2025], "ts": ["2026-12-14 10:00:00", "a'b"]})
    hive.table = {"columns": [("v", "string")], "partition_columns": [("year", "int"), ("ts", "string")],
                  "partitions": ["year=2026/ts=2026-12-14 10%3A00%3A00"]}
    _run(mod, frame=frame, partition_columns=["year", "ts"], column_types={"v": "VARCHAR(10)"})
    assert _ddl(hive) == [
        "ALTER TABLE `sales`.`orders` ADD IF NOT EXISTS PARTITION (`year`='2025', `ts`='a\\'b') LOCATION 'hdfs://nn:8020/warehouse/sales.db/orders/year=2025/ts=a\\'b'",
    ]
    hive.table, hive.executed = None, []
    _run(mod, frame=frame, partition_columns=["year"], column_types={"v": "VARCHAR(10)"})
    assert "(`v` VARCHAR(10), `ts` STRING) PARTITIONED BY (`year` BIGINT)" in _ddl(hive)[0]


def test_missing_table_with_create_off_or_missing_partition_column_fails(mod, hive):
    with pytest.raises(dg.Failure, match="does not exist"):
        _run(mod, create_table=False)
    with pytest.raises(dg.Failure, match="not columns of the DataFrame"):
        _run(mod, partition_columns=["nope"])


def test_add_columns_off_only_warns(mod, hive):
    hive.table = {"columns": [("id", "bigint")], "partition_columns": [], "partitions": []}
    _run(mod, partition_columns=[], add_columns=False)
    assert _ddl(hive) == []


def test_connection_uses_hive_query_asset_fields(mod, hive, monkeypatch):
    monkeypatch.setenv("HIVE_PW", "s3cret")
    _run(mod, auth="LDAP", username="etl", password_env_var="HIVE_PW", port=10001)
    assert hive.connect_kwargs == {"host": "hive.internal", "port": 10001, "database": "sales", "auth": "LDAP", "username": "etl", "password": "s3cret"}
    _run(mod, driver="impyla", auth="KERBEROS", use_ssl=True)
    assert hive.connect_kwargs["auth_mechanism"] == "GSSAPI" and hive.connect_kwargs["use_ssl"] is True


def test_bad_storage_format_rejected(mod):
    with pytest.raises(ValueError, match="storage_format"):
        mod.HiveTableSyncComponent(**{**BASE, "storage_format": "DELTA"}).build_defs(None)
