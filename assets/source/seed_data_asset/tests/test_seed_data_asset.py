"""Committed tests for SeedDataAssetComponent.

DuckDB-file destination runs against a REAL local DuckDB file (the actual lazy-build/idempotency
path, not mocked). The sql_resource_key destination runs against a REAL local SQLAlchemy sqlite
engine (the component's SQLAlchemy .to_sql() fallback path -- sqlite3 raw connections don't expose
.register(), so this exercises the genuinely different code path from the DuckDB fast path). The
S3 destination mocks only the unavoidable network boundary (a fake boto3-shaped client backed by
an in-memory dict), same convention as this repo's other S3-writing components' tests.
"""
import duckdb
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _columns_spec():
    return [
        {"name": "order_id", "rule": "sequence"},
        {"name": "customer_id", "rule": "range", "min": 1, "max": 40, "format": "C{value:03d}"},
        {"name": "total", "rule": "range", "min": 8, "max": 480, "value_type": "float", "round_digits": 2},
    ]


def _make_component(mod, **overrides):
    kwargs = dict(asset_name="seed/orders", row_count=50, seed=7, columns=_columns_spec())
    kwargs.update(overrides)
    return mod.SeedDataAssetComponent(**kwargs)


def _materialize(component, resources=None):
    import dagster as dg

    asset_def = component.build_defs(None).assets[0]
    return dg.materialize([asset_def], resources=resources or {})


def _op_name(component):
    return component.build_defs(None).assets[0].op.name


# ── DuckDB destination: determinism + idempotency + force_rebuild ───────────────────────────────

def test_duckdb_build_is_deterministic_across_separate_invocations(mod, tmp_path):
    """Two independent component instances (simulating two separate processes/pods), same seed,
    each building its OWN fresh duckdb file, must produce byte-identical rows."""
    db1 = str(tmp_path / "a.duckdb")
    db2 = str(tmp_path / "b.duckdb")
    c1 = _make_component(mod, duckdb_path=db1, table_name="orders")
    c2 = _make_component(mod, duckdb_path=db2, table_name="orders")

    r1 = _materialize(c1)
    r2 = _materialize(c2)
    assert r1.success and r2.success

    conn1 = duckdb.connect(db1)
    conn2 = duckdb.connect(db2)
    rows1 = conn1.execute("SELECT * FROM orders ORDER BY order_id").fetchall()
    rows2 = conn2.execute("SELECT * FROM orders ORDER BY order_id").fetchall()
    conn1.close()
    conn2.close()

    assert rows1 == rows2
    assert len(rows1) == 50


def test_duckdb_second_materialize_is_a_no_op_without_force_rebuild(mod, tmp_path):
    db_path = str(tmp_path / "orders.duckdb")
    component = _make_component(mod, duckdb_path=db_path, table_name="orders")

    first = _materialize(component)
    assert first.success
    md1 = first.asset_materializations_for_node(_op_name(component))[0].metadata
    assert md1["built"].value is True
    assert md1["rows_written"].value == 50

    conn = duckdb.connect(db_path)
    conn.execute("UPDATE orders SET total = -999 WHERE order_id = 1")
    conn.close()

    second = _materialize(component)
    assert second.success
    md2 = second.asset_materializations_for_node(_op_name(component))[0].metadata
    assert md2["built"].value is False

    # The hand-edit survives -- proof the second materialize really skipped rebuilding.
    conn = duckdb.connect(db_path)
    marker = conn.execute("SELECT total FROM orders WHERE order_id = 1").fetchone()[0]
    conn.close()
    assert marker == -999


def test_duckdb_force_rebuild_always_rebuilds(mod, tmp_path):
    db_path = str(tmp_path / "orders.duckdb")
    component = _make_component(mod, duckdb_path=db_path, table_name="orders", force_rebuild=True)

    first = _materialize(component)
    assert first.success

    conn = duckdb.connect(db_path)
    conn.execute("UPDATE orders SET total = -999 WHERE order_id = 1")
    conn.close()

    second = _materialize(component)
    assert second.success
    md2 = second.asset_materializations_for_node(_op_name(component))[0].metadata
    assert md2["built"].value is True

    # Rebuilt from scratch -- the hand-edit is gone, back to the deterministic value.
    conn = duckdb.connect(db_path)
    row = conn.execute("SELECT total FROM orders WHERE order_id = 1").fetchone()
    conn.close()
    assert row[0] != -999


def test_extra_rows_are_appended_verbatim(mod, tmp_path):
    db_path = str(tmp_path / "orders.duckdb")
    component = _make_component(
        mod, duckdb_path=db_path, table_name="orders", row_count=5,
        extra_rows=[
            {"order_id": 201, "customer_id": "C017", "total": 9800.0},
            {"order_id": 202, "customer_id": "C031", "total": 15250.5},
            {"order_id": 203, "customer_id": "C004", "total": -42.0},
        ],
    )
    result = _materialize(component)
    assert result.success
    conn = duckdb.connect(db_path)
    rows = conn.execute("SELECT order_id, customer_id, total FROM orders ORDER BY order_id").fetchall()
    conn.close()
    assert len(rows) == 8
    assert rows[-3:] == [(201, "C017", 9800.0), (202, "C031", 15250.5), (203, "C004", -42.0)]


# ── Inline rows mode (simplest case) ─────────────────────────────────────────────────────────

def test_inline_rows_mode(mod, tmp_path):
    db_path = str(tmp_path / "literal.duckdb")
    component = mod.SeedDataAssetComponent(
        asset_name="seed/literal",
        rows=[{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}],
        duckdb_path=db_path,
        table_name="literal_rows",
    )
    result = _materialize(component)
    assert result.success
    conn = duckdb.connect(db_path)
    rows = conn.execute("SELECT id, name FROM literal_rows ORDER BY id").fetchall()
    conn.close()
    assert rows == [(1, "alpha"), (2, "beta")]


# ── sql_resource_key destination: real SQLAlchemy sqlite engine (the to_sql() fallback path --
#    a plain sqlite3 connection has no .register(), so this is NOT the duckdb fast path) ────────

class FakeSqlAlchemyResource:
    def __init__(self, engine):
        self._engine = engine

    def get_connection(self):
        return self._engine.connect()


def test_sql_resource_key_destination_uses_sqlalchemy_fallback(mod, tmp_path):
    from sqlalchemy import create_engine, text

    db_file = tmp_path / "sqlite.db"
    engine = create_engine(f"sqlite:///{db_file}")
    component = _make_component(mod, sql_resource_key="warehouse", table_name="orders", row_count=10, duckdb_path=None)

    result = _materialize(component, resources={"warehouse": FakeSqlAlchemyResource(engine)})
    assert result.success

    with engine.connect() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM orders")).scalar()
    assert count == 10


def test_sql_resource_key_second_materialize_is_a_no_op(mod, tmp_path):
    from sqlalchemy import create_engine, text

    db_file = tmp_path / "sqlite2.db"
    engine = create_engine(f"sqlite:///{db_file}")
    component = _make_component(mod, sql_resource_key="warehouse", table_name="orders", row_count=10, duckdb_path=None)
    resources = {"warehouse": FakeSqlAlchemyResource(engine)}

    first = _materialize(component, resources=resources)
    assert first.success

    with engine.begin() as conn:
        conn.execute(text("UPDATE orders SET total = -999 WHERE order_id = 1"))

    second = _materialize(component, resources=resources)
    assert second.success
    md2 = second.asset_materializations_for_node(_op_name(component))[0].metadata
    assert md2["built"].value is False

    with engine.connect() as conn:
        marker = conn.execute(text("SELECT total FROM orders WHERE order_id = 1")).scalar()
    assert marker == -999


# ── S3 parquet destination: mocks only the network boundary (a fake boto3-shaped client) ────────

class FakeS3Client:
    def __init__(self):
        self.objects = {}

    def head_object(self, Bucket, Key):
        key = (Bucket, Key)
        if key not in self.objects:
            raise Exception("NoSuchKey")
        return {}

    def put_object(self, Bucket, Key, Body):
        self.objects[(Bucket, Key)] = Body


class FakeS3Resource:
    def __init__(self, client):
        self._client = client

    def get_client(self):
        return self._client


def test_s3_destination_builds_once_and_is_idempotent(mod):
    import io
    import pandas as pd

    client = FakeS3Client()
    component = _make_component(
        mod, s3_path="s3://demo-bucket/fixtures/orders.parquet", s3_resource_key="s3", row_count=10, duckdb_path=None,
    )
    resources = {"s3": FakeS3Resource(client)}

    first = _materialize(component, resources=resources)
    assert first.success
    md1 = first.asset_materializations_for_node(_op_name(component))[0].metadata
    assert md1["built"].value is True

    body = client.objects[("demo-bucket", "fixtures/orders.parquet")]
    df = pd.read_parquet(io.BytesIO(body))
    assert len(df) == 10

    # Mutate the stored bytes directly to prove a second materialize is a true no-op.
    client.objects[("demo-bucket", "fixtures/orders.parquet")] = b"not-really-parquet"

    second = _materialize(component, resources=resources)
    assert second.success
    md2 = second.asset_materializations_for_node(_op_name(component))[0].metadata
    assert md2["built"].value is False
    assert client.objects[("demo-bucket", "fixtures/orders.parquet")] == b"not-really-parquet"


def test_s3_destination_force_rebuild(mod):
    client = FakeS3Client()
    component = _make_component(
        mod, s3_path="s3://demo-bucket/fixtures/orders.parquet", s3_resource_key="s3", row_count=10,
        duckdb_path=None, force_rebuild=True,
    )
    resources = {"s3": FakeS3Resource(client)}

    _materialize(component, resources=resources)
    client.objects[("demo-bucket", "fixtures/orders.parquet")] = b"stale-marker"

    second = _materialize(component, resources=resources)
    assert second.success
    md2 = second.asset_materializations_for_node(_op_name(component))[0].metadata
    assert md2["built"].value is True
    assert client.objects[("demo-bucket", "fixtures/orders.parquet")] != b"stale-marker"


# ── Validation ───────────────────────────────────────────────────────────────────────────────

def test_requires_exactly_one_of_rows_or_columns(mod):
    with pytest.raises(ValueError, match="exactly one of 'rows' or 'columns'"):
        mod.SeedDataAssetComponent(asset_name="x", duckdb_path="/tmp/x.duckdb")
    with pytest.raises(ValueError, match="exactly one of 'rows' or 'columns'"):
        mod.SeedDataAssetComponent(
            asset_name="x", duckdb_path="/tmp/x.duckdb",
            rows=[{"a": 1}], columns=[{"name": "a", "rule": "sequence"}], row_count=1,
        )


def test_columns_requires_row_count(mod):
    with pytest.raises(ValueError, match="requires 'row_count'"):
        mod.SeedDataAssetComponent(
            asset_name="x", duckdb_path="/tmp/x.duckdb", columns=[{"name": "a", "rule": "sequence"}],
        )


def test_requires_exactly_one_destination(mod):
    with pytest.raises(ValueError, match="exactly one destination"):
        mod.SeedDataAssetComponent(asset_name="x", rows=[{"a": 1}])
    with pytest.raises(ValueError, match="exactly one destination"):
        mod.SeedDataAssetComponent(
            asset_name="x", rows=[{"a": 1}], duckdb_path="/tmp/x.duckdb", s3_path="s3://b/k.parquet",
        )


def test_unknown_column_rule_rejected(mod):
    with pytest.raises(ValueError, match="unknown rule"):
        mod.SeedDataAssetComponent(
            asset_name="x", duckdb_path="/tmp/x.duckdb", row_count=5,
            columns=[{"name": "a", "rule": "bogus"}],
        )


def test_literal_rule_requires_values(mod):
    with pytest.raises(ValueError, match="requires 'values'"):
        mod.SeedDataAssetComponent(
            asset_name="x", duckdb_path="/tmp/x.duckdb", row_count=5,
            columns=[{"name": "a", "rule": "literal"}],
        )


def test_literal_rule_cycles_values(mod, tmp_path):
    db_path = str(tmp_path / "lit.duckdb")
    component = mod.SeedDataAssetComponent(
        asset_name="seed/lit", duckdb_path=db_path, table_name="t", row_count=5,
        columns=[
            {"name": "id", "rule": "sequence"},
            {"name": "bucket", "rule": "literal", "values": ["a", "b"]},
        ],
    )
    _materialize(component)
    conn = duckdb.connect(db_path)
    rows = conn.execute("SELECT bucket FROM t ORDER BY id").fetchall()
    conn.close()
    assert [r[0] for r in rows] == ["a", "b", "a", "b", "a"]
