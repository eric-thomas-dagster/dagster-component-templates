"""Committed tests for CassandraWriterComponent: backfill_policy + write path.

Only the external service is faked; the component runs for real under dg.materialize().
Backfill tests use the `dagster/asset_partition_range_*` run tags a real single_run
backfill sets, plus PartitionedMemoryIOManager (the default filesystem IO manager can't
persist/load a multi-partition range) and a discriminating partition-agnostic-upstream
test so the component's own range filter is what narrows the rows.
"""
import dagster as dg
import pandas as pd
import pytest

from .conftest import (
    install_fake_cassandra,

    PartitionedMemoryIOManager,
    daily_upstream,
    load_component_module,
    materialize_upstream_days,
)

RANGE_TAGS = {
    "dagster/asset_partition_range_start": "2024-01-02",
    "dagster/asset_partition_range_end": "2024-01-04",
}


@pytest.fixture()
def mod():
    return load_component_module()


def _unpartitioned_upstream():
    @dg.asset(name="orders_flat")
    def orders_flat() -> pd.DataFrame:
        return pd.DataFrame({"id": [1, 2, 3], "total": [1.5, 2.5, 3.5]})
    return orders_flat


@pytest.fixture()
def fake(monkeypatch):
    return install_fake_cassandra(monkeypatch)


def _component(mod, **kw):
    return mod.CassandraWriterComponent(
        asset_name="to_cassandra", upstream_asset_key=kw.pop("upstream_asset_key", "orders_flat"), keyspace="shop",
        table="orders", **kw)


def _rows(fake):
    (cluster,) = fake.instances
    (session,) = cluster.sessions
    return [values for batch in session.executed for (_p, values) in batch.entries]


def _written_ids(fake):
    # Columns are (id, order_date, total) in the upstream frame; id is column 0.
    return sorted(v[0] for v in _rows(fake))


def test_unpartitioned_write_and_cql(mod, fake):
    sink = _component(mod, hosts=["c1", "c2"], port=9999).build_defs(None).assets[0]
    assert sink.backfill_policy is None
    assert dg.materialize([_unpartitioned_upstream(), sink]).success
    (cluster,) = fake.instances
    assert cluster.hosts == ["c1", "c2"] and cluster.port == 9999 and cluster.auth_provider is None
    (session,) = cluster.sessions
    assert session.keyspace == "shop"
    assert session.prepared == ["INSERT INTO orders (id, total) VALUES (?, ?)"]
    assert _rows(fake) == [(1, 1.5), (2, 2.5), (3, 3.5)]


def test_auth_provider_from_env(mod, fake, monkeypatch):
    monkeypatch.setenv("CASS_U", "cu")
    monkeypatch.setenv("CASS_P", "cp")
    sink = _component(mod, username_env_var="CASS_U", password_env_var="CASS_P").build_defs(None).assets[0]
    assert dg.materialize([_unpartitioned_upstream(), sink]).success
    prov = fake.instances[0].auth_provider
    assert (prov.username, prov.password) == ("cu", "cp")


def _partitioned_component(mod, **kw):
    return _component(mod, upstream_asset_key="orders_src", partition_type="daily", partition_start="2024-01-01",
                      partition_date_column="order_date", **kw)


# ------------------------------------------------------------- backfill_policy

def test_backfill_policy_wired_and_off_by_default(mod, fake):
    assert _partitioned_component(mod).build_defs(None).assets[0].backfill_policy is None
    single = _partitioned_component(mod, backfill_policy="single_run").build_defs(None).assets[0]
    assert single.backfill_policy == dg.BackfillPolicy.single_run()
    multi = _partitioned_component(
        mod, backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2).build_defs(None).assets[0]
    assert multi.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_single_partition_run_writes_only_that_days_rows(mod, fake):
    up = daily_upstream()
    sink = _partitioned_component(mod).build_defs(None).assets[0]
    instance, io = dg.DagsterInstance.ephemeral(), PartitionedMemoryIOManager()
    materialize_upstream_days(up, instance, io, ["2024-01-02", "2024-01-03"])
    r = dg.materialize([up, sink], selection=[sink.key], partition_key="2024-01-03",
                       instance=instance, resources={"io_manager": io})
    assert r.success
    assert _written_ids(fake) == [201, 202]


def test_single_run_backfill_range_writes_every_key_in_range_once(mod, fake):
    up = daily_upstream()
    sink = _partitioned_component(mod, backfill_policy="single_run").build_defs(None).assets[0]
    instance, io = dg.DagsterInstance.ephemeral(), PartitionedMemoryIOManager()
    materialize_upstream_days(up, instance, io, ["2024-01-02", "2024-01-03", "2024-01-04"])
    r = dg.materialize([up, sink], selection=[sink.key], instance=instance,
                       resources={"io_manager": io}, tags=RANGE_TAGS)
    assert r.success
    # All 3 days' rows, each exactly once (no duplicates in the recorded writes).
    assert _written_ids(fake) == [101, 102, 201, 202, 301, 302]
    md = r.asset_materializations_for_node("to_cassandra")[0].metadata
    assert md["row_count"].value == 6


def test_range_filter_actually_runs_on_a_partition_agnostic_upstream(mod, fake):
    """The upstream here is NOT partitioned, so it always hands over all 3 days of
    rows; only the component's own range filter can narrow them to the 2-day range."""
    @dg.asset(name="orders_src")
    def all_days() -> pd.DataFrame:
        return pd.concat([
            pd.DataFrame({"id": [d * 10 + 1, d * 10 + 2],
                          "order_date": [f"2024-01-0{d} 09:00:00", f"2024-01-0{d} 18:00:00"],
                          "total": [1.5, 2.5]})
            for d in (2, 3, 4)
        ], ignore_index=True)

    sink = _partitioned_component(mod, backfill_policy="single_run").build_defs(None).assets[0]
    r = dg.materialize([all_days, sink], tags={
        "dagster/asset_partition_range_start": "2024-01-03",
        "dagster/asset_partition_range_end": "2024-01-04"})
    assert r.success
    assert _written_ids(fake) == [31, 32, 41, 42]


def _write(mod, fake, frame, types=None, **kw):
    """Materialize `frame` through the sink; return the bound rows."""
    from types import SimpleNamespace

    @dg.asset(name="orders_flat")
    def orders_flat() -> pd.DataFrame:
        return frame

    if types:
        class Prepared(str):
            column_metadata = [SimpleNamespace(name=n, type=SimpleNamespace(typename=t)) for n, t in types.items()]

        def connect(self, keyspace, _connect=fake.connect):
            session = _connect(self, keyspace)
            session.prepare = Prepared
            return session

        fake = type("TypedCluster", (fake,), {"connect": connect})
        import cassandra.cluster
        cassandra.cluster.Cluster = fake
    comp = _component(mod, **kw)
    assert dg.materialize([orders_flat, *comp.build_defs(None).assets]).success
    cluster = fake.instances[-1]
    return cluster, [values for batch in cluster.sessions[0].executed for _, values in batch.entries]


def test_missing_values_are_null_never_nan(mod, fake):
    frame = pd.DataFrame({"id": [1, 2], "total": [1.5, None], "name": ["a", None], "at": [pd.Timestamp("2024-01-01"), pd.NaT]})
    _, rows = _write(mod, fake, frame)
    assert rows[1] == (2, None, None, None)


def test_null_values_keep_leaves_the_column_unset(mod, fake):
    frame = pd.DataFrame({"id": [1, 2], "total": [1.5, None], "tags": [["x"], None]})
    _, rows = _write(mod, fake, frame, null_values="keep")
    assert rows == [(1, 1.5, ["x"]), (2, "<unset>", "<unset>")]


def test_values_follow_the_column_type(mod, fake):
    import uuid

    key = "1d044d80-f017-4d23-beec-48c9de49727b"
    frame = pd.DataFrame({"id": [key, key], "code": [key, "x"], "n": [3.0, None], "ratio": [3.0, 1.0]})
    _, rows = _write(mod, fake, frame, types={"id": "uuid", "code": "text", "n": "int", "ratio": "double"})
    assert rows[0] == (uuid.UUID(key), key, 3, 3.0)
    assert isinstance(rows[0][2], int) and isinstance(rows[0][3], float)
    assert rows[1][2] is None


def test_hosts_as_one_string(mod, fake):
    cluster, _ = _write(mod, fake, pd.DataFrame({"id": [1]}), hosts="one.example, two.example")
    assert cluster.hosts == ["one.example", "two.example"]


def test_the_connection_is_closed_also_after_an_error(mod, fake):
    cluster, _ = _write(mod, fake, pd.DataFrame({"id": [1]}))
    assert cluster.closed
    import cassandra.cluster

    def broken(self, keyspace, _connect=fake.connect):
        session = _connect(self, keyspace)
        session.execute = lambda batch: 1 / 0
        return session

    cassandra.cluster.Cluster = type("Broken", (fake,), {"connect": broken})
    with pytest.raises(ZeroDivisionError):
        dg.materialize([_unpartitioned_upstream(), *_component(mod).build_defs(None).assets])
    assert fake.instances[-1].closed
