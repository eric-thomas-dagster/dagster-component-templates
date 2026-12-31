"""Steps that run SQL can use a database connection that is set up once. Every step runs for real twice: on DuckDB through a
connection that only has get_connection() (like Snowflake, MySQL or Redshift), and on SQLite through one with get_engine()."""
import contextlib
import importlib.util
import json
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import duckdb
import pytest
import sqlalchemy as sa

ROOT = Path(__file__).resolve().parent.parent
WAREHOUSE = ["warehouse_" + x for x in ("dedup", "filter", "formula", "multi_field_formula", "multi_row_formula", "summarize",
                                       "top_n_per_group", "union", "pipeline")]
SOURCES = ["database_query", "dataframe_from_sql", "dataframe_from_table"]
JOBS = ["sql_command_job", "warehouse_maintenance_job", "iceberg_maintenance_job"]
COPIES = WAREHOUSE + SOURCES + JOBS + ["sql_transform", "sql_server_change_tracking_asset"]
INTERPRETERS = [x + "_pipeline" for x in ("pandas", "polars", "pyspark", "snowpark", "snowflake", "databricks", "ml")]  # and warehouse_pipeline
ROWS = [(1, "a", 10.0, "paid"), (2, "a", 30.0, "paid"), (3, "b", 5.0, "open")]


def _dir(name):
    return next(p.parent for p in ROOT.glob(f"*/**/{name}/component.py"))


def _module(name):
    spec = importlib.util.spec_from_file_location(f"sqlconn_{name}", _dir(name) / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _defs(name, attributes):
    module = _module(name)
    cls = next(c for n, c in vars(module).items() if n.endswith("Component") and getattr(c, "__module__", "") == module.__name__)
    return cls(**attributes).build_defs(None)


class PlainDatabase(dg.ConfigurableResource):
    path: str

    @contextlib.contextmanager
    def get_connection(self):
        with duckdb.connect(self.path) as connection:
            yield connection


class EngineDatabase(dg.ConfigurableResource):
    path: str

    def get_engine(self):
        return sa.create_engine(f"sqlite:///{self.path}")


class Database:
    def __init__(self, kind, folder):
        self.kind, path = kind, str(folder / kind)
        self.connection = (PlainDatabase if kind == "plain" else EngineDatabase)(path=path)
        self.dialect = "duckdb" if kind == "plain" else "postgres"
        self.run("CREATE TABLE orders (id INTEGER, grp VARCHAR(9), amount FLOAT, status VARCHAR(9))",
                 *(f"INSERT INTO orders VALUES {row}" for row in ROWS))

    def run(self, *statements):
        if self.kind == "plain":
            with self.connection.get_connection() as c:
                return [c.execute(s).fetchall() for s in statements][-1]
        with self.connection.get_engine().begin() as c:
            results = [c.exec_driver_sql(s) for s in statements]
            return [tuple(r) for r in results[-1].fetchall()] if results[-1].returns_rows else []


@pytest.fixture(params=["plain", "engine"])
def database(request, tmp_path, monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)  # nothing but the connection says where the database is
    return Database(request.param, tmp_path)


def _materialize(database, defs):
    assets = [a.with_attributes() if hasattr(a, "with_attributes") else a for a in defs.assets]
    result = dg.materialize([*assets, *(defs.asset_checks or [])], resources={"db": database.connection}, raise_on_error=False)
    why = [((e.cause or e).cls_name, (e.cause or e).message) for x in result.all_events if x.is_step_failure for e in [x.step_failure_data.error]]
    assert not why, why
    return result


ONE = {"asset_name": "out", "resource_key": "db", "upstream_table": "orders", "output_table": "result"}
CASES = {
    "warehouse_filter": ({"predicate": "status = 'paid'"}, "SELECT id FROM result ORDER BY id", [(1,), (2,)]),
    "warehouse_dedup": ({"subset": ["grp"], "order_by": ["amount"], "descending": True}, "SELECT id FROM result ORDER BY id", [(2,), (3,)]),
    "warehouse_formula": ({"expressions": {"double": "amount * 2"}}, "SELECT double FROM result ORDER BY id", [(20,), (60,), (10,)]),
    "warehouse_multi_field_formula": ({"expression": "UPPER({col})", "columns": ["grp"], "output_mode": "add_suffix"}, "SELECT COUNT(*) FROM result", [(3,)]),
    "warehouse_multi_row_formula": ({"partition_by": ["grp"], "order_by": ["id"], "expressions": {"total": {"kind": "running_total", "col": "amount"}}},
                                    "SELECT total FROM result ORDER BY id", [(10,), (40,), (5,)]),
    "warehouse_summarize": ({"group_by": ["grp"], "aggregations": {"total": {"col": "amount", "agg": "sum"}}},
                            "SELECT grp, total FROM result ORDER BY grp", [("a", 40), ("b", 5)]),
    "warehouse_top_n_per_group": ({"group_by": ["grp"], "sort_by": "amount", "n": 1}, "SELECT id FROM result ORDER BY id", [(2,), (3,)]),
}


@pytest.mark.parametrize("name", CASES)
def test_warehouse_steps(database, name):
    attributes, query, expected = CASES[name]
    for _ in range(2):  # the second run replaces the table
        _materialize(database, _defs(name, {**ONE, "dialect": database.dialect, **attributes}))
    assert database.run(query) == expected


def test_warehouse_union(database):
    attributes = {**ONE, "dialect": database.dialect, "upstream_tables": ["orders", "orders"]}
    del attributes["upstream_table"]
    _materialize(database, _defs("warehouse_union", attributes))
    assert database.run("SELECT COUNT(*) FROM result") == [(6,)]


PAID = {"id": "paid", "source": {"upstream_table": "orders"}, "operations": [{"op": "filter", "predicate": "status = 'paid'"}]}


@pytest.mark.parametrize("sinks", [1, 2])
def test_warehouse_pipeline(database, sinks):
    pipeline = {"asset_name": "out", "resource_key": "db", "dialect": database.dialect, "steps": [PAID],
                "sinks": [{"asset_name": f"sink_{i}", "table": f"result_{i}", "from": "paid"} for i in range(sinks)]}
    result = _materialize(database, _defs("warehouse_pipeline", pipeline))
    assert database.run(f"SELECT COUNT(*) FROM result_{sinks - 1}") == [(2,)]
    schema = [m for e in result.get_asset_materialization_events() for k, m in e.materialization.metadata.items() if "column_schema" in k]
    assert len(schema) == sinks and [c.name for c in schema[0].schema.columns] == ["id", "grp", "amount", "status"]


def test_warehouse_pipeline_with_control_flow(database):
    pipeline = {"asset_name": "out", "resource_key": "db", "dialect": database.dialect, "steps": [
        {"name": "groups", "op": "lookup", "first_row_only": False, "query": "SELECT DISTINCT grp FROM orders ORDER BY grp"},
        {"name": "each", "op": "foreach", "items": "@activity('groups').output.value", "depends_on": "groups", "steps": [
            {"id": "one", "source": {"upstream_table": "orders"}, "operations": [{"op": "filter", "predicate": "grp = @{item().grp}"}]},
            {"name": "save", "op": "write", "from": "one", "depends_on": "one", "mode": "replace", "table": "result_@{item().grp}"}]}]}
    _materialize(database, _defs("warehouse_pipeline", pipeline))
    assert [database.run(f"SELECT COUNT(*) FROM result_{g}") for g in "ab"] == [[(2,)], [(1,)]]


class WatchedDuckDB(dg.ConfigurableResource):
    """DuckDB, noting each connection that was opened while another one was closing: DuckDB 1.5 sometimes refuses that."""
    path: str

    @contextlib.contextmanager
    def get_connection(self):
        if CLOSING:
            OVERLAPS.append(threading.current_thread().name)
        connection = duckdb.connect(self.path)
        try:
            yield connection
        finally:
            CLOSING.append(1)
            time.sleep(0.02)  # long enough for the other threads to get to their next connection
            connection.close()
            CLOSING.pop()


CLOSING, OVERLAPS = [], []


@pytest.mark.parametrize("steps", [
    [{"id": "one", "source": {"upstream_table": "orders"}},
     {"name": "save", "op": "write", "from": "one", "depends_on": "one", "mode": "replace", "table": "result_@{item().id}"}],
    [{"name": "look", "op": "lookup", "resource_key": "db", "query": "SELECT @{item().id} AS id"}],
], ids=["write", "lookup"])
def test_a_parallel_foreach_never_opens_duckdb_while_it_closes(tmp_path, steps):
    database = Database("plain", tmp_path)
    database.run("CREATE TABLE items AS SELECT range AS id FROM range(12)")
    database.connection = WatchedDuckDB(path=database.connection.path)
    OVERLAPS.clear()
    _materialize(database, _defs("warehouse_pipeline", {"asset_name": "out", "resource_key": "db", "dialect": "duckdb", "steps": [
        {"name": "ids", "op": "lookup", "first_row_only": False, "query": "SELECT id FROM items"},
        {"name": "each", "op": "foreach", "items": "@activity('ids').output.value", "depends_on": "ids", "batch_count": 4, "steps": steps}]}))
    assert not OVERLAPS


FRAME = {"kind": "inline", "rows": [{"id": 1}, {"id": 2}, {"id": 3}]}
FRAME_SINK = {"kind": "table", "if_exists": "replace", "resource_key": "db", "table": "result_@{item().id}"}


@pytest.mark.parametrize("name", ["pandas_pipeline", "polars_pipeline"])
@pytest.mark.parametrize("steps", [
    [{"id": "one", "source": {"kind": "sql", "resource_key": "db", "query": "SELECT @{item().id} AS id"}}],
    [{"id": "one", "source": FRAME}, {"name": "save", "op": "write", "from": "one", "depends_on": "one", **FRAME_SINK}],
    [{"name": "look", "op": "lookup", "resource_key": "db", "query": "SELECT @{item().id} AS id"}],
    [{"name": "copy", "op": "copy", "source": FRAME, "sink": FRAME_SINK,
      "pre_copy_script": "CREATE OR REPLACE TABLE before_@{item().id} AS SELECT 1 AS id"}],
], ids=["source", "write", "lookup", "copy"])
def test_a_parallel_foreach_over_dataframes_never_opens_duckdb_while_it_closes(tmp_path, name, steps):
    pytest.importorskip(name.split("_")[0])
    database = Database("plain", tmp_path)
    database.run("CREATE TABLE items AS SELECT range AS id FROM range(12)")
    database.connection = WatchedDuckDB(path=database.connection.path)
    OVERLAPS.clear()
    _materialize(database, _defs(name, {"asset_name": "out", "steps": [
        {"name": "ids", "op": "lookup", "first_row_only": False, "resource_key": "db", "query": "SELECT id FROM items"},
        {"name": "each", "op": "foreach", "items": "@activity('ids').output.value", "depends_on": "ids", "batch_count": 4, "steps": steps}]}))
    assert not OVERLAPS
    if steps[-1].get("op") in ("write", "copy"):
        assert database.run("SELECT COUNT(*) FROM result_11") == [(3,)]


ORDERS = {"kind": "warehouse_query", "resource_key": "db", "sql": "SELECT * FROM orders"}


@pytest.mark.parametrize("steps", [
    [{"id": "one", "source": {**ORDERS, "sql": "SELECT @{item().id} AS id"}}],
    [{"name": "look", "op": "lookup", "resource_key": "db", "query": "SELECT @{item().id} AS id"}],
    [{"name": "save", "op": "write", "input": "base", "resource_key": "db", "table": "result_@{item().id}"}],
], ids=["source", "lookup", "write"])
def test_a_parallel_foreach_in_ml_pipeline_never_opens_duckdb_while_it_closes(tmp_path, steps):
    database = Database("plain", tmp_path)
    database.run("CREATE TABLE items AS SELECT range AS id FROM range(12)")
    database.connection = WatchedDuckDB(path=database.connection.path)
    OVERLAPS.clear()
    _materialize(database, _defs("ml_pipeline", {
        "asset_name_prefix": "m", "source": ORDERS, "target_column": "id", "feature_columns": ["amount"], "parameters": {"unused": 1}, "steps": [
            {"name": "ids", "op": "lookup", "first_row_only": False, "resource_key": "db", "query": "SELECT id FROM items"},
            {"id": "base", "source": ORDERS, "depends_on": "ids"},
            {"name": "each", "op": "foreach", "items": "@activity('ids').output.value", "depends_on": "base", "batch_count": 4, "steps": steps}]}))
    assert not OVERLAPS
    if "table" in steps[0]:
        assert database.run("SELECT COUNT(*) FROM result_11") == [(3,)]


def _lookup_side_by_side(name, connection):
    """Run a component's lookups in 4 threads, as a parallel foreach does, without its Snowflake or Spark session."""
    module = _module(name)
    engine = next(c for n, c in vars(module).items() if n.endswith("Engine") and c.__module__ == module.__name__ and hasattr(c, "read"))
    engine = type("Engine", (engine,), {"__init__": lambda self: None, "from_pandas": lambda self, df: df, "as_frame": lambda self, df: df})()
    run = SimpleNamespace(resources=SimpleNamespace(db=connection))
    with ThreadPoolExecutor(4) as pool:
        frames = list(pool.map(lambda i: engine.read({"resource_key": "db", "query": f"SELECT {i} AS id"}, run), range(12)))
    return [int(frame["id"][0]) for frame in frames]


@pytest.mark.parametrize("name", ["pyspark_pipeline", "snowpark_pipeline", "snowflake_pipeline", "databricks_pipeline"])
def test_parallel_lookups_never_open_duckdb_while_it_closes(tmp_path, name):
    OVERLAPS.clear()
    assert _lookup_side_by_side(name, WatchedDuckDB(path=str(tmp_path / "db"))) == list(range(12))
    assert not OVERLAPS


@pytest.mark.parametrize("name", INTERPRETERS + ["warehouse_pipeline"])
def test_a_duckdb_connection_waits_for_the_others_to_finish_opening(name):
    """A thread can get a DuckDB file that another thread is still opening, before "pandas_scan" exists there."""
    module, started, quick, finished = _module(name), threading.Event(), threading.Event(), threading.Event()

    class Slow:
        def get_connection(self):
            started.set()
            assert quick.wait(10)
            time.sleep(0.05)  # time for the quick one to be used too early
            finished.set()
            return duckdb.connect()

    class Quick:
        def get_connection(self):
            assert started.wait(10)
            connection = duckdb.connect()
            quick.set()
            return connection

    def use(resource):
        with module._acquire_connection(resource, "db"):
            return finished.is_set()

    with ThreadPoolExecutor(2) as pool:
        assert [done.result() for done in [pool.submit(use, Slow()), pool.submit(use, Quick())]] == [True, True]


def test_connections_still_open_and_query_side_by_side():
    door, together = _module("warehouse_pipeline")._ConnectionDoor(), threading.Barrier(2, timeout=10)

    def use():
        with door.opening():
            together.wait()  # both threads are opening
        together.wait()  # both have a connection
        with door.closing(object()):
            together.wait()  # only DuckDB connections close one at a time

    with ThreadPoolExecutor(2) as pool:
        for done in [pool.submit(use) for _ in range(2)]:
            done.result()


def test_warehouse_pipeline_dry_run_needs_no_connection():
    defs = _defs("warehouse_pipeline", {"asset_name": "out", "resource_key": "db", "dialect": "duckdb", "dry_run": True,
                                        "source": {"upstream_table": "orders"}, "operations": [{"op": "filter", "predicate": "1=1"}], "output_table": "r"})
    assert dg.materialize(list(defs.assets)).success


@pytest.mark.parametrize("name,attributes,rows", [
    ("database_query", {"query": "SELECT * FROM orders WHERE amount > 5"}, 2),
    ("dataframe_from_sql", {"query": "SELECT * FROM orders WHERE amount > 5"}, 2),
    ("dataframe_from_table", {"table_name": "orders"}, 3),
    ("dataframe_from_table", {"table_name": "orders", "columns": ["id", "grp", "amount", "status"], "where_clause": "amount > 5"}, 2),
    ("sql_transform", {"sql": "SELECT * FROM orders WHERE amount > 5", "return_dataframe": True}, 2),
])
def test_reading(database, name, attributes, rows):
    frame = _materialize(database, _defs(name, {"asset_name": "out", "resource_key": "db", **attributes})).output_for_node("out")
    assert len(frame) == rows and list(frame.columns) == ["id", "grp", "amount", "status"]


def test_sql_transform_writes_and_checks(database):
    attributes = {"asset_name": "out", "resource_key": "db", "sql": "SELECT * FROM orders", "destination_table": "copy",
                  "checks": [{"name": "no_open", "sql": "SELECT COUNT(*) FROM copy WHERE status = 'open'"}]}
    result = _materialize(database, _defs("sql_transform", attributes))
    assert database.run("SELECT COUNT(*) FROM copy") == [(3,)]
    assert [(e.check_name, e.passed) for e in result.get_asset_check_evaluations()] == [("no_open", False)]


def test_sql_transform_overwrites_one_partition(database):
    attributes = {"asset_name": "out", "resource_key": "db", "destination_table": "daily", "if_exists": "overwrite_partition",
                  "sql": "SELECT '{{ partition_key }}' AS grp, COUNT(*) AS n FROM orders WHERE grp = '{{ partition_key }}'",
                  "partition_columns": {"grp": "grp"}, "partition_type": "static", "partition_values": "a,o'k"}
    asset = _defs("sql_transform", attributes).assets
    for key in ("a", "a"):
        assert dg.materialize(list(asset), partition_key=key, resources={"db": database.connection}).success
    assert database.run("SELECT grp, n FROM daily") == [("a", 2)]


def test_a_failed_statement_leaves_the_table_alone(tmp_path):
    database = Database("plain", tmp_path)
    engine = _module("sql_transform")._PlainEngine(database.connection)
    with pytest.raises(duckdb.Error):
        with engine.begin() as connection:
            connection.exec_driver_sql("DELETE FROM orders")
            connection.exec_driver_sql("SELECT * FROM nowhere")
    assert database.run("SELECT COUNT(*) FROM orders") == [(3,)]


@pytest.mark.parametrize("name,attributes", [
    ("sql_command_job", {"sql": "DELETE FROM orders WHERE id = 1; DELETE FROM orders WHERE id = 2"}),
    ("warehouse_maintenance_job", {"statements": ["DELETE FROM orders WHERE id = 1", "DELETE FROM orders WHERE id = 2"]}),
])
def test_jobs(database, name, attributes):
    defs = _defs(name, {"job_name": "job", "resource_key": "db", **attributes})
    assert dg.Definitions(jobs=defs.jobs, resources={"db": database.connection}).get_job_def("job").execute_in_process().success
    assert database.run("SELECT id FROM orders") == [(3,)]


def test_iceberg_maintenance_sends_its_statement_to_the_connection():
    sent = []

    class Cursor:
        description = None

        def execute(self, statement):
            sent.append(statement)

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            sent.append("closed")

    class Trino:
        def get_connection(self):
            return Connection()

    defs = _defs("iceberg_maintenance_job", {"job_name": "job", "resource_key": "db", "engine": "trino", "tables": ["s.t"], "operations": ["optimize"]})
    assert dg.Definitions(jobs=defs.jobs, resources={"db": dg.ResourceDefinition.hardcoded_resource(Trino())}).get_job_def("job").execute_in_process().success
    assert "s.t" in sent[0] and sent[-1] == "closed"


def test_change_tracking_reads_through_the_connection(tmp_path, monkeypatch):
    module, seen = _module("sql_server_change_tracking_asset"), []
    monkeypatch.setattr(module, "_read_changes", lambda connection, *a: (seen.append(connection.execute(sa.text("SELECT 1")).scalar()), (__import__("pandas").DataFrame({"a": [1]}), 7))[1])
    component = module.SqlServerChangeTrackingAssetComponent if hasattr(module, "SqlServerChangeTrackingAssetComponent") else next(
        c for n, c in vars(module).items() if n.endswith("Component") and c.__module__ == module.__name__)
    defs = component(asset_name="out", resource_key="db", schema_name="dbo", table_name="t", primary_key_columns=["id"], columns=["id"]).build_defs(None)
    _materialize(Database("engine", tmp_path), defs)
    assert seen == [1]


def test_lookup_reads_its_reference_through_the_connection(database):
    @dg.asset
    def main():
        import pandas as pd
        return pd.DataFrame({"id": [1, 3]})

    defs = _defs("lookup", {"asset_name": "out", "upstream_asset_key": "main", "reference_query": "SELECT id, grp FROM orders",
                            "reference_resource_key": "db", "on": ["id"]})
    result = dg.materialize([main, *defs.assets], resources={"db": database.connection})
    assert list(result.output_for_node("out")["grp"]) == ["a", "b"]


def test_values_are_quoted():
    module, sent = _module("sql_transform"), []

    class Cursor:
        description = None
        execute = staticmethod(sent.append)

    connection = module._PlainConnection(type("C", (), {"cursor": lambda self: Cursor()})())
    connection.execute("SELECT :a, :b, :c, '10:30', x::date, :other", {"a": "o'k", "b": 2, "c": None})
    assert sent == ["SELECT 'o''k', 2, NULL, '10:30', x::date, :other"]
    with pytest.raises(ValueError, match="backslash"):
        connection.execute("SELECT :a", {"a": "\\"})


def test_the_helper_is_the_same_everywhere():
    found = {n: re.search(r"# BEGIN sql engine helper.*?# END sql engine helper", (_dir(n) / "component.py").read_text(encoding="utf-8"), re.S) for n in COPIES}
    assert all(found.values()) and len({m.group(0) for m in found.values()}) == 1


def test_the_duckdb_open_and_close_block_is_the_same_everywhere():
    found = {n: re.findall(r"# BEGIN duckdb open and close.*?# END duckdb open and close", (_dir(n) / "component.py").read_text(encoding="utf-8"), re.S)
             for n in COPIES + INTERPRETERS}
    assert all(len(blocks) == 1 for blocks in found.values()) and len({blocks[0] for blocks in found.values()}) == 1


def test_the_pipelines_open_a_connection_the_same_way():
    found = {n: re.findall(r"@contextlib.contextmanager\ndef _acquire_connection.*?\n\n\n", (_dir(n) / "component.py").read_text(encoding="utf-8"), re.S)
             for n in INTERPRETERS + ["warehouse_pipeline"]}
    assert all(len(copies) == 1 for copies in found.values()) and len({copies[0] for copies in found.values()}) == 1


@pytest.mark.parametrize("name", COPIES + ["lookup"])
def test_the_connection_is_a_picker_of_databases(name):
    field = json.loads((_dir(name) / "schema.json").read_text(encoding="utf-8"))["attributes"]["reference_resource_key" if name == "lookup" else "resource_key"]
    kinds = set(field["x-dagster-resource-type"])
    assert field["ui:widget"] == "resource-picker" and "SQLUrlResource" in kinds
    if name not in ("iceberg_maintenance_job", "sql_server_change_tracking_asset"):
        assert {"SnowflakeResource", "PostgresResource", "DuckDBResource"} <= kinds
