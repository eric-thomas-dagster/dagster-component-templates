"""Shared fixtures: the component module, and a stand-in Snowflake connection.

FakeSnowflake runs ordinary SQL (CREATE TABLE AS, INSERT, SELECT, COUNT) on DuckDB and answers the Snowflake-only
statements (EXECUTE TASK, TASK_HISTORY, CALL, ALTER DYNAMIC TABLE ... REFRESH, COPY INTO) from scripts the test sets.
It records every statement, so tests can check the exact SQL the component sends. No Snowflake account is used."""
import importlib.util
import pathlib
import re

import pytest

HERE = pathlib.Path(__file__).resolve().parent.parent


def load_component_module():
    spec = importlib.util.spec_from_file_location("snowflake_pipeline_component", HERE / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="session")
def mod():
    return load_component_module()


class FakeSnowflake:
    def __init__(self):
        import duckdb
        self.db = duckdb.connect()
        self.log = []
        self.task_states = {}      # TASK NAME -> list of states TASK_HISTORY returns, one per poll (last one repeats)
        self.task_errors = {}
        self.procs = {}            # PROC NAME -> fn(args_sql) -> return value
        self.copy_results = []
        self.refreshed = []

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        pass


class FakeCursor:
    def __init__(self, fake):
        self.fake, self.description, self._rows, self.sfqid, self.rowcount = fake, None, [], None, -1

    def _result(self, cols, rows):
        self.description = [(c,) for c in cols]
        self._rows = list(rows)

    def execute(self, sql):
        f = self.fake
        f.log.append(sql)
        self.sfqid = f"q{len(f.log)}"
        s = sql.strip()
        if s.startswith("SELECT CURRENT_TIMESTAMP()::STRING AS T"):
            return self._result(["T"], [("2026-01-01 00:00:00.000 +0000",)])
        m = re.match(r"EXECUTE TASK (\S+)", s)
        if m:
            return self._result(["status"], [("Task executed",)])
        m = re.search(r"TASK_HISTORY\(TASK_NAME => '([^']+)'", s)
        if m:
            states = f.task_states.get(m.group(1), ["SUCCEEDED"])
            state = states.pop(0) if len(states) > 1 else states[0]
            return self._result(["STATE", "ERROR_MESSAGE", "QUERY_ID", "COMPLETED_TIME"],
                                [(state, f.task_errors.get(m.group(1)), "task-run-1", "2026-01-01 00:01:00")])
        m = re.match(r"CALL (\S+)\((.*)\)$", s, re.S)
        if m:
            fn = f.procs[m.group(1)]
            return self._result([m.group(1).split(".")[-1]], [(fn(m.group(2)),)])
        m = re.match(r"ALTER DYNAMIC TABLE (\S+) REFRESH", s)
        if m:
            f.refreshed.append(m.group(1))
            return self._result(["STATE", "STATISTICS"], [("SUCCEEDED", '{"numInsertedRows": 3}')])
        if s.startswith("COPY INTO"):
            return self._result(["file", "status", "rows_parsed", "rows_loaded", "errors_seen"], f.copy_results)
        cur = f.db.execute(sql)
        if cur.description:
            self._result([d[0] for d in cur.description], cur.fetchall())
        else:
            self.description = None

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def fetchmany(self, n):
        rows, self._rows = self._rows[:n], self._rows[n:]
        return rows

    def close(self):
        pass


@pytest.fixture
def fake(mod, monkeypatch):
    fake = FakeSnowflake()
    monkeypatch.setattr(mod, "_snowflake_connect", lambda kwargs: fake)

    def write_pandas(conn, df, table):
        conn.db.register("_upload", df)
        conn.db.execute(f"CREATE TEMP TABLE {table} AS SELECT * FROM _upload")
        conn.db.unregister("_upload")

    monkeypatch.setattr(mod, "_write_pandas", write_pandas)
    monkeypatch.setenv("SF_ACCOUNT", "acct")
    monkeypatch.setenv("SF_USER", "me")
    return fake
