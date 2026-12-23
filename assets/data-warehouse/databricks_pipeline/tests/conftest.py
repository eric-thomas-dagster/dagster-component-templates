"""Shared fixtures: the component module, and a stand-in Databricks WorkspaceClient.

FakeWorkspace answers with the databricks-sdk's own response dataclasses (StatementResponse, Run, GetUpdateResponse,
...), so the component reads exactly the shapes the real API returns. SQL runs on DuckDB: the :name parameter markers
are bound from the StatementParameterListItem values (cast by their declared type), results come back as JSON_ARRAY
strings with column type names, in chunks of two rows, and every statement first reports PENDING once. Jobs and
pipeline updates follow scripted state sequences. No Databricks workspace is used."""
import importlib.util
import itertools
import pathlib
import re
import threading

import pytest

HERE = pathlib.Path(__file__).resolve().parent.parent
pytest.importorskip("databricks.sdk")


def load_component_module():
    spec = importlib.util.spec_from_file_location("databricks_pipeline_component", HERE / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="session")
def mod():
    return load_component_module()


_TYPES = {"INTEGER": "INT", "BIGINT": "LONG", "HUGEINT": "LONG", "SMALLINT": "SHORT", "DOUBLE": "DOUBLE", "FLOAT": "FLOAT",
          "BOOLEAN": "BOOLEAN", "VARCHAR": "STRING", "DATE": "DATE", "TIMESTAMP": "TIMESTAMP"}


class FakeStatements:
    def __init__(self, ws):
        import duckdb
        self.ws, self.db, self.log, self.params = ws, duckdb.connect(), [], []
        self._done, self._ids = {}, itertools.count(1)
        self._lock = threading.Lock()            # one DuckDB connection; the real API takes statements concurrently

    def _value(self, item):
        if item.value is None:
            return None
        return {"BIGINT": int, "INT": int, "DOUBLE": float, "BOOLEAN": lambda v: v == "true"}.get(item.type, str)(item.value)

    def execute_statement(self, statement, warehouse_id, **kw):
        from databricks.sdk.service import sql as s
        assert warehouse_id == "wh-1" and kw["format"] == s.Format.JSON_ARRAY
        self.log.append(statement)
        bound = {p.name: self._value(p) for p in (kw.get("parameters") or [])}
        self.params.append(bound)
        assert set(re.findall(r":(__p\d+)\b", statement)) == set(bound), (statement, bound)   # every marker bound, no extras
        sql = re.sub(r":(__p\d+)\b", r"$\1", statement)
        m = re.match(r"INSERT OVERWRITE (\S+) (.*)$", sql, re.S)
        sid = f"st-{next(self._ids)}"
        with self._lock:
            return self._run(sid, sql, m, bound, kw)

    def _run(self, sid, sql, m, bound, kw):
        from databricks.sdk.service import sql as s
        try:
            if m:
                self.db.execute(f"DELETE FROM {m.group(1)}")
                sql = f"INSERT INTO {m.group(1)} {m.group(2)}"
            cur = self.db.execute(sql, bound or None)
            if sql.lstrip().upper().startswith("INSERT"):
                n = cur.fetchone()[0]
                cols, rows = [("num_affected_rows", "LONG"), ("num_inserted_rows", "LONG")], [[str(n), str(n)]]
            elif cur.description:
                cols = [(d[0], _TYPES.get(str(d[1]).split("(")[0].upper(), "DECIMAL" if str(d[1]).startswith("DECIMAL") else "STRING")) for d in cur.description]
                rows = [[None if v is None else ("true" if v is True else "false" if v is False else str(v)) for v in r] for r in cur.fetchall()]
            else:
                cols, rows = [], []
            if kw.get("row_limit"):
                rows = rows[: kw["row_limit"]]
            final = s.StatementResponse(statement_id=sid, status=s.StatementStatus(state=s.StatementState.SUCCEEDED),
                                        manifest=s.ResultManifest(total_row_count=len(rows), schema=s.ResultSchema(columns=[
                                            s.ColumnInfo(name=c, type_name=s.ColumnInfoTypeName(t)) for c, t in cols])),
                                        result=None)
            chunks = [rows[i:i + 2] for i in range(0, len(rows), 2)] or [[]]
            self._done[sid] = (final, chunks)
        except Exception as e:  # noqa: BLE001 - reported the way Databricks reports a failed statement
            self._done[sid] = (s.StatementResponse(statement_id=sid, status=s.StatementStatus(
                state=s.StatementState.FAILED, error=s.ServiceError(message=str(e)))), [])
        return s.StatementResponse(statement_id=sid, status=s.StatementStatus(state=s.StatementState.PENDING))

    def _chunk(self, sid, i):
        from databricks.sdk.service import sql as s
        chunks = self._done[sid][1]
        return s.ResultData(chunk_index=i, data_array=chunks[i], next_chunk_index=i + 1 if i + 1 < len(chunks) else None)

    def get_statement(self, sid):
        final, chunks = self._done[sid]
        if chunks:
            final.result = self._chunk(sid, 0)
        return final

    def get_statement_result_chunk_n(self, sid, chunk_index):
        return self._chunk(sid, chunk_index)

    def cancel_execution(self, sid):
        pass


class _Waiter:
    def __init__(self, run_id):
        from databricks.sdk.service.jobs import RunNowResponse
        self.response = RunNowResponse(run_id=run_id)


class FakeJobs:
    def __init__(self):
        self.jobs = {}              # name -> job_id
        self.script = {}            # job_id or notebook path -> list of (life_cycle_state, result_state) per get_run
        self.outputs = {}           # job_id or notebook path -> notebook exit value
        self.calls, self._runs, self._ids = [], {}, itertools.count(100)

    def list(self, name=None):
        from databricks.sdk.service.jobs import BaseJob
        return [BaseJob(job_id=j) for n, j in self.jobs.items() if n == name]

    def _start(self, key, call):
        run_id = next(self._ids)
        self._runs[run_id] = key
        self.calls.append(call)
        return _Waiter(run_id)

    def run_now(self, **kw):
        return self._start(kw["job_id"], ("run_now", kw))

    def submit(self, run_name, tasks):
        return self._start(tasks[0].notebook_task.notebook_path, ("submit", run_name, tasks[0]))

    def get_run(self, run_id):
        from databricks.sdk.service import jobs as j
        key = self._runs[run_id]
        states = self.script.setdefault(key, [("TERMINATED", "SUCCESS")])
        life, result = states.pop(0) if len(states) > 1 else states[0]
        return j.Run(run_id=run_id, run_page_url=f"https://ws/run/{run_id}", tasks=[j.RunTask(task_key="main", run_id=run_id * 10)],
                     state=j.RunState(life_cycle_state=j.RunLifeCycleState(life),
                                      result_state=j.RunResultState(result) if result else None, state_message="msg" if result == "FAILED" else ""))

    def get_run_output(self, run_id):
        from databricks.sdk.service import jobs as j
        return j.RunOutput(notebook_output=j.NotebookOutput(result=self.outputs.get(self._runs[run_id // 10])))


class FakePipelines:
    def __init__(self):
        self.pipelines, self.script, self.calls = {}, {}, []

    def list_pipelines(self, filter=None):
        from databricks.sdk.service.pipelines import PipelineStateInfo
        return [PipelineStateInfo(name=n, pipeline_id=p) for n, p in self.pipelines.items()]

    def start_update(self, pipeline_id, **kw):
        from databricks.sdk.service.pipelines import StartUpdateResponse
        self.calls.append((pipeline_id, kw))
        return StartUpdateResponse(update_id=f"u-{len(self.calls)}")

    def get_update(self, pipeline_id, update_id):
        from databricks.sdk.service.pipelines import GetUpdateResponse, UpdateInfo, UpdateInfoState
        states = self.script.setdefault(pipeline_id, ["COMPLETED"])
        state = states.pop(0) if len(states) > 1 else states[0]
        return GetUpdateResponse(update=UpdateInfo(update_id=update_id, state=UpdateInfoState(state)))


class FakeWorkspace:
    def __init__(self):
        self.statement_execution = FakeStatements(self)
        self.jobs = FakeJobs()
        self.pipelines = FakePipelines()

    @property
    def db(self):
        return self.statement_execution.db


@pytest.fixture
def ws(mod, monkeypatch):
    ws = FakeWorkspace()
    seen = {}

    def connect(kwargs):
        seen["kwargs"] = kwargs
        return ws

    monkeypatch.setattr(mod, "_workspace_client", connect)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    ws.client_kwargs = seen
    return ws
