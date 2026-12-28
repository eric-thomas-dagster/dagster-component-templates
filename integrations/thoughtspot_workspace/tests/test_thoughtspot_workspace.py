"""ThoughtSpotWorkspaceComponent against made-up answers in the shapes of ThoughtSpot's published OpenAPI file. No ThoughtSpot is called."""
import json

import dagster as dg
import pytest
import requests

from .conftest import load_component_module

mod = load_component_module()


def header(i, **more):
    return {"id": i, "name": i, "isDeleted": False, **more}


def table(i, name, kind, dependents=None, mapping=None):
    detail = {"logicalTableContent": {"physicalTableName": mapping["tableName"], "tableMappingInfo": mapping}} if mapping else {"logicalTableContent": {}}
    return {"metadata_id": i, "metadata_name": name, "metadata_type": "LOGICAL_TABLE", "metadata_header": header(i, type=kind, modified=1), "metadata_detail": detail, "dependent_objects": dependents or {}}


TABLES = [
    # The dependents of a table include what is built on the model on top of it. They can be filed under one of its columns.
    table("t1", "ORDERS", "ONE_TO_ONE_LOGICAL", {"col-1": {"LOGICAL_TABLE": [header("m1")], "PINBOARD_ANSWER_BOOK": [header("l1")]}, "t1": {"PINBOARD_ANSWER_BOOK": [header("l2"), header("gone", isDeleted=True)]}},
          {"databaseName": "PROD", "schemaName": "MARTS", "tableName": "ORDERS"}),
    table("m1", "Sales model", "WORKSHEET", {"m1": {"PINBOARD_ANSWER_BOOK": [header("l1")], "QUESTION_ANSWER_BOOK": [header("a1")]}}),
]
BOARDS = [{"metadata_id": i, "metadata_name": n, "metadata_type": "LIVEBOARD", "metadata_header": header(i, modified=1)} for i, n in (("l1", "Sales"), ("l2", "Raw orders"))]
ANSWERS = [{"metadata_id": "a1", "metadata_name": "Revenue", "metadata_type": "ANSWER", "metadata_header": header("a1", modified=1)}]


class FakeThoughtSpot:
    def __init__(self):
        self.calls, self.file, self.rows = [], b"%PDF", [["north", 1], ["south", 2], ["east", 3]]

    def request(self, session, method, url, **kwargs):
        path, body = url.split("/api/rest/2.0/")[1], kwargs["json"]
        self.calls.append((path, body, {**session.headers, **(kwargs.get("headers") or {})}))
        answer = self.answer(path, body)
        response = requests.Response()
        response.status_code, response._content = 200, answer if isinstance(answer, bytes) else json.dumps(answer).encode()
        return response

    def answer(self, path, body):
        if path == "auth/token/full":
            return {"token": "tok"}
        if path == "metadata/search":
            rows = {"LOGICAL_TABLE": TABLES, "LIVEBOARD": BOARDS, "ANSWER": ANSWERS}[body["metadata"][0]["type"]]
            return rows[body["record_offset"]:body["record_offset"] + body["record_size"]]
        if path == "metadata/answer/data":
            part = self.rows[body["record_offset"]:body["record_offset"] + 2]  # two at a time, whatever was asked for
            return {"contents": [{"column_names": ["Region", "Revenue"], "data_rows": part, "available_data_row_count": len(self.rows), "returned_data_row_count": len(part)}]}
        if path == "report/liveboard":
            return self.file
        raise AssertionError(path)


@pytest.fixture
def ts(monkeypatch):
    fake = FakeThoughtSpot()
    monkeypatch.setattr(requests.Session, "request", lambda self, method, url, **kw: fake.request(self, method, url, **kw))
    monkeypatch.setenv("TS_USER", "u")
    monkeypatch.setenv("TS_KEY", "k")
    return fake


def make(**more):
    return mod.ThoughtSpotWorkspaceComponent(**{"base_url": "https://ts.example", "username_env_var": "TS_USER", "secret_key_env_var": "TS_KEY", **more})


def specs(defs):
    return {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}


def deps(spec):
    return {d.asset_key.to_user_string() for d in spec.deps}


def test_lineage(ts, defs_of):
    got = specs(defs_of(make(include_answers=True, org="sales"))[0])
    assert ts.calls[0][1] == {"username": "u", "validity_time_in_sec": 3600, "secret_key": "k", "org_identifier": "sales"}
    assert deps(got["thoughtspot/model/sales_model"]) == {"marts/orders"}
    assert deps(got["thoughtspot/liveboard/sales"]) == {"thoughtspot/model/sales_model"}  # not also the table behind the model
    assert deps(got["thoughtspot/liveboard/raw_orders"]) == {"marts/orders"}
    assert deps(got["thoughtspot/answer/revenue"]) == {"thoughtspot/model/sales_model"}
    assert "thoughtspot/table/orders" not in got


def test_thoughtspots_own_tables_and_left_out_models(ts, defs_of):
    got = specs(defs_of(make(include_tables=True))[0])
    assert deps(got["thoughtspot/table/orders"]) == {"marts/orders"}
    assert deps(got["thoughtspot/model/sales_model"]) == {"thoughtspot/table/orders"}
    got = specs(defs_of(make(exclude_models=["Sales*"]))[0])
    assert deps(got["thoughtspot/liveboard/sales"]) == {"marts/orders"}


def test_an_answer_is_a_table_read_in_parts(ts, defs_of):
    pytest.importorskip("pandas")
    key = dg.AssetKey(["thoughtspot", "answer_data", "revenue"])
    defs, _ = defs_of(make(answers=["Revenue"]))
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process(asset_selection=[key])
    assert result.output_for_node("thoughtspot__answer_data__revenue").values.tolist() == ts.rows
    assert [b["record_offset"] for p, b, h in ts.calls if p == "metadata/answer/data"] == [0, 2]
    defs, _ = defs_of(make(answers=["a1"], answer_row_limit=2))
    with pytest.raises(dg.Failure, match="answer_row_limit"):
        defs.resolve_implicit_global_asset_job_def().execute_in_process(asset_selection=[key])


def test_liveboards_are_saved(ts, defs_of, tmp_path):
    defs, _ = defs_of(make(exports=[{"liveboard": "Sales"}, {"liveboard": "l2", "format": "csv", "visualizations": ["v1", "v2"]}], export_folder=str(tmp_path / "out"), export_file_name="{name}"))
    job = defs.resolve_implicit_global_asset_job_def()
    assert job.execute_in_process(asset_selection=[dg.AssetKey(["thoughtspot", "export", "sales_pdf"])]).success
    path, body, headers = ts.calls[-1]
    assert (path, body, headers["Accept"]) == ("report/liveboard", {"metadata_identifier": "l1", "file_format": "PDF"}, "application/octet-stream")
    ts.file = b"PK\x03\x04zip"
    assert job.execute_in_process(asset_selection=[dg.AssetKey(["thoughtspot", "export", "raw_orders_csv"])]).success
    assert ts.calls[-1][1]["visualization_identifiers"] == ["v1", "v2"]
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["raw_orders.zip", "sales.pdf"]


def test_change_sensor(ts, defs_of, monkeypatch):
    defs, _ = defs_of(make(change_sensor=True))
    sensor = defs.resolve_sensor_def("thoughtspot_changes")
    first = sensor.evaluate_tick(dg.build_sensor_context())
    assert not first.asset_events
    monkeypatch.setitem(BOARDS[0]["metadata_header"], "modified", 2)
    second = sensor.evaluate_tick(dg.build_sensor_context(cursor=first.cursor))
    assert [e.asset_key.to_user_string() for e in second.asset_events] == ["thoughtspot/liveboard/sales"]


def test_a_missing_login_loads_without_assets(monkeypatch, defs_of):
    monkeypatch.delenv("TS_USER", raising=False)
    defs, state = defs_of(make())
    assert state == {} and not specs(defs)


def test_demo_mode_runs(defs_of, tmp_path):
    pytest.importorskip("pandas")
    defs, _ = defs_of(make(demo_mode=True, include_answers=True, include_tables=True, change_sensor=True, answers=["Revenue by region"], exports=[{"liveboard": "Sales overview"}], export_folder=str(tmp_path)))
    assert defs.resolve_implicit_global_asset_job_def().execute_in_process().success
