"""The helpers reuse ONE bigquery.Client per resource instance and close it at teardown.
The client factory (`_bigquery_client`) is faked -- no GCP calls."""
from unittest.mock import MagicMock

import dagster as dg
import pytest


@pytest.fixture()
def clients(mod, monkeypatch):
    created = []

    def fake_bigquery_client(*args):
        client = MagicMock(name=f"bigquery.Client#{len(created)}")
        row = MagicMock()
        row.values.return_value = [5]
        client.query.return_value.result.return_value = [row]
        client.create_job.return_value = MagicMock(job_id="j1", job_type="query")
        created.append(client)
        return client, "proj"

    monkeypatch.setattr(mod, "_bigquery_client", fake_bigquery_client)
    return created


def _materialize(mod, body):
    @dg.asset
    def uses_bq(bq: mod.BigQueryDdlResource):
        body(bq)

    return dg.materialize([uses_bq], resources={"bq": mod.BigQueryDdlResource(project_id="proj")}, raise_on_error=False)


def test_helpers_reuse_one_client(mod, clients):
    r = mod.BigQueryDdlResource(project_id="proj")
    assert r.run_value_check("SELECT 5", 5)["passed"] is True
    assert r.run_job_configuration({"query": {"query": "SELECT 1"}})["job_id"] == "j1"
    assert len(clients) == 1
    clients[0].close.assert_not_called()


def test_client_closed_after_a_successful_run(mod, clients):
    assert _materialize(mod, lambda bq: (bq.run_value_check("SELECT 5", 5), bq.run_value_check("SELECT 5", 5))).success
    assert len(clients) == 1
    clients[0].close.assert_called_once_with()


def test_client_closed_when_the_asset_fails(mod, clients):
    def body(bq):
        bq.run_value_check("SELECT 5", 5)
        raise RuntimeError("boom")

    assert not _materialize(mod, body).success
    clients[0].close.assert_called_once_with()


def test_teardown_is_a_noop_when_nothing_ran(mod, clients):
    assert _materialize(mod, lambda bq: None).success
    assert clients == []


def test_teardown_never_raises_if_close_fails(mod, clients):
    def body(bq):
        bq.run_value_check("SELECT 5", 5)
        clients[0].close.side_effect = RuntimeError("close failed")

    assert _materialize(mod, body).success
