"""The helpers reuse ONE Dataproc client per (kind, region) per resource instance and close
every client's gRPC transport at teardown. Client factories are faked."""
from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


@pytest.fixture()
def clients(monkeypatch):
    """{(kind, region): [clients built]}"""
    built = {}

    def factory(kind):
        def make(self, region):
            client = MagicMock(name=f"{kind}@{region}")
            client.get_cluster.return_value = SimpleNamespace(status=SimpleNamespace(state=SimpleNamespace(name="RUNNING")))
            client.create_batch.return_value.result.return_value = SimpleNamespace(
                state=SimpleNamespace(name="SUCCEEDED"), state_message=""
            )
            built.setdefault((kind, region), []).append(client)
            return client
        return make

    for kind in ("cluster", "job", "batch"):
        monkeypatch.setattr(mod.DataprocResource, f"_{kind}_client", factory(kind))
    return built


def _all(clients):
    return [c for cs in clients.values() for c in cs]


def _materialize(body):
    @dg.asset
    def uses_dataproc(dataproc: mod.DataprocResource):
        body(dataproc)

    return dg.materialize([uses_dataproc], resources={"dataproc": mod.DataprocResource()}, raise_on_error=False)


def test_helpers_reuse_one_client_per_kind_and_region(clients):
    r = mod.DataprocResource()
    r.ensure_cluster("p", "us-central1", "c")  # ensure_cluster -> get_cluster: same client
    r.get_cluster("p", "us-central1", "c")
    r.get_cluster("p", "europe-west1", "c")
    assert {k: len(v) for k, v in clients.items()} == {("cluster", "us-central1"): 1, ("cluster", "europe-west1"): 1}
    for c in _all(clients):
        c.transport.close.assert_not_called()


def test_every_client_closed_after_a_successful_run(clients):
    def body(d):
        d.get_cluster("p", "us-central1", "c")
        d.get_cluster("p", "europe-west1", "c")
        d.create_batch_and_wait("p", "us-central1", "b1", {})

    assert _materialize(body).success
    assert len(_all(clients)) == 3
    for c in _all(clients):
        c.transport.close.assert_called_once_with()


def test_clients_closed_when_the_asset_fails(clients):
    def body(d):
        d.get_cluster("p", "us-central1", "c")
        raise RuntimeError("boom")

    assert not _materialize(body).success
    clients[("cluster", "us-central1")][0].transport.close.assert_called_once_with()


def test_teardown_is_a_noop_when_nothing_ran(clients):
    assert _materialize(lambda d: None).success
    assert clients == {}


def test_teardown_never_raises_and_closes_the_rest(clients):
    def body(d):
        d.get_cluster("p", "us-central1", "c")
        d.get_cluster("p", "europe-west1", "c")
        clients[("cluster", "us-central1")][0].transport.close.side_effect = RuntimeError("close failed")

    assert _materialize(body).success
    clients[("cluster", "europe-west1")][0].transport.close.assert_called_once_with()
