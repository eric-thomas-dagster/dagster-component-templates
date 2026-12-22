"""The helpers share ONE engine per resource instance and dispose it at teardown;
get_engine() still hands back a new, caller-owned engine. SQLAlchemy engine mocked."""
from typing import List

import dagster as dg
import pytest

from .conftest import FakeEngine


class TrackedEngine(FakeEngine):
    def __init__(self, executed, disposed_raises=False):
        super().__init__(executed, matview_exists=True)
        self.disposed = 0
        self._disposed_raises = disposed_raises

    def dispose(self):
        self.disposed += 1
        if self._disposed_raises:
            raise RuntimeError("dispose failed")


# get_engine() is patched (not sqlalchemy.create_engine, which Dagster's own in-memory
# run storage also uses during dg.materialize).
@pytest.fixture()
def engines(mod, monkeypatch):
    created: List[TrackedEngine] = []
    executed: List[str] = []

    def fake_get_engine(self):
        created.append(TrackedEngine(executed))
        return created[-1]

    monkeypatch.setattr(mod.TimescaleDBResource, "get_engine", fake_get_engine)
    return created


def _resource(mod):
    return mod.TimescaleDBResource(host="h", database="d", username="u", password="p")


def _materialize(mod, resource, body):
    @dg.asset
    def uses_ts(ts: mod.TimescaleDBResource):
        body(ts)

    return dg.materialize([uses_ts], resources={"ts": resource}, raise_on_error=False)


def test_helpers_reuse_one_engine(mod, engines):
    r = _resource(mod)
    r.create_hypertable("events", "ts")
    r.add_compression_policy("events")
    r.add_retention_policy("events")
    r.add_continuous_aggregate("v", "SELECT 1")
    assert len(engines) == 1 and engines[0].disposed == 0


def test_get_engine_still_returns_a_new_engine(mod, engines):
    r = _resource(mod)
    r.create_hypertable("events")
    r.add_retention_policy("events")
    assert r.get_engine() is not engines[0]
    assert len(engines) == 2


def test_engine_disposed_after_a_successful_run(mod, engines):
    result = _materialize(mod, _resource(mod), lambda ts: (ts.create_hypertable("e"), ts.add_retention_policy("e")))
    assert result.success
    assert len(engines) == 1 and engines[0].disposed == 1


def test_engine_disposed_when_the_asset_fails(mod, engines):
    def body(ts):
        ts.create_hypertable("e")
        raise RuntimeError("boom")

    assert not _materialize(mod, _resource(mod), body).success
    assert len(engines) == 1 and engines[0].disposed == 1


def test_teardown_is_a_noop_when_no_helper_ran(mod, engines):
    assert _materialize(mod, _resource(mod), lambda ts: None).success
    assert engines == []


def test_teardown_never_raises_if_dispose_fails(mod, monkeypatch):
    monkeypatch.setattr(mod.TimescaleDBResource, "get_engine", lambda self: TrackedEngine([], disposed_raises=True))
    assert _materialize(mod, _resource(mod), lambda ts: ts.create_hypertable("e")).success
