"""The helpers share ONE engine per resource instance and dispose it at teardown;
get_engine() still hands back a new, caller-owned engine. Real sqlite file."""
import dagster as dg
import pytest
from sqlalchemy import event

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def engines(mod, monkeypatch):
    """Every engine get_engine() creates, with a `disposed` flag set by SQLAlchemy's own
    engine_disposed event."""
    created = []
    real_get_engine = mod.SQLUrlResource.get_engine

    def tracking_get_engine(self):
        engine = real_get_engine(self)
        engine.disposed = False

        @event.listens_for(engine, "engine_disposed")
        def _on_dispose(e):
            e.disposed = True

        created.append(engine)
        return engine

    monkeypatch.setattr(mod.SQLUrlResource, "get_engine", tracking_get_engine)
    return created


@pytest.fixture()
def resource(mod, tmp_path):
    return mod.SQLUrlResource(connection_url=f"sqlite:///{tmp_path / 't.db'}")


def _materialize(mod, resource, body):
    @dg.asset
    def uses_db(db: mod.SQLUrlResource):
        body(db)

    return dg.materialize([uses_db], resources={"db": resource}, raise_on_error=False)


def test_helpers_reuse_one_engine(resource, engines):
    resource.execute("CREATE TABLE t (id INTEGER)")
    resource.insert_rows("t", [(1,), (2,)], target_fields=["id"])
    assert resource.get_records("SELECT id FROM t ORDER BY id") == [(1,), (2,)]
    assert resource.get_first("SELECT count(*) FROM t") == (2,)
    resource.execute_many(["SELECT 1", "SELECT 2"])
    resource.run("SELECT 1", handler=lambda cur: cur.fetchall())
    assert len(engines) == 1
    assert engines[0].disposed is False


def test_get_engine_still_returns_a_new_caller_owned_engine(resource, engines):
    resource.execute("SELECT 1")
    mine = resource.get_engine()
    assert mine is not engines[0]
    assert len(engines) == 2


def test_shared_engine_disposed_after_a_successful_run(mod, resource, engines):
    result = _materialize(mod, resource, lambda db: (db.execute("SELECT 1"), db.execute("SELECT 2")))
    assert result.success
    assert len(engines) == 1
    assert engines[0].disposed is True


def test_shared_engine_disposed_when_the_asset_fails(mod, resource, engines):
    def body(db):
        db.execute("SELECT 1")
        raise RuntimeError("boom")

    result = _materialize(mod, resource, body)
    assert not result.success
    assert len(engines) == 1 and engines[0].disposed is True


def test_teardown_is_a_noop_when_no_helper_ran(mod, resource, engines):
    result = _materialize(mod, resource, lambda db: None)
    assert result.success
    assert engines == []


def test_teardown_never_raises_if_dispose_fails(mod, resource, monkeypatch):
    class Boom:
        def dispose(self):
            raise RuntimeError("dispose failed")

    monkeypatch.setattr(mod.SQLUrlResource, "get_engine", lambda self: Boom())
    result = _materialize(mod, resource, lambda db: db._shared_engine())
    assert result.success
