"""get_database() reuses ONE CosmosClient per resource instance and closes it at teardown;
get_client() still returns a new, caller-owned client."""
import dagster as dg


def _resource(mod):
    return mod.CosmosDBResource(endpoint="https://acct.documents.azure.com:443/", key="k", database_name="db")


def _materialize(mod, resource, body):
    @dg.asset
    def uses_cosmos(cosmos: mod.CosmosDBResource):
        body(cosmos)

    return dg.materialize([uses_cosmos], resources={"cosmos": resource}, raise_on_error=False)


def test_get_database_reuses_one_client(mod, fake_cosmos):
    r = _resource(mod)
    a, b = r.get_database(), r.get_database()
    assert a.name == "db" and a.client is b.client
    assert len(fake_cosmos.instances) == 1 and fake_cosmos.instances[0].closed == 0


def test_get_client_still_returns_a_new_client(mod, fake_cosmos):
    r = _resource(mod)
    db = r.get_database()
    assert r.get_client() is not db.client
    assert len(fake_cosmos.instances) == 2


def test_client_closed_after_a_successful_run(mod, fake_cosmos):
    assert _materialize(mod, _resource(mod), lambda c: (c.get_database(), c.get_database())).success
    assert len(fake_cosmos.instances) == 1 and fake_cosmos.instances[0].closed == 1


def test_client_closed_when_the_asset_fails(mod, fake_cosmos):
    def body(c):
        c.get_database()
        raise RuntimeError("boom")

    assert not _materialize(mod, _resource(mod), body).success
    assert fake_cosmos.instances[0].closed == 1


def test_teardown_is_a_noop_when_get_database_never_ran(mod, fake_cosmos):
    assert _materialize(mod, _resource(mod), lambda c: None).success
    assert fake_cosmos.instances == []


def test_teardown_never_raises_if_close_fails(mod, fake_cosmos, monkeypatch):
    monkeypatch.setattr(fake_cosmos, "close", lambda self: (_ for _ in ()).throw(RuntimeError("close failed")))
    assert _materialize(mod, _resource(mod), lambda c: c.get_database()).success
