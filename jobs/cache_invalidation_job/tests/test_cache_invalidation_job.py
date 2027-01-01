import importlib.util
import pathlib

import dagster as dg
import pytest

_spec = importlib.util.spec_from_file_location("cache_invalidation_component", pathlib.Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)
from types import SimpleNamespace


class FakeClient:
    """A database picked by the address, as in redis://host/3."""

    def __init__(self, db=3):
        self.connection_pool = SimpleNamespace(connection_kwargs={"db": db})
        self.data = {3: {b"a:1", b"a:2", b"b"}, 5: {b"x"}}

    @property
    def keys(self):
        return self.data[self.connection_pool.connection_kwargs["db"]]

    def scan_iter(self, match, count):
        yield from [k for k in self.keys if k.startswith(match.rstrip("*").encode())]

    def delete(self, *keys):
        self.keys.difference_update(keys)
        return len(keys)

    def dbsize(self):
        return len(self.keys)

    def flushdb(self):
        self.keys.clear()


@pytest.mark.parametrize("settings, left, deleted", [
    ({"pattern": "a:*"}, {3: {b"b"}, 5: {b"x"}}, 2),
    ({}, {3: set(), 5: {b"x"}}, 3),
    ({"db": 5}, {3: {b"a:1", b"a:2", b"b"}, 5: set()}, 1),  # the number in the address used to win
])
def test_clears_through_a_connection(settings, left, deleted):
    client = FakeClient()
    job = mod.CacheInvalidationJobComponent(job_name="clear", resource_key="store", **settings).build_defs(None).jobs[0]
    assert job.required_resource_keys >= {"store"}
    out = job.execute_in_process(resources={"store": SimpleNamespace(get_client=lambda: client)})
    assert client.data == left
    (event,) = [e for e in out.all_events if e.event_type_value == "STEP_OUTPUT"]
    assert event.step_output_data.metadata["keys_deleted"].value == deleted


class FakeCluster:
    """A cluster client: no single connection pool, keys on several nodes."""

    def __init__(self):
        self.keys = {b"a:1", b"a:2", b"b"}

    def scan_iter(self, match, count):
        yield from sorted(k for k in self.keys if k.startswith(match.rstrip("*").encode()))

    def delete(self, *keys):
        self.keys.difference_update(keys)
        return len(keys)


def test_clears_a_cluster():
    client = FakeCluster()
    run = lambda **k: mod.CacheInvalidationJobComponent(job_name="clear", resource_key="store", pattern="a:*", **k).build_defs(None).jobs[0].execute_in_process(
        resources={"store": SimpleNamespace(get_client=lambda: client)}, raise_on_error=False)
    assert not run(db=5).success and len(client.keys) == 3  # a cluster has no database 5
    assert run().success and client.keys == {b"b"}
