"""Real SQLite writes; a fake Redis that hands out stream entries the way the real one does (checked against Redis 7)."""
import importlib.util
import pathlib

import dagster as dg
import pytest

_spec = importlib.util.spec_from_file_location("redis_streams_to_database_component", pathlib.Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


class FakeStream:
    def __init__(self):
        self.entries, self.groups, self.pending = [], {}, {}

    def add(self, *ids):
        self.entries += [(f"{i}-0".encode(), {b"id": str(i).encode(), b"city": "Köln".encode()}) for i in ids]

    def _after(self, last):
        return [e for e in self.entries if int(e[0].split(b"-")[0]) > int(str(last).split("-")[0])]

    def xread(self, streams, count, block):
        assert block != 0, "block=0 makes Redis wait forever"
        (name, last), = streams.items()
        found = self._after(last)[:count]
        return [(name, found)] if found else []

    def xgroup_create(self, name, group, id, mkstream):
        if group in self.groups:
            raise Exception("BUSYGROUP Consumer Group name already exists")
        self.groups[group] = "0-0"

    def xreadgroup(self, groupname, consumername, streams, count, block):
        if groupname not in self.groups:
            raise Exception("NOGROUP")
        (name, last), = streams.items()
        if last != ">":
            return [(name, [e for e in self._after(last) if e[0].decode() in self.pending][:count])]
        found = self._after(self.groups[groupname])[:count]
        if found:
            self.groups[groupname] = found[-1][0].decode()
            self.pending.update({e[0].decode(): 1 for e in found})
        return [(name, found)] if found else []

    def xack(self, name, group, *ids):
        for i in ids:
            self.pending.pop(i, None)


class Shared(dg.ConfigurableResource):
    def get_client(self):
        return STREAM


@pytest.fixture(autouse=True)
def stream():
    global STREAM
    STREAM = FakeStream()
    return STREAM


@pytest.fixture()
def run(tmp_path):
    instance = dg.DagsterInstance.ephemeral()

    def _run(db="db.sqlite", config=None, **kw):
        c = mod.RedisStreamsToDatabaseAssetComponent(
            asset_name="s", stream_name="orders", table_name="t", database_url=f"sqlite:///{tmp_path / db}", redis_resource_key="store", **kw)
        return dg.materialize(c.build_defs(None).assets, resources={"store": Shared()}, instance=instance, raise_on_error=False,
                              run_config={"ops": {"s": {"config": config}}} if config else None).success

    def _ids():
        import sqlalchemy as sa

        with sa.create_engine(f"sqlite:///{tmp_path / 'db.sqlite'}").connect() as c:
            return [r[0] for r in c.execute(sa.text("select id from t where city = 'Köln'"))]

    _run.ids = _ids
    return _run


def test_append_goes_on_where_the_last_run_stopped(stream, run):
    stream.add(1, 2)
    assert run(block_ms=0)
    assert run()  # nothing new
    stream.add(3)
    assert run()
    assert run.ids() == ["1", "2", "3"]
    assert run(config={"last_id": "0-0"})  # the whole stream, on request
    assert run.ids() == ["1", "2", "3", "1", "2", "3"]


def test_replace_reads_the_whole_stream(stream, run):
    stream.add(1, 2)
    assert run(if_exists="replace")
    stream.add(3)
    assert run(if_exists="replace")
    assert run.ids() == ["1", "2", "3"]


def test_group_is_made_and_entries_of_a_failed_run_come_again(stream, run):
    stream.add(1, 2)
    assert not run(db="no/such/db.sqlite", consumer_group="g")
    assert len(stream.pending) == 2
    stream.add(3)
    assert run(consumer_group="g")
    assert run.ids() == ["1", "2", "3"] and not stream.pending


def test_needs_a_redis_address():
    c = mod.RedisStreamsToDatabaseAssetComponent(asset_name="s", stream_name="o", table_name="t", database_url="sqlite://")
    with pytest.raises(Exception, match="redis_resource_key"):
        dg.materialize(c.build_defs(None).assets)
