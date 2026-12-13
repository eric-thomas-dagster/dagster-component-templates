"""delete_column / operation_column CDC apply for if_exists='upsert' (pymongo faked)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import install_fake_pymongo, load_component_module


class FakeDeleteOne:
    def __init__(self, filter):
        self.filter = filter


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fake(monkeypatch):
    import sys
    monkeypatch.setenv("MONGODB_URI", "mongodb://inline.example:27017")
    client_cls = install_fake_pymongo(monkeypatch)
    sys.modules["pymongo"].DeleteOne = FakeDeleteOne
    from .conftest import FakeCollection

    orig = FakeCollection.bulk_write

    def bulk_write(self, ops):
        for op in ops:
            if isinstance(op, FakeDeleteOne):
                ((k, v),) = op.filter.items()
                self.docs = [d for d in self.docs if d.get(k) != v]
            else:
                orig(self, [op])

    monkeypatch.setattr(FakeCollection, "bulk_write", bulk_write)
    client_cls.preseed = {("shop", "orders"): [{"id": 1, "v": "old"}, {"id": 2, "v": "old"}, {"id": 3, "v": "old"}]}
    return client_cls


def _run(mod, df, **kw):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return df

    comp = mod.MongodbWriterComponent(asset_name="to_mongo", upstream_asset_key="src", database="shop",
                                      collection="orders", if_exists="upsert", upsert_key="id", **kw)
    assert dg.materialize([src, *comp.build_defs(None).assets]).success


def _docs(fake):
    (client,) = fake.instances
    return {d["id"]: d for d in client.colls[("shop", "orders")].docs}


def test_operation_codes_insert_delete_update_upsert(mod, fake):
    # 4 = upsert of existing 1, 2 = delete 2, 3 = update of missing 9 (skipped), 1 = insert 5
    df = pd.DataFrame({"id": [1, 2, 9, 5], "v": ["n1", "n2", "n9", "n5"], "op": [4, 2, 3, 1]})
    _run(mod, df, operation_column="op", strip_delete_column=True)
    docs = _docs(fake)
    assert sorted(docs) == [1, 3, 5]
    assert docs[1]["v"] == "n1" and "op" not in docs[1]


def test_delete_column_keeps_flag_by_default(mod, fake):
    df = pd.DataFrame({"id": [1, 3], "v": ["n1", "n3"], "deleted": [False, True]})
    _run(mod, df, delete_column="deleted")
    docs = _docs(fake)
    assert sorted(docs) == [1, 2]
    assert docs[1]["deleted"] is False or docs[1]["deleted"] == 0
