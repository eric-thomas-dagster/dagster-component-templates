"""Ratings against the real receipt store, in real runs. With RECEIPTS_TEST_DATABASE_URL also in that database."""
import os
import uuid

import dagster as dg
import pytest


@pytest.fixture(params=["file", "database", "server"])
def store(request, receipts, tmp_path, monkeypatch):
    if request.param == "file":
        return receipts.ContextReceiptStore(str(tmp_path / "receipts.sqlite3"))
    pytest.importorskip("sqlalchemy")
    if request.param == "server":
        if not (url := os.environ.get("RECEIPTS_TEST_DATABASE_URL")):
            pytest.skip("RECEIPTS_TEST_DATABASE_URL isn't set")
        return receipts.SqlContextReceiptStore(url, table_prefix=f"t{uuid.uuid4().hex[:8]}_")
    return receipts.SqlContextReceiptStore(f"sqlite:///{tmp_path / 'database.db'}")


def _receipt(store):
    return store.record_retrieval(context_name="inbox_answer", items=[{"item_id": "a", "source_asset_key": "inbox_answer"}], dagster_asset_key="inbox_answer")


def _rate(mod, store, config, **settings):
    defs = mod.AnswerRatingsComponent(**settings).build_defs(None)
    [asset] = defs.assets
    return dg.materialize([asset], resources={settings.get("store_resource_key", "context_receipts"): store}, raise_on_error=False,
                          run_config={"ops": {asset.op.name: {"config": config}}})


def _counted(store, receipt):
    """What the store's usage sensor would put on the agent's asset."""
    return {r["outcome_ref"]: r["value"] for r in reversed(store.recent_outcomes("inbox_answer", limit=20)) if r["receipt_id"] == receipt}


def test_a_rating_is_kept_replaced_by_the_same_person_and_taken_back(mod, store):
    receipt = _receipt(store)
    result = _rate(mod, store, {"receipt_ids": [receipt], "rating": "good"})
    assert result.success
    said = result.asset_materializations_for_node("answer_ratings")[0].metadata
    assert (said["rating"].value, said["rated_by"].value, said["receipt_ids"].value) == ("good", "dagster", [receipt])
    assert _counted(store, receipt) == {"dagster": 1.0}
    assert _rate(mod, store, {"receipt_ids": [receipt], "rating": "not_good"}).success
    assert _rate(mod, store, {"receipt_ids": [receipt], "rating": "good", "rated_by": "ana"}).success
    assert _counted(store, receipt) == {"dagster": -1.0, "ana": 1.0}
    assert _rate(mod, store, {"receipt_ids": [receipt], "rating": "none"}).success
    assert _counted(store, receipt) == {"ana": 1.0}


def test_an_unknown_receipt_fails_and_says_why(mod, store, receipts, monkeypatch):
    result = _rate(mod, store, {"receipt_ids": ["nope"], "rating": "good"})
    said = result.failure_data_for_node("answer_ratings").error.message
    assert not result.success and "has no receipt nope" in said and "Dagster+" not in said
    monkeypatch.setenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", "prod")
    said = _rate(mod, store, {"receipt_ids": ["nope"], "rating": "good"}).failure_data_for_node("answer_ratings").error.message
    assert ("Give it a database" in said) is (type(store) is receipts.ContextReceiptStore)


def test_it_can_be_found_by_its_tag_and_takes_only_what_it_knows(mod, store):
    [asset] = mod.AnswerRatingsComponent(asset_name="care/ratings", store_resource_key="kept", kinds="python", asset_tags={"team": "care"}).build_defs(None).assets
    spec = next(iter(asset.specs))
    assert spec.key == dg.AssetKey(["care", "ratings"]) and spec.tags[mod.RATES_TAG] == "config" and spec.tags["team"] == "care"
    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.materialize([asset], resources={"kept": store}, run_config={"ops": {asset.op.name: {"config": {"receipt_ids": ["r"], "rating": "great"}}}})
    with pytest.raises(ValueError, match="rated_by"):
        mod.AnswerRatingsComponent(rated_by=" ")


def test_an_answer_and_what_it_looked_up_are_rated_together(mod, store):
    own, looked = _receipt(store), _receipt(store)
    result = _rate(mod, store, {"receipt_ids": [own, looked, own, "elsewhere", " "], "rating": "not_good"})
    said = result.asset_materializations_for_node("answer_ratings")[0].metadata
    assert said["receipt_ids"].value == [own, looked] and said["unknown_receipt_ids"].value == ["elsewhere"]
    assert _counted(store, own) == _counted(store, looked) == {"dagster": -1.0} and len(store.recent_outcomes("inbox_answer")) == 2
