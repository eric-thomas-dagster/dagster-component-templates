import importlib.util
import pathlib

import dagster as dg
import pytest

spec = importlib.util.spec_from_file_location(
    "gcc_component", pathlib.Path(__file__).parent.parent / "component.py"
)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

ROWS = [
    {"row_id": "a", "query": "q1", "answer": "x", "grounding_score": 0.35, "grounded": True},
    {"row_id": "b", "query": "q2", "answer": "y", "grounding_score": 0.25, "grounded": False},
    {"row_id": "c", "query": "q3", "answer": "z", "grounding_score": 0.31, "grounded": True},
]


class _Ctx:
    def __init__(self, instance):
        self.instance = instance


def _materialize(instance, key, metadata):
    instance.report_runless_asset_event(
        dg.AssetMaterialization(asset_key=dg.AssetKey(key), metadata=metadata)
    )


def test_labels_from_events_join_review_rows():
    with dg.DagsterInstance.ephemeral() as instance:
        _materialize(instance, "kb_grounding", {"review_rows": dg.MetadataValue.json(ROWS)})
        _materialize(instance, "kb_labels", {"row_id": "a", "label": "grounded"})
        _materialize(instance, "kb_labels", {"row_id": "b", "label": "not_grounded"})
        _materialize(instance, "kb_labels", {"row_id": "a", "label": "not_grounded"})  # newest wins

        records = mod._load_event_records("kb_grounding", "kb_labels", _Ctx(instance))

    assert {r["row_id"]: r["label"] for r in records} == {
        "a": "not_grounded",
        "b": "not_grounded",
        "c": None,
    }


def test_no_materialization_is_an_error():
    with dg.DagsterInstance.ephemeral() as instance:
        with pytest.raises(ValueError, match="no materialization"):
            mod._load_event_records("missing", "kb_labels", _Ctx(instance))


def test_labels_asset_is_declared_and_feeds_the_report():
    comp = mod.GroundingCalibrationCheckComponent(
        asset_name="cal", review_asset="kb_grounding", labels_asset="kb_labels"
    )
    defs = comp.build_defs(context=None)
    keys = {k.to_user_string() for a in defs.assets for k in (a.keys if hasattr(a, "keys") else [a.key])}
    assert keys == {"cal", "kb_labels"}


def test_labels_in_the_event_description_are_read():
    import json as _json

    with dg.DagsterInstance.ephemeral() as instance:
        _materialize(instance, "kb_grounding", {"review_rows": dg.MetadataValue.json(ROWS)})
        instance.report_runless_asset_event(
            dg.AssetMaterialization(
                asset_key=dg.AssetKey("kb_labels"),
                description=_json.dumps({"row_id": "c", "label": "grounded"}),
            )
        )
        records = mod._load_event_records("kb_grounding", "kb_labels", _Ctx(instance))
    assert {r["row_id"]: r["label"] for r in records}["c"] == "grounded"
