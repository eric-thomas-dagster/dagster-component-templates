"""Committed tests for EmbeddingMergeCalibrationCheckComponent. Pure file-read + arithmetic --
no network or paid calls, so nothing is mocked; JSONL fixtures are hand-written in each test."""
import json

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class _Logger:
    class log:
        @staticmethod
        def warning(msg):
            pass

        @staticmethod
        def info(msg):
            pass


def _write_jsonl(path, records):
    with open(path, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")


def _record(name_a, name_b, cosine_score, merged, label=None, entity_type="ORG"):
    r = {
        "name_a": name_a, "name_b": name_b, "entity_type": entity_type,
        "cosine_score": cosine_score, "merged": merged, "llm_adjudication_result": None,
        "run_id": "run1", "timestamp": "2026-01-01T00:00:00+00:00",
    }
    if label is not None:
        r["label"] = label
    return r


# ─── label bucketing / confusion-matrix helpers ────────────────────────────

def test_missing_label_excluded_and_counted(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record("A", "B", 0.9, True, label="belongs"),
        _record("C", "D", 0.3, False),  # no label at all -> unlabeled
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())
    assert report["n_unlabeled"] == 1
    assert report["n_total"] == 2
    assert report["n_belongs"] == 1


def test_unrecognized_label_value_treated_as_unlabeled(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [_record("A", "B", 0.9, True, label="maybe")])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())
    assert report["n_unlabeled"] == 1
    assert report["n_belongs"] == 0


def test_cant_tell_excluded_from_precision_recall_f1(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record("A", "B", 0.9, True, label="belongs"),
        _record("C", "D", 0.4, False, label="doesnt"),
        _record("E", "F", 0.85, True, label="cant_tell"),
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())
    assert report["n_cant_tell"] == 1
    # only the belongs+doesnt rows feed the confusion matrix -- both correctly predicted here.
    assert report["precision"] == pytest.approx(1.0)
    assert report["recall"] == pytest.approx(1.0)
    assert report["f1"] == pytest.approx(1.0)


def test_malformed_json_line_skipped_without_raising(mod, tmp_path):
    path = tmp_path / "review.jsonl"
    path.write_text('{"name_a": "A", "name_b": "B", "cosine_score": 0.9, "merged": true, "label": "belongs"}\nnot valid json\n', encoding="utf-8")
    records = mod._load_labeled_review_records(str(path), _Logger())
    assert len(records) == 1


def test_missing_review_file_raises(mod, tmp_path):
    with pytest.raises(ValueError, match="does not exist"):
        mod._load_labeled_review_records(str(tmp_path / "nope.jsonl"), _Logger())


# ─── confusion matrix at the threshold actually used, and the sweep ────────

def _mixed_fixture():
    return [
        _record("A", "B", 0.90, True, label="belongs"),    # TP
        _record("C", "D", 0.60, False, label="belongs"),   # FN
        _record("E", "F", 0.82, True, label="doesnt"),     # FP
        _record("G", "H", 0.40, False, label="doesnt"),    # TN
        _record("I", "J", 0.85, True, label="cant_tell"),  # excluded
        _record("K", "L", 0.30, False),                    # unlabeled, excluded
    ]


def test_precision_recall_f1_at_actual_threshold(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _mixed_fixture())
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())

    assert report["n_belongs"] == 2
    assert report["n_doesnt"] == 2
    assert report["n_cant_tell"] == 1
    assert report["n_unlabeled"] == 1
    assert report["n_total"] == 6
    assert report["actual_counts"] == {"tp": 1, "fp": 1, "fn": 1, "tn": 1}
    assert report["precision"] == pytest.approx(0.5)
    assert report["recall"] == pytest.approx(0.5)
    assert report["f1"] == pytest.approx(0.5)


def test_threshold_sweep_finds_best_f1(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _mixed_fixture())
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5, 0.65, 0.85, 0.95], _Logger())

    sweep_by_t = {s["threshold"]: s for s in report["sweep"]}
    # t=0.5: belongs(0.90,0.60) both >= 0.5 -> both predicted-merge -> TP=2,FN=0; doesnt(0.82>=0.5 FP, 0.40<0.5 TN)
    assert sweep_by_t[0.5]["f1"] == pytest.approx(0.8, abs=1e-6)
    # t=0.95: nothing clears the bar -> f1 collapses to 0
    assert sweep_by_t[0.95]["f1"] == pytest.approx(0.0)
    assert report["best_threshold_by_f1"] == pytest.approx(0.5)
    assert report["best_threshold_f1"] == pytest.approx(0.8, abs=1e-6)


def test_no_belongs_or_doesnt_records_degrades_gracefully(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [_record("A", "B", 0.9, True, label="cant_tell")])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5, 0.7], _Logger())
    assert report["precision"] == 0.0
    assert report["recall"] == 0.0
    assert report["f1"] == 0.0
    assert report["best_threshold_by_f1"] is None


# ─── end-to-end: real component + real Dagster asset materialization ──────

def test_end_to_end_asset_materialize_reports_expected_metadata(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _mixed_fixture())

    component = mod.EmbeddingMergeCalibrationCheckComponent(
        asset_name="kg_merge_calibration",
        labeled_review_path=path,
        candidate_thresholds=[0.5, 0.65, 0.85, 0.95],
    )
    defs = component.build_defs(context=None)
    result = dg.materialize(list(defs.assets))
    assert result.success

    mats = result.asset_materializations_for_node("kg_merge_calibration")
    metadata = mats[0].metadata
    assert metadata["precision"].value == pytest.approx(0.5)
    assert metadata["recall"].value == pytest.approx(0.5)
    assert metadata["f1"].value == pytest.approx(0.5)
    assert metadata["best_threshold_by_f1"].value == pytest.approx(0.5)
    assert metadata["n_belongs"].value == 2
    assert metadata["n_doesnt"].value == 2
    assert metadata["n_cant_tell"].value == 1
    assert metadata["n_unlabeled"].value == 1
    assert metadata["n_total"].value == 6

    output_value = result.output_for_node("kg_merge_calibration")
    assert output_value["n_total"] == 6


def test_default_candidate_thresholds_span_050_to_099(mod):
    thresholds = mod._default_candidate_thresholds()
    assert thresholds[0] == 0.50
    assert thresholds[-1] == 0.99
    assert len(thresholds) == 50
