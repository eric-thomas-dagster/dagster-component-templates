"""Committed tests for GroundingCalibrationCheckComponent. Pure file-read + arithmetic --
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


def _record(grounding_score, grounded, label=None, mode="overlap"):
    r = {
        "query": "q", "answer": "a", "sources_preview": "s",
        "grounding_score": grounding_score, "grounded": grounded, "mode": mode,
        "run_id": "run1", "timestamp": "2026-01-01T00:00:00+00:00",
    }
    if label is not None:
        r["label"] = label
    return r


# ─── label bucketing / confusion-matrix helpers ────────────────────────────

def test_missing_label_excluded_and_counted(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record(0.9, True, label="grounded"),
        _record(0.3, False),  # no label at all -> unlabeled
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())
    assert report["n_unlabeled"] == 1
    assert report["n_total"] == 2
    assert report["n_grounded"] == 1


def test_unrecognized_label_value_treated_as_unlabeled(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [_record(0.9, True, label="maybe")])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())
    assert report["n_unlabeled"] == 1
    assert report["n_grounded"] == 0


def test_cant_tell_excluded_from_precision_recall_f1(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record(0.9, True, label="grounded"),
        _record(0.4, False, label="not_grounded"),
        _record(0.85, True, label="cant_tell"),
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())
    assert report["n_cant_tell"] == 1
    assert report["precision"] == pytest.approx(1.0)
    assert report["recall"] == pytest.approx(1.0)
    assert report["f1"] == pytest.approx(1.0)


def test_malformed_json_line_skipped_without_raising(mod, tmp_path):
    path = tmp_path / "review.jsonl"
    path.write_text('{"grounding_score": 0.9, "grounded": true, "label": "grounded"}\nnot valid json\n', encoding="utf-8")
    records = mod._load_labeled_review_records(str(path), _Logger())
    assert len(records) == 1


def test_missing_review_file_raises(mod, tmp_path):
    with pytest.raises(ValueError, match="does not exist"):
        mod._load_labeled_review_records(str(tmp_path / "nope.jsonl"), _Logger())


# ─── confusion matrix at the threshold actually used, and the sweep ────────

def _mixed_fixture():
    return [
        _record(0.90, True, label="grounded"),       # TP
        _record(0.60, False, label="grounded"),      # FN
        _record(0.82, True, label="not_grounded"),   # FP
        _record(0.40, False, label="not_grounded"),  # TN
        _record(0.85, True, label="cant_tell"),       # excluded
        _record(0.30, False),                         # unlabeled, excluded
    ]


def test_precision_recall_f1_at_actual_threshold(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _mixed_fixture())
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())

    assert report["n_grounded"] == 2
    assert report["n_not_grounded"] == 2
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
    assert sweep_by_t[0.5]["f1"] == pytest.approx(0.8, abs=1e-6)
    assert sweep_by_t[0.95]["f1"] == pytest.approx(0.0)
    assert report["best_threshold_by_f1"] == pytest.approx(0.5)
    assert report["best_threshold_f1"] == pytest.approx(0.8, abs=1e-6)


def test_no_grounded_or_not_grounded_records_degrades_gracefully(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [_record(0.9, True, label="cant_tell")])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5, 0.7], _Logger())
    assert report["precision"] == 0.0
    assert report["recall"] == 0.0
    assert report["f1"] == 0.0
    assert report["best_threshold_by_f1"] is None


def test_missing_grounding_score_excluded_from_sweep(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    records_raw = _mixed_fixture()
    records_raw.append({"query": "q", "answer": "a", "grounded": True, "label": "grounded", "run_id": "r", "timestamp": "t", "mode": "overlap"})
    _write_jsonl(path, records_raw)
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], _Logger())
    # the extra record has no grounding_score -- counted in n_grounded/n_total but excluded
    # from the sweep (always predicted not-grounded there), so actual_counts still uses its
    # stored `grounded` field and gains one more TP.
    assert report["n_grounded"] == 3
    assert report["actual_counts"]["tp"] == 2


# ─── end-to-end: real component + real Dagster asset materialization ──────

def test_end_to_end_asset_materialize_reports_expected_metadata(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _mixed_fixture())

    component = mod.GroundingCalibrationCheckComponent(
        asset_name="rag_grounding_calibration",
        labeled_review_path=path,
        candidate_thresholds=[0.5, 0.65, 0.85, 0.95],
    )
    defs = component.build_defs(context=None)
    result = dg.materialize(list(defs.assets))
    assert result.success

    mats = result.asset_materializations_for_node("rag_grounding_calibration")
    metadata = mats[0].metadata
    assert metadata["precision"].value == pytest.approx(0.5)
    assert metadata["recall"].value == pytest.approx(0.5)
    assert metadata["f1"].value == pytest.approx(0.5)
    assert metadata["best_threshold_by_f1"].value == pytest.approx(0.5)
    assert metadata["n_grounded"].value == 2
    assert metadata["n_not_grounded"].value == 2
    assert metadata["n_cant_tell"].value == 1
    assert metadata["n_unlabeled"].value == 1
    assert metadata["n_total"].value == 6

    output_value = result.output_for_node("rag_grounding_calibration")
    assert output_value["n_total"] == 6


def test_default_candidate_thresholds_span_000_to_098(mod):
    thresholds = mod._default_candidate_thresholds()
    assert thresholds[0] == 0.00
    assert thresholds[-1] == 0.98
    assert len(thresholds) == 50
