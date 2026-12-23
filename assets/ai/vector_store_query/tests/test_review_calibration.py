"""review_margin/review_output_path: samples retrieval candidates near score_threshold into a
JSONL log for human labeling (relevant/not_relevant/cant_tell), direction-aware for
relevance_score/score (higher is better) vs distance (lower is better) -- see
retrieval_relevance_calibration_check for the read-back half of this workflow."""
import json

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
VectorStoreQueryComponent = mod.VectorStoreQueryComponent


def _component(**kw):
    attrs = dict(
        asset_name="results", provider="s3vectors", collection_name="idx",
        vector_bucket_name="buck", aws_region="us-east-2", upstream_asset_key="queries",
    )
    attrs.update(kw)
    return VectorStoreQueryComponent(**attrs)


def test_review_margin_without_review_output_path_raises():
    with pytest.raises(ValueError, match="review_margin and review_output_path"):
        _component(score_threshold=0.3, review_margin=0.05)


def test_review_output_path_without_review_margin_raises(tmp_path):
    with pytest.raises(ValueError, match="review_margin and review_output_path"):
        _component(score_threshold=0.3, review_output_path=str(tmp_path / "review.jsonl"))


def test_review_margin_without_score_threshold_raises(tmp_path):
    with pytest.raises(ValueError, match="require.*score_threshold"):
        _component(review_margin=0.05, review_output_path=str(tmp_path / "review.jsonl"))


def test_review_fields_both_unset_is_fine():
    _component()  # no error


# ─── direct unit tests over _rerank_and_filter_results / _log_review_candidates ──────────────
# (no provider dependency needed -- these operate on plain result dicts, the shape every
# provider branch already produces before this shared post-processing step runs)

def _read_jsonl(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def test_logs_in_band_distance_candidates_both_kept_and_dropped(tmp_path):
    review_path = tmp_path / "review.jsonl"
    results = [
        {"id": "dropped_in_band", "distance": 0.32, "metadata": {"text": "a"}},  # in [0.25, 0.35], but > 0.30 -> filtered out
        {"id": "kept_in_band", "distance": 0.28, "metadata": {"text": "b"}},     # in [0.25, 0.35], <= 0.30 -> kept
        {"id": "far_outside_band", "distance": 0.80, "metadata": {"text": "c"}},
    ]
    out = mod._rerank_and_filter_results(
        results, provider="s3vectors", query_text="q", search_mode="vector",
        text_metadata_key="text", top_k=10, rerank_model=None, rerank_api_key_env_var="X",
        score_threshold=0.30, review_margin=0.05, review_output_path=str(review_path), run_id="run1",
    )
    logged = _read_jsonl(review_path)
    assert {r["metric_value"] for r in logged} == {0.32, 0.28}
    kept_map = {r["metric_value"]: r["kept"] for r in logged}
    assert kept_map[0.28] is True   # 0.28 <= 0.30 threshold -> kept (distance: lower is better)
    assert kept_map[0.32] is False  # 0.32 > 0.30 -> dropped
    assert all(r["metric_name"] == "distance" for r in logged)
    assert all(r["run_id"] == "run1" for r in logged)
    assert {r["id"] for r in out} == {"kept_in_band"}  # the actual filter result is unaffected by logging


def test_does_not_log_out_of_band_candidates(tmp_path):
    review_path = tmp_path / "review.jsonl"
    results = [{"id": "far", "distance": 0.80, "metadata": {"text": "c"}}]
    mod._rerank_and_filter_results(
        results, provider="s3vectors", query_text="q", search_mode="vector",
        text_metadata_key="text", top_k=10, rerank_model=None, rerank_api_key_env_var="X",
        score_threshold=0.30, review_margin=0.05, review_output_path=str(review_path), run_id="run1",
    )
    assert not review_path.exists()


def test_logs_in_band_score_candidates_higher_is_better_direction(tmp_path):
    review_path = tmp_path / "review.jsonl"
    results = [
        {"id": "above", "score": 0.52, "metadata": {"text": "a"}},
        {"id": "below", "score": 0.48, "metadata": {"text": "b"}},
    ]
    mod._rerank_and_filter_results(
        results, provider="pinecone", query_text="q", search_mode="vector",
        text_metadata_key="text", top_k=10, rerank_model=None, rerank_api_key_env_var="X",
        score_threshold=0.50, review_margin=0.05, review_output_path=str(review_path), run_id="run2",
    )
    logged = {r["metric_value"]: r for r in _read_jsonl(review_path)}
    assert logged[0.52]["kept"] is True   # score: higher is better, 0.52 >= 0.50
    assert logged[0.48]["kept"] is False
    assert all(r["metric_name"] == "score" for r in logged.values())


def test_logs_in_band_relevance_score_candidates_via_rerank_model_path(tmp_path, monkeypatch):
    review_path = tmp_path / "review.jsonl"
    monkeypatch.setattr(mod, "_apply_rerank_model", lambda query_text, texts, model, api_key_env_var: [0.6, 0.4])
    results = [
        {"id": "a", "metadata": {"text": "doc a"}},
        {"id": "b", "metadata": {"text": "doc b"}},
    ]
    mod._rerank_and_filter_results(
        results, provider="pinecone", query_text="q", search_mode="vector",
        text_metadata_key="text", top_k=10, rerank_model="some-rerank-model", rerank_api_key_env_var="X",
        score_threshold=0.50, review_margin=0.15, review_output_path=str(review_path), run_id="run3",
    )
    logged = {r["metric_value"]: r for r in _read_jsonl(review_path)}
    assert logged[0.6]["metric_name"] == "relevance_score"
    assert logged[0.6]["kept"] is True
    assert logged[0.4]["kept"] is False


def test_review_log_appends_across_calls(tmp_path):
    review_path = tmp_path / "review.jsonl"
    for value in (0.28, 0.29):
        mod._rerank_and_filter_results(
            [{"id": "x", "distance": value, "metadata": {"text": "a"}}],
            provider="s3vectors", query_text="q", search_mode="vector", text_metadata_key="text",
            top_k=10, rerank_model=None, rerank_api_key_env_var="X", score_threshold=0.30,
            review_margin=0.05, review_output_path=str(review_path), run_id="r",
        )
    assert len(_read_jsonl(review_path)) == 2


def test_document_text_preview_truncated_to_500_chars(tmp_path):
    review_path = tmp_path / "review.jsonl"
    long_text = "x" * 1000
    mod._rerank_and_filter_results(
        [{"id": "a", "distance": 0.29, "metadata": {"text": long_text}}],
        provider="s3vectors", query_text="q", search_mode="vector", text_metadata_key="text",
        top_k=10, rerank_model=None, rerank_api_key_env_var="X", score_threshold=0.30,
        review_margin=0.05, review_output_path=str(review_path), run_id="r",
    )
    logged = _read_jsonl(review_path)[0]
    assert len(logged["document_text_preview"]) == 500


# ─── end-to-end: proves build_defs actually threads self.review_margin/review_output_path
# through to the execution loop's _rerank_and_filter_results call, not just that the standalone
# function works in isolation. ──────────────────────────────────────────────────────────────

def _write_demo_file(path, rows):
    data = {"indexes": {"idx": {"dimension": len(rows[0][1]), "distanceMetric": "cosine", "vectors": {}}}}
    for key, vector, metadata in rows:
        data["indexes"]["idx"]["vectors"][key] = {"data": {"float32": vector}, "metadata": metadata}
    path.write_text(json.dumps(data), encoding="utf-8")


def _materialize(comp, df, **kwargs):
    @dg.asset(name="queries")
    def queries():
        return df

    defs = comp.build_defs(None)
    return dg.materialize([queries, *defs.assets], **kwargs)


def test_end_to_end_materialize_writes_review_log(tmp_path):
    demo_path = tmp_path / "demo.json"
    review_path = tmp_path / "review.jsonl"
    _write_demo_file(demo_path, [
        ("doc_0", [1.0, 0.0], {"text": "a"}),       # distance 0.0 -- clearly kept, out of band
        ("doc_1", [0.75, 0.66], {"text": "b"}),     # moderate distance -- should land in-band
    ])
    comp = _component(
        connection_string=str(demo_path), top_k=2, score_threshold=0.3,
        review_margin=0.3, review_output_path=str(review_path),
    )
    result = _materialize(comp, pd.DataFrame({"embedding": [[1.0, 0.0]]}), raise_on_error=True)
    assert result.success
    assert review_path.exists()
    logged = _read_jsonl(review_path)
    assert len(logged) >= 1
    assert all(r["metric_name"] == "distance" for r in logged)
    assert all(r["run_id"] for r in logged)
