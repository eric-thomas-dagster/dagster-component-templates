"""Committed tests for ContextCorrectionTrackerComponent. Real fsspec (local filesystem) and real
sentence-transformers embeddings throughout (free/local, skipped if not installed, same convention
as knowledge_graph_builder's own resolve-op tests) -- no mocking except the GitHub API calls a real
github_pr_tools resource would make, which are replaced by a fake `.call()` double recording what
it was asked to do."""
import json

import pytest

from .conftest import load_component_module

CLS = "ContextCorrectionTrackerComponent"


@pytest.fixture()
def mod():
    return load_component_module()


def _sentence_transformers_available() -> bool:
    try:
        import sentence_transformers  # noqa: F401
        return True
    except ImportError:
        return False


requires_sentence_transformers = pytest.mark.skipif(not _sentence_transformers_available(), reason="sentence-transformers not installed")


class _FakePrTools:
    """Records every propose_fix call it receives; never touches a real GitHub API."""

    def __init__(self):
        self.calls = []

    def call(self, tool, args):
        assert tool == "propose_fix"
        self.calls.append(args)
        return {"number": 100 + len(self.calls), "url": f"https://github.com/acme/repo/pull/{100 + len(self.calls)}"}


# ─── record_correction ──────────────────────────────────────────────────────

def test_record_correction_appends_and_returns_id(mod, tmp_path):
    tracker = mod.ContextCorrectionTracker(ledger=str(tmp_path / "ledger"))
    result = tracker.record_correction("MRR", "includes one-time fees", "excludes one-time fees", "t1", "u1")
    assert result["recorded"] is True
    assert "correction_id" in result
    entries = mod._CorrectionLedger(str(tmp_path / "ledger")).pending()
    assert len(entries) == 1
    assert entries[0]["topic"] == "MRR"
    assert entries[0]["status"] == "pending"


def test_record_correction_is_safe_to_call_repeatedly(mod, tmp_path):
    tracker = mod.ContextCorrectionTracker(ledger=str(tmp_path / "ledger"))
    for _ in range(3):
        tracker.record_correction("MRR", "x", "y", "t1", "u1")
    entries = mod._CorrectionLedger(str(tmp_path / "ledger")).pending()
    assert len(entries) == 3  # each call is its own observation, not deduped -- corroboration needs the repeats


def test_record_correction_requires_all_fields(mod, tmp_path):
    tracker = mod.ContextCorrectionTracker(ledger=str(tmp_path / "ledger"))
    result = tracker.record_correction("", "x", "y", "t1", "u1")
    assert "error" in result
    assert mod._CorrectionLedger(str(tmp_path / "ledger")).pending() == []


# ─── clustering ─────────────────────────────────────────────────────────────

@requires_sentence_transformers
def test_clustering_groups_near_duplicate_corrections(mod):
    entries = [
        {"topic": "MRR definition", "correct_understanding": "MRR excludes one-time services and fees."},
        {"topic": "MRR definition", "correct_understanding": "MRR excludes one time services and fees."},
        {"topic": "Trent is not an AE", "correct_understanding": "Trent is not a sales rep, remove from AE list."},
    ]
    clusters = mod._cluster_corrections(entries, similarity_threshold=0.85, embed_provider="sentence_transformers", embed_model=None, embed_api_key_env_var=None)
    sizes = sorted(len(c) for c in clusters)
    assert sizes == [1, 2]  # the two near-duplicate MRR entries cluster together, Trent stays separate


@requires_sentence_transformers
def test_clustering_keeps_genuinely_distinct_corrections_separate(mod):
    entries = [
        {"topic": "MRR definition", "correct_understanding": "MRR excludes one-time services and fees."},
        {"topic": "Churn definition", "correct_understanding": "Churn is measured on a trailing 12 month basis."},
    ]
    clusters = mod._cluster_corrections(entries, similarity_threshold=0.85, embed_provider="sentence_transformers", embed_model=None, embed_api_key_env_var=None)
    assert len(clusters) == 2


def test_clustering_empty_input_is_a_no_op(mod):
    assert mod._cluster_corrections([], similarity_threshold=0.85, embed_provider="sentence_transformers", embed_model=None, embed_api_key_env_var=None) == []


# ─── promotion qualification (OR-threshold boundary) ───────────────────────

def test_qualifies_at_distinct_thread_boundary(mod):
    cluster = [
        {"thread_id": "t1", "user_id": "u1"},
        {"thread_id": "t2", "user_id": "u1"},  # same user, different thread
    ]
    assert mod._qualifies_for_promotion(cluster, min_distinct_threads=2, min_distinct_users=2) is True  # threads clear it


def test_qualifies_at_distinct_user_boundary(mod):
    cluster = [
        {"thread_id": "t1", "user_id": "u1"},
        {"thread_id": "t1", "user_id": "u2"},  # same thread, different user
    ]
    assert mod._qualifies_for_promotion(cluster, min_distinct_threads=2, min_distinct_users=2) is True  # users clear it


def test_does_not_qualify_below_both_thresholds(mod):
    cluster = [
        {"thread_id": "t1", "user_id": "u1"},
        {"thread_id": "t1", "user_id": "u1"},  # same thread, same user -- one person repeating themselves
    ]
    assert mod._qualifies_for_promotion(cluster, min_distinct_threads=2, min_distinct_users=2) is False


# ─── YAML content schema ────────────────────────────────────────────────────

def test_context_file_yaml_matches_documented_schema(mod):
    entry = {
        "topic": "Monthly recurring revenue",
        "incorrect_understanding": "MRR includes one-time fees.",
        "correct_understanding": "MRR excludes one-time fees.",
        "search_keywords": "mrr, recurring revenue",
    }
    text = mod._context_file_yaml(entry)
    import yaml
    parsed = yaml.safe_load(text)
    assert set(parsed.keys()) == {"topic", "incorrect_understanding", "correct_understanding", "search_keywords"}
    assert parsed["topic"] == "Monthly recurring revenue"
    assert parsed["correct_understanding"] == "MRR excludes one-time fees."


# ─── promotion end-to-end (fake propose_fix) ───────────────────────────────

@requires_sentence_transformers
def test_promotion_opens_a_pr_for_a_qualifying_cluster_and_marks_it_promoted(mod, tmp_path):
    tracker = mod.ContextCorrectionTracker(ledger=str(tmp_path / "ledger"))
    tracker.record_correction("MRR definition", "includes one-time fees", "excludes one-time fees and pass-through charges", "t1", "u1")
    tracker.record_correction("MRR definition", "includes one time fees", "excludes one-time fees and pass-through charges", "t2", "u2")

    fake_pr_tools = _FakePrTools()
    result = mod.promote_corroborated_corrections(
        str(tmp_path / "ledger"), None,
        corroboration_similarity_threshold=0.85, min_distinct_threads=2, min_distinct_users=2,
        embed_provider="sentence_transformers", embed_model=None, embed_api_key_env_var=None,
        context_path="context", base_branch="main", branch_prefix="correction/",
        propose_fix=lambda args: fake_pr_tools.call("propose_fix", args),
    )
    assert result == {"clusters_seen": 1, "promoted": 1}
    assert len(fake_pr_tools.calls) == 1
    call = fake_pr_tools.calls[0]
    assert call["branch"].startswith("correction/")
    assert len(call["files"]) == 1
    assert call["files"][0]["path"].startswith("context/uncategorized/")
    import yaml
    parsed = yaml.safe_load(call["files"][0]["content"])
    assert parsed["topic"] == "MRR definition"

    entries = [mod._CorrectionLedger(str(tmp_path / "ledger")).get(cid) for cid in mod._CorrectionLedger(str(tmp_path / "ledger")).list_ids()]
    assert all(e["status"] == "promoted" for e in entries)


@requires_sentence_transformers
def test_promotion_never_reproposes_an_already_promoted_cluster(mod, tmp_path):
    tracker = mod.ContextCorrectionTracker(ledger=str(tmp_path / "ledger"))
    tracker.record_correction("MRR definition", "x", "excludes one-time fees", "t1", "u1")
    tracker.record_correction("MRR definition", "x", "excludes one-time fees", "t2", "u2")

    fake_pr_tools = _FakePrTools()
    kwargs = dict(
        corroboration_similarity_threshold=0.85, min_distinct_threads=2, min_distinct_users=2,
        embed_provider="sentence_transformers", embed_model=None, embed_api_key_env_var=None,
        context_path="context", base_branch="main", branch_prefix="correction/",
        propose_fix=lambda args: fake_pr_tools.call("propose_fix", args),
    )
    mod.promote_corroborated_corrections(str(tmp_path / "ledger"), None, **kwargs)
    assert len(fake_pr_tools.calls) == 1

    # a second tick with nothing new must not re-propose the already-promoted cluster
    result2 = mod.promote_corroborated_corrections(str(tmp_path / "ledger"), None, **kwargs)
    assert result2 == {"clusters_seen": 0, "promoted": 0}
    assert len(fake_pr_tools.calls) == 1


def test_promotion_does_not_qualify_a_single_uncorroborated_correction(mod, tmp_path):
    tracker = mod.ContextCorrectionTracker(ledger=str(tmp_path / "ledger"))
    tracker.record_correction("MRR definition", "x", "y", "t1", "u1")
    fake_pr_tools = _FakePrTools()
    result = mod.promote_corroborated_corrections(
        str(tmp_path / "ledger"), None,
        corroboration_similarity_threshold=0.85, min_distinct_threads=2, min_distinct_users=2,
        embed_provider="sentence_transformers", embed_model=None, embed_api_key_env_var=None,
        context_path="context", base_branch="main", branch_prefix="correction/",
        propose_fix=lambda args: fake_pr_tools.call("propose_fix", args),
    )
    assert result["promoted"] == 0
    assert fake_pr_tools.calls == []
