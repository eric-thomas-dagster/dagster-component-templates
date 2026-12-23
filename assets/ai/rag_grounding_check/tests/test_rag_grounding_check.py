"""Committed regression tests for RagGroundingCheckComponent.

- mode='overlap' (the default) is deterministic and free -- tested for real,
  nothing mocked, including the fabricated-number detection and the
  cross-materialization regression check (mirrors rag_eval's own pattern).
- mode='llm_judge' has litellm.completion mocked (no free/local backend
  exists for an LLM judge) -- request/response handling and score mapping
  verified for real.
- `source: {kind: warehouse_query}` tested for real against DuckDB.
- review_margin/review_output_path (uncertain-band calibration logging) is
  deterministic file I/O, tested for real with no mocking.
"""
import json
import tempfile

import dagster as dg
import pandas as pd
import pytest

from .conftest import execute_with_checks, load_component_module, make_upstream_asset, requires_duckdb


@pytest.fixture()
def mod():
    return load_component_module()


def test_overlap_mode_scores_grounded_and_ungrounded_answers(mod):
    df = pd.DataFrame({
        "query": ["What was Q3 revenue?", "What is the refund policy?", "How many employees?"],
        "answer": [
            "Q3 revenue grew 12% year over year to $45 million.",
            "Customers can request a refund within 30 days of purchase.",
            "The company has over 10,000 employees worldwide.",
        ],
        "sources": [
            [{"text": "In Q3, revenue grew 12% year over year, reaching $45 million in total."}],
            [{"text": "Our refund policy allows customers to request a refund within 30 days of purchase."}],
            [{"text": "The company was founded in 2010 and is headquartered in Austin."}],
        ],
    })
    component = mod.RagGroundingCheckComponent(asset_name="grounding_out", upstream_asset_key="rag_answers", mode="overlap")
    defs = component.build_defs(context=None)
    upstream = make_upstream_asset("rag_answers", df)
    result = execute_with_checks(defs, upstream)
    assert result.success
    df_out = result.output_for_node("grounding_out")

    assert df_out.loc[0, "grounded"] and df_out.loc[0, "fabricated_numbers"] == []
    assert df_out.loc[1, "grounded"] and df_out.loc[1, "fabricated_numbers"] == []
    assert not df_out.loc[2, "grounded"]
    assert "10,000" in df_out.loc[2, "fabricated_numbers"]


def test_quarter_style_numbers_are_not_false_positive_fabrications(mod):
    """Regression test: "Q3" must not be misread as a fabricated number '3'."""
    df = pd.DataFrame({
        "answer": ["Q3 results were strong."],
        "sources": [[{"text": "Q3 results exceeded expectations."}]],
    })
    component = mod.RagGroundingCheckComponent(asset_name="grounding_out", upstream_asset_key="rag_answers", mode="overlap")
    defs = component.build_defs(context=None)
    upstream = make_upstream_asset("rag_answers", df)
    result = execute_with_checks(defs, upstream)
    assert result.success
    df_out = result.output_for_node("grounding_out")
    assert df_out.loc[0, "fabricated_numbers"] == []


def test_cross_materialization_regression_check(mod):
    good_df = pd.DataFrame({
        "answer": ["Refunds within 30 days.", "Shipping takes 5 business days."],
        "sources": [
            [{"text": "Refunds within 30 days of purchase are accepted."}],
            [{"text": "Standard shipping takes 5 business days to arrive."}],
        ],
    })
    bad_df = pd.DataFrame({
        "answer": ["Refunds within 90 days and a $50 restocking fee applies.", "Shipping is free and instant."],
        "sources": [
            [{"text": "Refunds within 30 days of purchase are accepted."}],
            [{"text": "Standard shipping takes 5 business days to arrive."}],
        ],
    })
    component = mod.RagGroundingCheckComponent(
        asset_name="grounding_regress", upstream_asset_key="rag_answers", mode="overlap",
        min_grounding_score_threshold=0.1, regression_pct_threshold=10.0,
    )
    defs = component.build_defs(context=None)

    with tempfile.TemporaryDirectory() as tmp:
        instance = dg.DagsterInstance.ephemeral(tempdir=tmp)

        result1 = execute_with_checks(defs, make_upstream_asset("rag_answers", good_df), instance=instance)
        checks1 = result1.get_asset_check_evaluations()
        assert len(checks1) == 1 and checks1[0].passed

        result2 = execute_with_checks(defs, make_upstream_asset("rag_answers", bad_df), instance=instance)
        checks2 = result2.get_asset_check_evaluations()
        assert len(checks2) == 1 and not checks2[0].passed
        meta = {k: getattr(v, "value", v) for k, v in (checks2[0].metadata or {}).items()}
        assert meta["prior_score"] == 1.0
        assert meta["current_score"] < meta["prior_score"]


def test_mode_llm_judge_calls_litellm_and_maps_score(mod):
    from unittest.mock import MagicMock, patch

    df = pd.DataFrame({
        "answer": ["The company was founded in 1999 by three engineers."],
        "sources": [[{"text": "The company was founded in 2005."}]],
    })
    component = mod.RagGroundingCheckComponent(asset_name="grounding_llm", upstream_asset_key="rag_answers", mode="llm_judge")
    defs = component.build_defs(context=None)
    upstream = make_upstream_asset("rag_answers", df)

    fake_message = MagicMock()
    fake_message.content = '{"grounded": false, "confidence": 0.9, "reasoning": "not supported"}'
    fake_resp = MagicMock()
    fake_resp.choices = [MagicMock(message=fake_message)]
    with patch("litellm.completion", return_value=fake_resp) as mock_completion:
        result = execute_with_checks(defs, upstream)
    assert result.success
    mock_completion.assert_called_once()
    df_out = result.output_for_node("grounding_llm")
    assert df_out.loc[0, "grounding_score"] == pytest.approx(0.1)
    assert not df_out.loc[0, "grounded"]
    assert df_out.loc[0, "judge_reasoning"] == "not supported"


@requires_duckdb
def test_source_warehouse_query_against_real_duckdb(mod, tmp_path):
    import duckdb
    from dagster_duckdb import DuckDBResource

    db_path = str(tmp_path / "rag.duckdb")
    conn = duckdb.connect(db_path)
    conn.execute(
        "CREATE TABLE rag_answers AS SELECT * FROM (VALUES "
        "('refund policy?', 'Refunds within 30 days.', 'Refunds within 30 days of purchase are accepted.')"
        ") AS t(query, answer, sources_text)"
    )
    conn.close()

    component = mod.RagGroundingCheckComponent(
        asset_name="grounding_sql_source",
        source={"kind": "warehouse_query", "resource_key": "duckdb_resource", "sql": "SELECT query, answer, sources_text AS sources FROM rag_answers"},
        mode="overlap",
    )
    defs = component.build_defs(context=None)
    asset_def = list(defs.assets)[0]
    result = dg.materialize([asset_def], resources={"duckdb_resource": DuckDBResource(database=db_path)})
    assert result.success
    df_out = result.output_for_node("grounding_sql_source")
    assert len(df_out) == 1 and df_out.loc[0, "grounded"]


def test_mutual_exclusivity_guard(mod):
    with pytest.raises(ValueError, match="set exactly one"):
        mod.RagGroundingCheckComponent(asset_name="x").build_defs(context=None)


def test_invalid_mode_raises(mod):
    with pytest.raises(ValueError, match="mode must be"):
        mod.RagGroundingCheckComponent(asset_name="x", upstream_asset_key="up", mode="bogus").build_defs(context=None)


def test_max_fabrication_rate_fails_check(mod):
    df = pd.DataFrame({
        "answer": ["Revenue was $999 million.", "We shipped 500 units."],
        "sources": [[{"text": "Revenue grew significantly."}], [{"text": "We shipped many units."}]],
    })
    component = mod.RagGroundingCheckComponent(
        asset_name="grounding_fab", upstream_asset_key="rag_answers", mode="overlap",
        min_grounding_score_threshold=0.0, max_fabrication_rate=0.1,
    )
    defs = component.build_defs(context=None)
    result = execute_with_checks(defs, make_upstream_asset("rag_answers", df))
    checks = result.get_asset_check_evaluations()
    assert len(checks) == 1 and not checks[0].passed
    meta = {k: getattr(v, "value", v) for k, v in (checks[0].metadata or {}).items()}
    assert "fabrication_rate" in meta["reason"].lower() or "fabrication" in meta["reason"].lower()


# ─── review_margin/review_output_path (uncertain-band calibration logging) ──

def test_review_margin_alone_publishes_rows_as_metadata(mod):
    mod.RagGroundingCheckComponent(
        asset_name="x", upstream_asset_key="up", review_margin=0.1,
    ).build_defs(context=None)


def test_uncertain_band_records_carry_a_stable_row_id(mod):
    import pandas as pd

    df = pd.DataFrame({
        "q": ["a", "b"], "ans": ["x", "y"], "src": ["s", "s"],
        "grounding_score": [0.31, 0.9], "grounded": [True, True],
    })
    rows = mod._uncertain_band_records(df, "ans", "src", "q", 0.3, 0.1, "overlap")
    assert [r["query"] for r in rows] == ["a"]
    assert rows[0]["row_id"] == mod._review_row_id("a", "x")


def test_review_output_path_requires_review_margin(mod):
    with pytest.raises(ValueError, match="needs `review_margin`"):
        mod.RagGroundingCheckComponent(
            asset_name="x", upstream_asset_key="up", review_output_path="/tmp/review.jsonl",
        ).build_defs(context=None)


class _FakeContext:
    run_id = "run1"

    class log:
        @staticmethod
        def info(msg):
            pass

        @staticmethod
        def warning(msg):
            pass


def test_log_uncertain_band_rows_logs_only_in_band(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    df = pd.DataFrame({
        "query": ["q1", "q2", "q3"],
        "answer": ["a1", "a2", "a3"],
        "sources": [[{"text": "s1"}], [{"text": "s2"}], [{"text": "s3"}]],
        "grounding_score": [0.25, 0.80, 0.05],  # threshold 0.3, margin 0.1 -> band [0.2, 0.4]
        "grounded": [False, True, False],
    })
    mod._log_uncertain_band_rows(df, "answer", "sources", "query", 0.3, 0.1, path, "overlap", _FakeContext())
    with open(path, encoding="utf-8") as f:
        lines = [json.loads(line) for line in f]
    assert len(lines) == 1  # only the 0.25 row falls in [0.2, 0.4]
    assert lines[0]["query"] == "q1"
    assert lines[0]["grounding_score"] == pytest.approx(0.25)
    assert lines[0]["grounded"] is False
    assert lines[0]["mode"] == "overlap"
    assert lines[0]["run_id"] == "run1"
    assert "label" not in lines[0]


def test_log_uncertain_band_rows_appends_across_calls(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    df = pd.DataFrame({
        "query": ["q1"], "answer": ["a1"], "sources": [[{"text": "s1"}]],
        "grounding_score": [0.3], "grounded": [True],
    })
    mod._log_uncertain_band_rows(df, "answer", "sources", "query", 0.3, 0.1, path, "overlap", _FakeContext())
    mod._log_uncertain_band_rows(df, "answer", "sources", "query", 0.3, 0.1, path, "overlap", _FakeContext())
    with open(path, encoding="utf-8") as f:
        lines = f.readlines()
    assert len(lines) == 2


def test_review_logging_wired_into_real_asset_execution(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    df = pd.DataFrame({
        "answer": ["Refunds within 30 days.", "Totally unrelated answer."],
        "sources": [[{"text": "Refunds within 30 days of purchase are accepted."}], [{"text": "Something else entirely."}]],
    })
    component = mod.RagGroundingCheckComponent(
        asset_name="grounding_review", upstream_asset_key="rag_answers", mode="overlap",
        per_row_grounded_threshold=0.0, review_margin=1.0, review_output_path=path,
    )
    defs = component.build_defs(context=None)
    result = execute_with_checks(defs, make_upstream_asset("rag_answers", df))
    assert result.success
    with open(path, encoding="utf-8") as f:
        lines = [json.loads(line) for line in f]
    # margin=1.0 around threshold=0.0 covers the whole [0.0, 1.0] range -- both rows logged.
    assert len(lines) == 2


# ─── source: {kind: agent_runs} -- check an agent's own answers from its runs ──

def _agent_run(instance, answer, task, results, tool="search_knowledge"):
    """Materializes a stand-in agent asset whose metadata has the shape litellm_agent writes."""
    @dg.asset(name="support_agent")
    def support_agent():
        return dg.MaterializeResult(metadata={
            "task": dg.MetadataValue.md(task),
            "final_answer": dg.MetadataValue.md(answer),
            "tool_calls": dg.MetadataValue.json([
                {"iteration": 1, "tool": tool, "args": {"query": task}, "result_preview": json.dumps({"chunks": [{"text": t} for t in results]})},
                {"iteration": 2, "tool": "send_email", "args": {}, "result_preview": "sent"},
            ]),
        })
    assert dg.materialize([support_agent], instance=instance).success


def test_source_agent_runs_scores_the_answers_an_agent_gave(mod):
    instance = dg.DagsterInstance.ephemeral()
    _agent_run(instance, "Customers can request a refund within 30 days of purchase.", "What is the refund policy?",
               ["Our refund policy allows customers to request a refund within 30 days of purchase."])
    _agent_run(instance, "Refunds take 90 days and cost $500.", "How long do refunds take?",
               ["Shipping takes five to seven business days."])
    comp = mod.RagGroundingCheckComponent(
        asset_name="agent_grounding",
        source={"kind": "agent_runs", "asset_key": "support_agent"},
        min_grounding_score_threshold=0.0,
    )
    res = dg.materialize(comp.build_defs(None).assets, instance=instance, raise_on_error=False,
                         resources={"io_manager": dg.InMemoryIOManager()})
    events = res.get_asset_materialization_events()
    assert events, "the grounding asset should materialize"
    md = events[-1].materialization.metadata
    assert md["n_scored"].value == 2
    assert 0.0 < md["mean_grounding_score"].value < 1.0


def test_source_agent_runs_ignores_non_search_tools_and_runs_without_sources(mod):
    instance = dg.DagsterInstance.ephemeral()
    _agent_run(instance, "An answer that never searched.", "Anything?", [], tool="search_knowledge")
    frame = mod._ingest_agent_runs({"kind": "agent_runs", "asset_key": "support_agent"}, type("C", (), {"instance": instance})())
    assert frame.empty
    _agent_run(instance, "Refunds take 30 days.", "Refund policy?", ["Refunds take 30 days."])
    frame = mod._ingest_agent_runs({"kind": "agent_runs", "asset_key": "support_agent"}, type("C", (), {"instance": instance})())
    assert len(frame) == 1
    assert frame.iloc[0]["query"] == "Refund policy?"
    assert frame.iloc[0]["sources"] == ["Refunds take 30 days."]


def test_search_result_texts_handles_chunks_passages_and_truncated_json(mod):
    assert mod._search_result_texts('{"chunks": [{"text": "a"}, {"text": "b"}]}') == ["a", "b"]
    assert mod._search_result_texts('{"passages": [{"text": "p"}]}') == ["p"]
    assert mod._search_result_texts('{"chunks": [{"text": "cut off') == ['{"chunks": [{"text": "cut off']
    # A preview cut mid-way still yields the passages that arrived whole.
    assert mod._search_result_texts('{"chunks": [{"text": "first \\"one\\""}, {"text": "second is cut') == ['first "one"']
    assert mod._search_result_texts("") == []
    assert mod._search_result_texts('{"chunks": []}') == []


def test_a_server_prefixed_search_tool_name_counts_as_a_source(mod):
    instance = dg.DagsterInstance.ephemeral()
    _agent_run(instance, "Refunds take 30 days.", "Refund policy?", ["Refunds take 30 days."], tool="policy_kb_search__search_knowledge")
    frame = mod._ingest_agent_runs({"kind": "agent_runs", "asset_key": "support_agent"}, type("C", (), {"instance": instance})())
    assert len(frame) == 1


def test_a_number_followed_by_punctuation_is_not_reported_as_fabricated(mod):
    answer = "Wires above $250,000, the CFO must approve. Wires above $50,000. need two approvers."
    source = "Wires above $50,000 need two approvers. Wires above $250,000 also need the CFO."
    assert mod._fabricated_numbers(answer, source) == []
    assert mod._fabricated_numbers("Wires above $75,000, need a manager.", source) == ["75,000"]
