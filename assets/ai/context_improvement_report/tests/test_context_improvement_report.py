"""ContextImprovementReportComponent through real Dagster materializations, against REAL receipt stores (the SQLite
ContextReceiptStore and the SQLAlchemy SqlContextReceiptStore on a sqlite file) written with the store's own API and
receipt_outcome_ingestion's own ingest_feedback. Nothing is mocked except the clock the store stamps rows with."""
import importlib.util
import math
import sqlite3
from datetime import datetime, timedelta, timezone

import dagster as dg
import pandas as pd
import pytest

from .conftest import ROOT

UTC = timezone.utc
AS_OF = datetime(2026, 12, 15, tzinfo=UTC)          # current window [Dec 8, Dec 15), previous [Dec 1, Dec 8)
PREV = datetime(2026, 12, 3, 12, tzinfo=UTC)
CUR = datetime(2026, 12, 10, 12, tzinfo=UTC)
B0, B1, R0, F0 = "support_kb_billing_0", "support_kb_billing_1", "support_kb_refunds_0", "faq_kb_shipping_0"
SOURCE = {B0: "support_kb", B1: "support_kb", R0: "support_kb", F0: "faq_kb"}


def answer(store, clock, at, items, *, signal=None, ref="user", model=None, purpose=None, policy_version="prompt-v1",
           caller_id=None, pending=False):
    clock.set(at)
    rid = store.record_retrieval(
        context_name="support", items=[{"item_id": i, "source_asset_key": SOURCE.get(i, "kb"), "rank": n} for n, i in enumerate(items)],
        purpose=purpose, policy_version=policy_version, caller_id=caller_id)
    if model:
        store.attach_output(rid, output_id=f"out-{rid}", model=model, output_hash="h")
    if signal:
        clock.set(at + timedelta(hours=1))
        store.record_outcome(rid, signal=signal, outcome_ref=ref, pending=pending)
    return rid


def seed(store, clock, imod):
    """Billing got better, refunds got worse (and is now at risk), faq is new, one billing chunk stopped being used.
    Previous answers ran on model-old ($0.02 each), current ones on model-new ($0.01 each). Returns per-receipt costs."""
    costs = []
    t = PREV
    for n in range(10):            # previous: billing 3/10 positive, refunds 8/10 positive
        t += timedelta(minutes=5)
        costs.append((answer(store, clock, t, [B0, B1], signal="thumbs_up" if n < 3 else "thumbs_down", model="model-old"), 0.02))
        costs.append((answer(store, clock, t, [R0], signal="thumbs_up" if n < 8 else "thumbs_down", model="model-old"), 0.02))
    t = CUR
    csat = []
    for n in range(10):            # current billing: CSAT 5 (8x) / 1 (2x), ingested by receipt_outcome_ingestion
        t += timedelta(minutes=5)
        rid = answer(store, clock, t, [B0], model="model-new")
        costs.append((rid, 0.01))
        csat.append({"receipt_id": rid, "rating": 5 if n < 8 else 1, "user_id": f"u{n}", "created_at": (t + timedelta(hours=2)).isoformat()})
    clock.set(CUR + timedelta(hours=3))
    rep = imod.ingest_feedback(store, csat, {"receipt_id": "receipt_id", "value": "rating", "scale": {"min": 1, "max": 5},
                                             "signal_value": "csat", "outcome_ref": "user_id", "occurred_at": "created_at"},
                               cursor=None, on_bad_row="fail", on_unknown_receipt="fail", max_rows=None, now=CUR + timedelta(hours=3))
    assert rep["outcomes_recorded"] == 10
    # a pending (unapproved) thumbs-down must not count: an 11th billing answer, unrated
    costs.append((answer(store, clock, t + timedelta(minutes=1), [B0], signal="thumbs_down", ref="reviewer", model="model-new", pending=True), 0.01))
    for n in range(10):            # current refunds: 2/10 positive; one rating flipped up -> down by the same user (supersedes)
        t += timedelta(minutes=5)
        rid = answer(store, clock, t, [R0], signal="thumbs_up" if n < 3 else "thumbs_down", model="model-new")
        costs.append((rid, 0.01))
        if n == 2:
            clock.set(t + timedelta(hours=5))
            store.record_outcome(rid, signal="thumbs_down", outcome_ref="user")
    for n in range(3):             # faq: new and unrated, no output attached
        answer(store, clock, t + timedelta(minutes=n + 1), [F0])
    clock.set(datetime(2026, 12, 20, tzinfo=UTC))   # an outcome after as_of is ignored
    store.record_outcome(costs[-1][0], signal="thumbs_up", outcome_ref="late")
    return costs


def run(mod, store, *, cost_df=None, instance=None, extra_assets=(), **attrs):
    attrs.setdefault("as_of", AS_OF.isoformat())
    assets = list(extra_assets)
    if cost_df is not None:
        @dg.asset(name="llm_costs")
        def llm_costs():
            return cost_df

        assets.append(llm_costs)
        attrs.setdefault("cost_asset_key", "llm_costs")
    comp = mod.ContextImprovementReportComponent(**attrs)
    result = dg.materialize([*assets, *comp.build_defs(None).assets], resources={"context_receipts": store},
                            instance=instance or dg.DagsterInstance.ephemeral())
    assert result.success
    return result


def meta(result, key="context_improvement_report"):
    for ev in result.get_asset_materialization_events():
        if ev.materialization.asset_key == dg.AssetKey(key):
            return {k: v.value for k, v in ev.materialization.metadata.items()}
    raise AssertionError(f"{key} did not materialize")


def row(df, level, **match):
    sel = df[df["level"] == level]
    for k, v in match.items():
        sel = sel[sel[k] == v]
    assert len(sel) == 1, (level, match, sel)
    return sel.iloc[0]


@pytest.fixture
def store(smod, clock, tmp_path):
    return smod.ContextReceiptStore(str(tmp_path / "receipts.sqlite3"))


def test_improvement_deltas_per_source_document_chunk(mod, store, clock, imod):
    seed(store, clock, imod)
    result = run(mod, store)
    df = result.output_for_node("context_improvement_report")

    billing = row(df, "document", document_id="support_kb_billing")
    assert (billing["prev_answers"], billing["prev_rated"], billing["prev_positive"]) == (10, 10, 3)
    assert (billing["answers"], billing["rated"], billing["positive"], billing["negative"]) == (11, 10, 8, 2)  # pending one unrated
    assert billing["prev_positive_rate"] == 0.3 and billing["positive_rate"] == 0.8
    assert billing["positive_rate_change"] == 0.5 and billing["trend"] == "improved"
    assert billing["mean_outcome"] == 0.6 and billing["mean_outcome_change"] == 1.0   # -0.4 -> 0.6

    refunds = row(df, "document", document_id="support_kb_refunds")
    assert (refunds["prev_positive_rate"], refunds["positive_rate"]) == (0.8, 0.2)   # the flipped rating counts as negative
    assert refunds["trend"] == "worsened" and refunds["status"] == "contains_at_risk"
    r0 = row(df, "chunk", item_id=R0)
    assert r0["status"] == "at_risk" and r0["mean_outcome"] == -0.6 and r0["at_risk_chunks"] == 1

    assert row(df, "chunk", item_id=B1)["trend"] == "no_longer_used"
    faq = row(df, "document", document_id="faq_kb_shipping")
    assert faq["trend"] == "new" and faq["answers"] == 3 and faq["rated"] == 0 and math.isnan(faq["positive_rate"])

    src = row(df, "source", source_asset_key="support_kb")   # an answer counts once per source even with two of its chunks
    assert (src["prev_answers"], src["prev_positive"], src["answers"], src["positive"]) == (20, 11, 21, 10)
    assert src["at_risk_chunks"] == 1

    m = meta(result)
    assert (m["answers"], m["previous_answers"], m["rated_answers"]) == (24, 20, 20)
    assert m["positive_rate"] == 0.5 and m["previous_positive_rate"] == 0.55
    assert m["improved_documents"] == 1 and m["worsened_documents"] == 1 and m["at_risk_chunks"] == 1
    assert "support_kb_billing" in m["top_improved"] and "support_kb_refunds" in m["top_worsened"]
    assert m["markdown_summary"].startswith("## Context improvement report: 2026-12-08 to 2026-12-15")
    assert "### Improved documents\n- `support_kb_billing`: positive rate 30.0% -> 80.0% (+50.0 pts" in m["markdown_summary"]
    assert "Not recorded" in m["markdown_summary"]   # no cost source configured
    assert "| period |" in m["quality_trend"]


def test_cost_per_answer_and_per_positive_answer(mod, store, clock, imod):
    costs = seed(store, clock, imod)
    cost_df = pd.DataFrame([{"receipt_id": rid, "cost_usd": c, "tokens_total": 500} for rid, c in costs])
    result = run(mod, store, cost_df=cost_df, model_cost_per_answer_usd={"*": 0.005})
    m = meta(result)
    assert "| model |" in m["cost_by_model"] and "model-new" in m["cost_by_model"]

    # recompute the table from the component's pure function to inspect it row by row
    receipts, events = mod.read_receipts(store, AS_OF - timedelta(days=14))
    rep = mod.compute_report(receipts, events, as_of=AS_OF,
                             cost_by_receipt={rid: {"cost_usd": c, "tokens": 500} for rid, c in costs},
                             model_cost_per_answer_usd={"*": 0.005})
    cost = rep["cost"].set_index("model")
    new = cost.loc["model-new"]
    assert (new["prompt_version"], new["answers"], new["rated"], new["positive"]) == ("prompt-v1", 21, 20, 10)
    assert new["total_cost_usd"] == pytest.approx(0.21) and new["cost_per_answer_usd"] == pytest.approx(0.01)
    assert new["cost_per_positive_answer_usd"] == pytest.approx(0.021) and new["tokens_per_answer"] == 500
    old = cost.loc["model-old"]
    assert old["answers"] == 0 and old["prev_answers"] == 20 and old["prev_cost_per_answer_usd"] == pytest.approx(0.02)
    unknown = cost.loc["(unknown)"]       # faq answers: no output attached, cost estimated from model_cost_per_answer_usd
    assert unknown["answers"] == 3 and unknown["cost_estimated_answers"] == 3 and unknown["cost_per_answer_usd"] == pytest.approx(0.005)
    total = cost.loc["ALL"]
    assert total["answers"] == 24 and total["total_cost_usd"] == pytest.approx(0.225)
    assert total["cost_per_answer_usd"] == pytest.approx(0.225 / 24)
    assert total["cost_per_positive_answer_usd"] == pytest.approx(0.0225)
    assert total["prev_cost_per_answer_usd"] == pytest.approx(0.02)
    assert m["cost_per_answer_usd"] == pytest.approx(0.225 / 24, abs=1e-6) and m["cost_coverage"] == 1.0


def test_cost_not_recorded_is_nan_not_zero(mod, store, clock, imod):
    seed(store, clock, imod)
    m = meta(run(mod, store))
    assert "cost_per_answer_usd" not in m          # NaN numbers are left out of the metadata, never reported as $0


def _load_ab_analysis():
    path = ROOT / "assets" / "analytics" / "ab_test_analysis" / "component.py"
    spec = importlib.util.spec_from_file_location("ab_test_analysis_for_report_tests", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_ab_summary_from_rag_shadow_split_uses_ab_test_analysis_statistics(mod, store, clock):
    t = CUR
    for n in range(40):
        t += timedelta(minutes=1)
        answer(store, clock, t, [B0], signal="thumbs_up" if n < 20 else "thumbs_down", purpose="answer_question")
        answer(store, clock, t, [B0], signal="thumbs_up" if n < 32 else "thumbs_down", purpose="shadow:large-embeddings")
    answer(store, clock, t, [B0], purpose="shadow:large-embeddings")   # unrated: in the arm's answers, not in the test
    result = run(mod, store, ab_arm_source="shadow", ab_minimum_sample_size=30)
    m = meta(result)
    assert m["ab_control_arm"] == "live" and m["ab_treatment_arm"] == "shadow:large-embeddings"
    expected = _load_ab_analysis().ab_proportion_test(40, 20, 40, 32, confidence_level=0.95, min_sample_size=30,
                                                      min_detectable_effect=0.05, control_variant="live",
                                                      treatment_variant="shadow:large-embeddings")
    assert m["ab_p_value"] == round(float(expected["p_value"]), 4)
    assert m["ab_lift_pct"] == pytest.approx(60.0)
    assert m["ab_is_significant"] is True and m["ab_winner"] == "shadow:large-embeddings"
    assert m["ab_recommendation"] == "Implement treatment (statistically significant improvement)"
    assert "| arm |" in m["ab_summary"] and "### A/B: shadow:large-embeddings vs live" in m["markdown_summary"]

    receipts, events = mod.read_receipts(store, AS_OF - timedelta(days=14))
    ab = mod.compute_report(receipts, events, as_of=AS_OF, ab={"arm_source": "shadow", "minimum_sample_size": 30})["ab"].set_index("arm")
    assert (ab.loc["live", "role"], ab.loc["live", "rated"], ab.loc["live", "positive_rate"]) == ("control", 40, 0.5)
    shadow = ab.loc["shadow:large-embeddings"]
    assert (shadow["answers"], shadow["rated"], shadow["positive_rate"]) == (41, 40, 0.8)
    assert shadow["z_score"] == round(float(expected["z_score"]), 3)


def test_ab_column_arm_and_insufficient_sample(mod, store, clock):
    for n in range(10):
        answer(store, clock, CUR + timedelta(minutes=n), [B0], signal="thumbs_up", policy_version="prompt-v2")
        answer(store, clock, CUR + timedelta(minutes=n), [B0], signal="thumbs_up" if n < 5 else "thumbs_down", policy_version="prompt-v1")
    m = meta(run(mod, store, ab_arm_source="column", ab_arm_column="policy_version", ab_control_arm="prompt-v1"))
    assert m["ab_control_arm"] == "prompt-v1" and m["ab_treatment_arm"] == "prompt-v2"
    assert m["ab_recommendation"] == "Continue (insufficient sample size)" and m["ab_winner"] == ""


def test_ab_hash_matches_ab_treatments_assignment(mod, store, clock):
    path = ROOT / "assets" / "analytics" / "ab_treatments" / "component.py"
    spec = importlib.util.spec_from_file_location("ab_treatments_for_report_tests", path)
    tmod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tmod)
    users = pd.DataFrame({"user_id": [f"user-{i}" for i in range(300)]})

    @dg.asset(name="users")
    def users_asset():
        return users

    comp = tmod.ABTreatmentsComponent(asset_name="assigned", upstream_asset_key="users", user_id_column="user_id",
                                      experiment_id="kb-rewrite", variants=["control", "treatment"], weights=[0.3, 0.7])
    assigned = dg.materialize([users_asset, *comp.build_defs(None).assets]).output_for_node("assigned")
    mine = [mod.ab_assign_variant(u, "kb-rewrite", ["control", "treatment"], [0.3, 0.7]) for u in users["user_id"]]
    assert mine == assigned["variant"].tolist()

    for i in range(20):
        answer(store, clock, CUR + timedelta(minutes=i), [B0], signal="thumbs_up", caller_id=f"user-{i}")
    m = meta(run(mod, store, ab_arm_source="hash", ab_experiment_id="kb-rewrite", ab_weights=[0.3, 0.7]))
    expected = {v: mine[:20].count(v) for v in set(mine[:20])}
    receipts, events = mod.read_receipts(store, AS_OF - timedelta(days=14))
    ab = mod.compute_report(receipts, events, as_of=AS_OF, ab={"arm_source": "hash", "experiment_id": "kb-rewrite",
                                                              "variants": ["control", "treatment"], "weights": [0.3, 0.7]})["ab"]
    assert dict(zip(ab["arm"], ab["answers"])) == expected and m["ab_arms"] == len(expected)


def test_quarantined_status_from_knowledge_asset_metadata(mod, store, clock, imod):
    seed(store, clock, imod)
    instance = dg.DagsterInstance.ephemeral()

    @dg.asset(name="support_kb")
    def support_kb(context):
        context.add_output_metadata({"receipts_feedback": dg.MetadataValue.json({"schema_version": 1, "quarantined_ids": [B1]})})
        return 1

    dg.materialize([support_kb], instance=instance)
    comp =mod.ContextImprovementReportComponent(as_of=AS_OF.isoformat(), knowledge_asset_keys=["support_kb"])
    (asset_def,) = comp.build_defs(None).assets
    assert dg.AssetKey("support_kb") in asset_def.dependency_keys
    result = dg.materialize([asset_def], resources={"context_receipts": store}, instance=instance)
    df = result.output_for_node("context_improvement_report")
    assert row(df, "chunk", item_id=B1)["status"] == "quarantined"
    billing = row(df, "document", document_id="support_kb_billing")
    assert billing["status"] == "contains_quarantined" and billing["quarantined_chunks"] == 1
    assert meta(result)["quarantined_chunks"] == 1


def test_summary_asset_and_output_tables(mod, store, clock, imod, tmp_path, monkeypatch):
    seed(store, clock, imod)
    db = tmp_path / "report.sqlite"
    monkeypatch.setenv("REPORT_DB_URL", f"sqlite:///{db.as_posix()}")
    result = run(mod, store, summary_asset_name="context_improvement_summary", output_connection_string_env_var="REPORT_DB_URL",
                 output_table="ctx_improvement", output_cost_table="ctx_cost", output_trend_table="ctx_trend", output_if_exists="append")
    summary = result.output_for_node("context_improvement_report_assets", "summary")
    assert list(summary.columns[:4]) == ["title", "date", "summary", "body"] and len(summary) == 1
    assert summary.loc[0, "date"] == "2026-12-15" and "### Improved documents" in summary.loc[0, "body"]
    m = meta(result)
    df = result.output_for_node("context_improvement_report_assets", "report")
    assert m["written/ctx_improvement"] == len(df)
    with sqlite3.connect(db) as conn:
        n_rows = conn.execute("SELECT COUNT(*) FROM ctx_improvement").fetchone()[0]
        windows = conn.execute("SELECT DISTINCT window_end FROM ctx_cost").fetchall()
        assert conn.execute("SELECT COUNT(*) FROM ctx_trend").fetchone()[0] > 0
    assert n_rows == len(df) and windows == [(AS_OF.isoformat(),)]


def test_sql_store_backend_gives_the_same_report(mod, smod, store, clock, imod, tmp_path):
    seed(store, clock, imod)
    sql_store = smod.SqlContextReceiptStore(engine=f"sqlite:///{(tmp_path / 'sql_receipts.sqlite3').as_posix()}")
    seed(sql_store, clock, imod)
    a = run(mod, store).output_for_node("context_improvement_report")
    b = run(mod, sql_store).output_for_node("context_improvement_report")
    pd.testing.assert_frame_equal(a.drop(columns=["window_end"]), b.drop(columns=["window_end"]))


def test_weekly_trend_and_validation(mod, store, clock, imod):
    seed(store, clock, imod)
    receipts, events = mod.read_receipts(store, AS_OF - timedelta(days=14))
    trend = mod.compute_report(receipts, events, as_of=AS_OF, trend_grain="week")["trend"]
    assert trend["period"].tolist() == ["2026-11-30", "2026-12-07"] and trend["answers"].sum() == 44
    daily = mod.compute_report(receipts, events, as_of=AS_OF)["trend"]
    assert daily.set_index("period").loc["2026-12-03", "positive_rate"] == 0.55
    with pytest.raises(ValueError, match="levels"):
        mod.ContextImprovementReportComponent(levels=["paragraph"])
    with pytest.raises(ValueError, match="output_connection_string_env_var"):
        mod.ContextImprovementReportComponent(output_table="t")
    with pytest.raises(ValueError, match="ab_experiment_id"):
        mod.ContextImprovementReportComponent(ab_arm_source="hash")
