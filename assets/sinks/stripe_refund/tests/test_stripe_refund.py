"""Stripe refund sink through real Dagster materializations; the `stripe` SDK is replaced by an in-memory fake."""
import dagster as dg
import pandas as pd
import pytest


def run(mod, df, **attrs):
    @dg.asset(name="approved_refunds")
    def approved_refunds():
        return df

    attrs.setdefault("charge_id_column", "charge_id")
    c = mod.StripeRefundComponent(asset_name="stripe_refunds", upstream_asset_key="approved_refunds", **attrs)
    return dg.materialize([approved_refunds, *c.build_defs(None).assets], raise_on_error=False)


def out(result):
    return result.output_for_node("stripe_refunds")


def meta(result):
    mats = result.asset_materializations_for_node("stripe_refunds")
    return {k: v.value for k, v in mats[0].metadata.items()}


def charges(fake, *specs):
    for cid, amount, refunded in specs:
        fake.charges[cid] = {"id": cid, "amount": amount, "refunded": refunded, "payment_intent": f"pi_{cid[3:]}"}


def test_refunds_created_with_derived_idempotency_key(mod, fake_stripe):
    charges(fake_stripe, ("ch_a", 1000, False), ("ch_b", 2000, False))
    df = pd.DataFrame({"charge_id": ["ch_a", "ch_b"], "ticket": ["T-1", "T-2"]})
    result = run(mod, df, metadata_columns=["ticket"])
    assert result.success
    creates = fake_stripe.creates()
    assert [c["charge"] for c in creates] == ["ch_a", "ch_b"]
    assert creates[0]["idempotency_key"] == mod.derive_idempotency_key("ch_a", None)
    assert creates[0]["api_key"] == "sk_test_fake"
    assert creates[0]["metadata"] == {"ticket": "T-1", "dagster_idempotency_key": creates[0]["idempotency_key"]}
    assert "amount" not in creates[0]  # blank amount = full refund
    o = out(result)
    assert o["status"].tolist() == ["refunded", "refunded"]
    assert o["refund_id"].tolist() == ["re_1", "re_2"]
    assert o["amount"].tolist() == [1000, 2000]
    assert o["idempotency_key"].tolist() == [c["idempotency_key"] for c in creates]
    m = meta(result)
    assert (m["refunded"], m["skipped"], m["errors"], m["amount_refunded"]) == (2, 0, 0, 3000)


def test_idempotency_key_column_is_used(mod, fake_stripe):
    charges(fake_stripe, ("ch_a", 1000, False))
    df = pd.DataFrame({"charge_id": ["ch_a"], "key": ["refund-req-42"]})
    result = run(mod, df, idempotency_key_column="key")
    assert result.success
    assert fake_stripe.creates()[0]["idempotency_key"] == "refund-req-42"


def test_derived_key_depends_on_charge_and_amount(mod):
    k = mod.derive_idempotency_key
    assert k("ch_a", 500) == k("ch_a", 500)
    assert len({k("ch_a", 500), k("ch_a", 600), k("ch_b", 500), k("ch_a", None)}) == 4


def test_partial_amounts_passed_through(mod, fake_stripe):
    charges(fake_stripe, ("ch_a", 1000, False), ("ch_b", 2000, False), ("ch_c", 3000, False))
    df = pd.DataFrame({"charge_id": ["ch_a", "ch_b", "ch_c"], "cents": [250, None, 1999.0],
                       "why": ["requested_by_customer", None, "duplicate"]})
    result = run(mod, df, amount_column="cents", reason_column="why")
    assert result.success
    creates = fake_stripe.creates()
    assert [c.get("amount") for c in creates] == [250, None, 1999]
    assert [c.get("reason") for c in creates] == ["requested_by_customer", None, "duplicate"]
    assert all(isinstance(c["amount"], int) for c in creates if "amount" in c)
    assert out(result)["amount"].tolist() == [250, 2000, 1999]


def test_already_refunded_charge_is_skipped(mod, fake_stripe):
    charges(fake_stripe, ("ch_done", 1000, True), ("ch_new", 500, False))
    result = run(mod, pd.DataFrame({"charge_id": ["ch_done", "ch_new"]}))
    assert result.success
    assert [c["charge"] for c in fake_stripe.creates()] == ["ch_new"]
    assert out(result)["status"].tolist() == ["skipped_already_refunded", "refunded"]
    m = meta(result)
    assert (m["refunded"], m["skipped"], m["errors"]) == (1, 1, 0)


def test_rerun_skips_rows_whose_refund_already_exists(mod, fake_stripe):
    """A partial refund leaves the charge refundable, so the skip comes from the refund's idempotency-key metadata."""
    charges(fake_stripe, ("ch_a", 1000, False))
    df = pd.DataFrame({"charge_id": ["ch_a"], "cents": [300]})
    assert run(mod, df, amount_column="cents").success
    result = run(mod, df, amount_column="cents")
    assert result.success
    assert len(fake_stripe.creates()) == 1
    o = out(result)
    assert o["status"].tolist() == ["skipped_already_refunded"]
    assert o["refund_id"].tolist() == ["re_1"]


def test_skip_check_can_be_turned_off(mod, fake_stripe):
    charges(fake_stripe, ("ch_a", 1000, True))
    result = run(mod, pd.DataFrame({"charge_id": ["ch_a"]}), skip_already_refunded=False)
    assert result.success
    assert [name for name, _, _ in fake_stripe.calls] == ["Refund.create"]


def test_duplicate_rows_in_one_run_refund_once(mod, fake_stripe):
    charges(fake_stripe, ("ch_a", 1000, False))
    result = run(mod, pd.DataFrame({"charge_id": ["ch_a", "ch_a"], "cents": [100, 100]}), amount_column="cents",
                 skip_already_refunded=False)
    assert result.success
    assert len(fake_stripe.creates()) == 1
    assert out(result)["status"].tolist() == ["refunded", "skipped_already_refunded"]


def test_dry_run_makes_no_calls(mod, fake_stripe, monkeypatch):
    monkeypatch.delenv("STRIPE_API_KEY")  # no key needed either
    charges(fake_stripe, ("ch_a", 1000, False))
    result = run(mod, pd.DataFrame({"charge_id": ["ch_a", "ch_b"], "cents": [100, None]}), amount_column="cents",
                 dry_run=True)
    assert result.success
    assert fake_stripe.calls == []
    o = out(result)
    assert o["status"].tolist() == ["dry_run", "dry_run"]
    assert o["refund_id"].isna().all()
    assert o["idempotency_key"][0] == mod.derive_idempotency_key("ch_a", 100)
    assert meta(result)["dry_run"] is True


def test_error_row_recorded_and_rest_processed(mod, fake_stripe):
    charges(fake_stripe, ("ch_a", 1000, False), ("ch_bad", 1000, False), ("ch_c", 1000, False))
    fake_stripe.fail_for["ch_bad"] = "Charge ch_bad has already been refunded."
    df = pd.DataFrame({"charge_id": ["ch_a", "ch_bad", "ch_c", None], "cents": [100, 100, -5, 100]})
    result = run(mod, df, amount_column="cents", fail_on_error=False)
    assert result.success
    o = out(result)
    assert o["status"].tolist() == ["refunded", "error", "error", "error"]
    assert "already been refunded" in o["error"][1]
    assert "positive integer" in o["error"][2]
    assert "blank" in o["error"][3]
    assert o["error"][0] is None or pd.isna(o["error"][0])
    m = meta(result)
    assert (m["refunded"], m["skipped"], m["errors"]) == (1, 0, 3)


def test_fail_on_error_fails_the_run_after_trying_every_row(mod, fake_stripe):
    charges(fake_stripe, ("ch_bad", 1000, False), ("ch_ok", 1000, False))
    fake_stripe.fail_for["ch_bad"] = "card_declined"
    result = run(mod, pd.DataFrame({"charge_id": ["ch_bad", "ch_ok"]}))
    assert not result.success
    assert [c["charge"] for c in fake_stripe.creates()] == ["ch_bad", "ch_ok"]


def test_invalid_reason_is_an_error_row(mod, fake_stripe):
    charges(fake_stripe, ("ch_a", 1000, False))
    result = run(mod, pd.DataFrame({"charge_id": ["ch_a"], "why": ["changed_mind"]}), reason_column="why",
                 fail_on_error=False)
    assert result.success and fake_stripe.creates() == []
    assert "reason must be one of" in out(result)["error"][0]


def test_payment_intent_mode(mod, fake_stripe):
    charges(fake_stripe, ("ch_a", 1000, False), ("ch_b", 700, True))
    df = pd.DataFrame({"pi": ["pi_a", "pi_b"]})
    result = run(mod, df, charge_id_column=None, payment_intent_id_column="pi")
    assert result.success
    creates = fake_stripe.creates()
    assert [c["payment_intent"] for c in creates] == ["pi_a"]
    assert "charge" not in creates[0]
    assert creates[0]["idempotency_key"] == mod.derive_idempotency_key("pi_a", None)
    o = out(result)
    assert o["status"].tolist() == ["refunded", "skipped_already_refunded"]
    assert o["charge_id"].tolist() == ["ch_a", "ch_b"]
    assert o["payment_intent_id"].tolist() == ["pi_a", "pi_b"]


def test_missing_api_key_fails(mod, fake_stripe, monkeypatch):
    monkeypatch.delenv("STRIPE_API_KEY")
    charges(fake_stripe, ("ch_a", 1000, False))
    result = run(mod, pd.DataFrame({"charge_id": ["ch_a"]}))
    assert not result.success and fake_stripe.calls == []


def test_missing_column_fails(mod, fake_stripe):
    result = run(mod, pd.DataFrame({"other": ["ch_a"]}))
    assert not result.success and fake_stripe.calls == []


@pytest.mark.parametrize("cols", [{}, {"charge_id_column": "c", "payment_intent_id_column": "p"}])
def test_exactly_one_id_column(mod, cols):
    with pytest.raises(Exception, match="exactly one"):
        mod.StripeRefundComponent(asset_name="a", upstream_asset_key="u", **cols)


def test_yaml_shapes_and_catalog_fields(mod):
    c = mod.StripeRefundComponent(asset_name="a", upstream_asset_key=["u"], charge_id_column="c",
                                  metadata_columns="ticket, agent", kinds="finance", tags=["team=billing"],
                                  owners="team:billing")
    assert c.metadata_columns == ["ticket", "agent"]
    spec = next(iter(c.build_defs(None).assets)).specs_by_key[dg.AssetKey("a")]
    assert {"stripe", "finance"} <= set(spec.kinds)
    assert spec.tags["team"] == "billing" and spec.group_name == "stripe"
