"""What the forecast, prediction, basket, A/B and attribution steps make of ordinary tables."""
import importlib
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def run(step, table, **settings):
    module = importlib.import_module(f"assets.analytics.{step}.component")
    cls = next(v for v in vars(module).values() if isinstance(v, type) and issubclass(v, dg.Component) and v.__module__ == module.__name__)

    @dg.asset
    def src():
        return table

    made = cls(asset_name="out", upstream_asset_key="src", **settings).build_defs(SimpleNamespace(path=Path("."))).assets
    result = dg.materialize([src, *made])
    return result.output_for_node("out"), result.asset_materializations_for_node("out")[0].metadata


def test_a_short_forecast_goes_on_with_the_same_kind_of_dates():
    pytest.importorskip("statsmodels")
    for start, freq, after in (("2026-01-01", "MS", ["2026-08-01", "2026-09-01"]), ("2026-01-31", "ME", ["2026-08-31", "2026-09-30"]), ("2026-01-05", "7D", ["2026-02-23", "2026-03-02"])):
        days = pd.date_range(start, periods=7, freq=freq).strftime("%Y-%m-%d")
        table = pd.DataFrame({"day": days, "sold": [10, 12, 13, 15, 16, 18, 20]}).sample(frac=1, random_state=1)
        out, _ = run("ts_forecast", table, date_column="day", value_column="sold", forecast_periods=2, model_id="ets", output_mode="forecast_only")
        assert out["day"].tolist() == after
        assert 20 < out["sold"].iloc[0] < 24
    with pytest.raises(ValueError, match="at least 4 rows"):
        run("ts_forecast", table.head(3), date_column="day", value_column="sold")


def test_only_rows_with_an_answer_are_learned_from_and_every_row_gets_a_prediction(tmp_path):
    pytest.importorskip("flaml")
    table = pd.DataFrame({"size": range(40, 140), "area": ["North", "South"] * 50})
    table["price"] = (table["size"] * 10.0).where(table.index < 90)
    settings = {"target_column": "price", "task_type": "regression", "state_path": str(tmp_path / "s.json"), "time_budget_seconds": 3}
    out, about = run("automl_asset", table, **settings)
    assert len(out) == 100 and out["predicted"].notna().all()
    assert out["area"].tolist() == table["area"].tolist()
    assert about["rows_with_an_answer"].value == 90
    with pytest.raises(ValueError, match="at least 10"):
        run("automl_asset", table.assign(price=None), **settings)


def test_what_is_bought_together():
    pytest.importorskip("mlxtend")
    baskets = [["Tea", "Honey"], ["Tea", "Honey"], ["Tea", "Mug"], ["Mug"]] * 5
    table = pd.DataFrame([(n, item) for n, b in enumerate(baskets) for item in b], columns=["order", "item"])
    out, _ = run("market_basket_rules", table, basket_column="order", item_column="item", metric="lift", min_confidence=0.6)
    assert {tuple(r) for r in out[["antecedents", "consequents"]].to_numpy()} == {("Honey", "Tea"), ("Tea", "Honey")}
    none, _ = run("market_basket_rules", table, basket_column="order", item_column="item", min_support=0.99)
    assert len(none) == 0 and "confidence" in none


def test_an_ab_test_without_an_experiment_column_and_with_words_for_yes_and_no():
    people = [("A", "yes")] * 100 + [("A", "no")] * 900 + [("B", "yes")] * 60 + [("B", None)] * 940
    table = pd.DataFrame(people, columns=["variant", "bought"])
    table["user_id"] = range(len(table))
    out, _ = run("ab_test_analysis", table, converted_field="bought")
    row = out.iloc[0]
    assert (row["control_conversions"], row["treatment_conversions"], row["winner"]) == (100, 60, "A")
    assert row["p_value"] == pytest.approx(0.001, abs=0.0005)


def test_a_customer_without_a_conversion_date_did_not_convert():
    table = pd.DataFrame({
        "customer_id": [1, 1, 1, 2, 2], "date": ["2026-01-01", "2026-01-03", "2026-01-09", "2026-01-01", "2026-01-02"],
        "channel": ["Ads", "Email", "Ads", "Search", "Search"], "won": ["2026-01-05"] * 3 + [None] * 2, "value": [50.0] * 3 + [None] * 2,
    })
    out, _ = run("multi_touch_attribution", table, conversion_date_field="won", attribution_model="linear")
    assert out.groupby("channel")["attributed_value"].sum().to_dict() == {"Ads": 25.0, "Email": 25.0}
