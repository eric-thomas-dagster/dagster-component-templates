"""method='vader' on the sentiment analyzer: the VADER compound score and its standard
thresholds (Alteryx Intelligence Suite's Sentiment Analysis is VADER-based)."""
import inspect

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

pytest.importorskip("vaderSentiment")


def test_vader_scores_and_labels():
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

    mod = load_component_module()
    cls = next(c for c in vars(mod).values() if inspect.isclass(c) and issubclass(c, dg.Component)
               and c is not dg.Component and c.__module__ == mod.__name__)
    comp = cls(asset_name="out_asset", upstream_asset_key="src", method="vader", input_column="text")
    texts = ["I love this, it is great!", "This is terrible and I hate it.", "The box is brown.", None]

    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"text": texts})

    res = dg.materialize([src, comp.build_defs(None).assets[0]], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    out = res.output_for_node("out_asset")
    assert out["sentiment_label"].tolist() == ["positive", "negative", "neutral", "neutral"]
    vader = SentimentIntensityAnalyzer()
    assert out["sentiment_score"].iloc[0] == pytest.approx(vader.polarity_scores(texts[0])["compound"])
    assert out["sentiment_score"].iloc[3] == 0.0
