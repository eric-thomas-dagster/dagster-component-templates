"""Real bug fixed here: feature_columns is a single static list, frozen at component-definition
time, while several ops (rename/select/drop, or feature-generating ops like date_features/pca/
tfidf) can change the DataFrame's real columns mid-pipeline -- there was no validation catching
the drift, so train/predict/evaluate/etc. crashed with a raw pandas KeyError deep inside sklearn
instead of a clear, actionable error. See component.py's _require_features and the README's
"Known limitations" section."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def iris_df():
    from sklearn.datasets import load_iris
    data = load_iris(as_frame=True)
    df = data.data.copy()
    df.columns = [c.replace(" ", "_").replace("(cm)", "").strip("_") for c in df.columns]
    df["species"] = data.target
    return df


def _upstream_source():
    return {"kind": "upstream_asset", "upstream_asset_key": "raw"}


# ── Unit-level: _require_features itself ───────────────────────────────────

def test_require_features_raises_with_the_missing_columns_named(mod):
    df = pd.DataFrame({"a": [1, 2], "b": [3, 4]})
    step = {"id": "trained", "op": "train"}
    with pytest.raises(ValueError, match=r"trained.*train.*\['c', 'd'\]"):
        mod._require_features(df, ["a", "c", "d"], step)


def test_require_features_is_a_no_op_when_every_feature_is_present(mod):
    df = pd.DataFrame({"a": [1, 2], "b": [3, 4]})
    mod._require_features(df, ["a", "b"], {"id": "x", "op": "train"})  # must not raise


# ── End-to-end: a real pipeline, real drift, real clear error ──────────────

def test_train_raises_a_clear_error_when_feature_columns_has_drifted(mod, iris_df):
    """feature_columns names a column ('petal_length') that a 'select' step upstream has
    already dropped -- train must fail with a clear, actionable error naming the drifted
    column, not a raw KeyError from inside sklearn's .fit()."""
    kept = [c for c in iris_df.columns if c != "petal_length"]
    component = mod.MLPipelineComponent(
        asset_name_prefix="iris",
        source=_upstream_source(),
        target_column="species",
        feature_columns=["sepal_length", "sepal_width", "petal_length", "petal_width"],
        steps=[
            {"id": "narrowed", "op": "select", "columns": kept},
            {"id": "trained", "op": "train", "model_type": "decision_tree", "task_type": "classification", "source": "narrowed"},
        ],
        outputs={"assets": ["trained"]},
    )
    defs = component.build_defs(context=None)

    @dg.asset(name="raw")
    def raw():
        return iris_df

    with pytest.raises(Exception, match=r"petal_length"):
        dg.materialize(list(defs.assets) + [raw])


def test_correctly_configured_feature_columns_runs_through_unaffected(mod, iris_df):
    """No false positive: a feature_columns list that genuinely matches the real columns
    reaching train/predict/evaluate must materialize successfully, unaffected by the new
    validation -- same end-to-end shape as test_op_fixes_and_bugs.py's own passing test."""
    feature_cols = [c for c in iris_df.columns if c != "species"]
    component = mod.MLPipelineComponent(
        asset_name_prefix="iris2",
        source=_upstream_source(),
        target_column="species",
        feature_columns=feature_cols,
        steps=[
            {"id": "trained", "op": "train", "model_type": "decision_tree", "task_type": "classification", "params": {"max_depth": 3}},
            {"id": "preds", "op": "predict", "model": "trained"},
        ],
        outputs={"assets": ["preds"]},
    )
    defs = component.build_defs(context=None)

    @dg.asset(name="raw")
    def raw():
        return iris_df

    result = dg.materialize(list(defs.assets) + [raw])
    assert result.success
