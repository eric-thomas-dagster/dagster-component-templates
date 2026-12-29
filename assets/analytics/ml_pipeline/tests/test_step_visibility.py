"""step_previews in ml_pipeline: rows for datasets, a line with its numbers for a model."""
from .test_pipeline_mode import GATED, _c, md, mod, run  # noqa: F401 - mod is a fixture

CLASSIC = [{k: v for k, v in s.items()} for s in GATED[:4]]


def test_pipeline_mode(mod, tmp_path):  # noqa: F811
    c = _c(mod, parameters={"min_accuracy": 0.0, "out": str(tmp_path / "o.csv")}, variables={"verdict": ""}, steps=GATED, step_previews=True)
    text = md(run(c))["step_previews"]
    assert "**preds**: 120 rows" in text and "DecisionTreeClassifier" in text


def test_every_asset_shows_its_own_steps(mod):  # noqa: F811
    result = run(_c(mod, steps=CLASSIC, outputs={"assets": ["split", "preds"]}, step_previews=True))
    shown = {}
    for e in result.get_asset_materialization_events():
        m = e.materialization
        shown[m.asset_key.to_user_string()] = m.metadata.get("ml/step_previews")
    texts = {k: v.value for k, v in shown.items() if v}
    assert texts
    split = next(v for k, v in texts.items() if "split" in k)
    preds = next(v for k, v in texts.items() if "preds" in k)
    assert "**split**" in split and "**preds**" not in split
    assert "**preds**: 120 rows" in preds and "DecisionTreeClassifier" in preds


def test_off_by_default(mod):  # noqa: F811
    result = run(_c(mod, steps=CLASSIC, outputs={"assets": ["split", "preds"]}))
    assert not any("ml/step_previews" in e.materialization.metadata for e in result.get_asset_materialization_events())
