"""step_previews and step_execution: op_per_step: the data stays in Spark, on a real local SparkSession."""
import os
import pathlib
import pickle
import tempfile

import dagster as dg
import pytest


class Pickled(dg.IOManager):
    """Keeps what goes between the ops as bytes, as a run on several processes does, and lets a test read it."""
    def __init__(self):
        self.kept = {}

    def handle_output(self, context, obj):
        self.kept[tuple(context.get_identifier())] = pickle.dumps(obj)

    def load_input(self, context):
        return pickle.loads(self.kept[tuple(context.upstream_output.get_identifier())])


def run(c, raise_on_error=True, **kw):
    return dg.materialize(c.build_defs(None).assets, resources={"io_manager": Pickled()}, raise_on_error=raise_on_error, **kw)


def md(result, key="p"):
    m = next(e.materialization for e in result.get_asset_materialization_events() if e.materialization.asset_key.to_user_string() == key)
    return {k.split("/", 1)[-1]: getattr(v, "value", v) for k, v in m.metadata.items()}


def previews(result):
    """The previews on the pipeline's asset, or with asset_per_step the one on every step's asset."""
    kept = [e.materialization.metadata for e in result.get_asset_materialization_events()]
    return "\n".join(m[k].value for m in kept for k in m if k.split("/")[-1] in ("step_previews", "step_preview"))


def ops(result):
    return {e.step_key for e in result.all_events if e.event_type_value == "STEP_SUCCESS"}


@pytest.fixture
def frames(tmp_path, monkeypatch):
    (tmp_path / "step_frames.py").write_text("import pandas as pd\ndef names():\n    return pd.DataFrame({'REGION': ['EU', 'US'], 'NAME': ['Europe', 'States']})\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))


both = pytest.mark.parametrize("mode", ["single_op", "op_per_step", "asset_per_step"])

pytestmark = pytest.mark.usefixtures("spark")
SOURCE = {"kind": "csv", "path": (pathlib.Path(tempfile.gettempdir()) / f"step_visibility_{os.getpid()}.csv").as_posix()}


@pytest.fixture
def orders():
    path = pathlib.Path(SOURCE["path"])
    path.write_text("ID,REGION,AMOUNT\n1,EU,10\n2,US,5\n3,EU,0\n", encoding="utf-8")
    yield
    path.unlink()


def _c(mod, **kw):
    return mod.PySparkPipelineComponent(asset_name="p", **kw)


STEPS = [
    {"id": "paid", "source": SOURCE, "operations": [{"op": "sort", "by": "AMOUNT", "descending": True}, {"op": "limit", "n": 2, "label": "Two largest orders"}]},
    {"id": "totals", "source": {"kind": "ref", "ref": "paid"},
     "operations": [{"op": "group_by", "group_by": ["REGION"], "aggregations": {"TOTAL": {"col": "AMOUNT", "agg": "sum"}}}]},
]
SINK = [{"from": "totals", "kind": "none"}]


def rows(result):
    return result.asset_value("p")


@pytest.mark.parametrize("extra", [{}, {"parameters": {"x": 1}}], ids=["plain", "pipeline"])
def test_previews_show_every_operation(mod, orders, extra):
    result = run(_c(mod, steps=STEPS, sinks=SINK, step_previews=True, step_preview_rows=1, **extra))
    text = previews(result)
    assert "**paid**: 2 rows" in text and "| source | 3 |" in text and "| Two largest orders | 2 |" in text and "**totals**" in text


def test_op_per_step_gives_the_same_asset(mod, orders):
    result = run(_c(mod, steps=STEPS, sinks=SINK, step_previews=True, step_execution="op_per_step"))
    assert ops(result) == {"p.paid", "p.totals", "p.result"}
    df = rows(result)
    assert sorted(zip(df["REGION"], df["TOTAL"])) == [("EU", 10), ("US", 5)]
    assert "**paid**: 2 rows" in previews(result) and md(result)["steps_succeeded"] == 2


def test_an_op_hands_on_how_its_data_is_made(mod, orders):
    kept = Pickled()
    c = _c(mod, steps=STEPS, sinks=[], step_execution="op_per_step", parameters={"x": 1})
    assert dg.materialize(c.build_defs(None).assets, resources={"io_manager": kept}).success
    text = b"".join(kept.kept.values())
    assert b"Two largest" not in text and b"descending" in text and b"DataFrame" not in text


@both
def test_a_dataframe_from_python_reaches_later_steps(mod, orders, frames, mode):
    steps = STEPS + [{"name": "names", "op": "call_python", "function": "step_frames:names"},
                     {"id": "named", "source": {"kind": "ref", "ref": "totals"}, "depends_on": ["totals", "names"],
                      "operations": [{"op": "join", "right": {"ref": "names"}, "on_columns": ["REGION"], "how": "inner"}]}]
    df = rows(run(_c(mod, steps=steps, sinks=[{"from": "named", "kind": "none"}], step_execution=mode)))
    assert sorted(zip(df["NAME"], df["TOTAL"])) == [("Europe", 10), ("States", 5)]


def test_previews_are_kept_when_a_later_step_fails(mod, orders):
    result = run(_c(mod, steps=STEPS + [{"name": "bad", "op": "fail", "message": "stop"}], step_previews=True), raise_on_error=False)
    data = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE").step_failure_data.user_failure_data
    assert "**totals**" in next(v for k, v in data.metadata.items() if k.endswith("/step_previews")).value


def test_the_flat_form_is_refused(mod, orders):
    with pytest.raises(ValueError, match="op_per_step uses steps:"):
        _c(mod, source=SOURCE, sink={"kind": "none"}, step_execution="op_per_step").build_defs(None)


def test_a_random_sample_is_the_same_in_every_op(mod):
    steps = [{"id": "s", "source": {"kind": "sql", "sql": "SELECT id FROM range(10000)"}, "operations": [{"op": "sample", "n": 20}]},
             {"id": "a", "source": {"kind": "ref", "ref": "s"}, "operations": []},
             {"id": "b", "source": {"kind": "ref", "ref": "s"}, "operations": []},
             {"name": "la", "op": "lookup", "input": "a", "first_row_only": False, "depends_on": "a"},
             {"name": "lb", "op": "lookup", "input": "b", "first_row_only": False, "depends_on": "b"}]
    result = run(_c(mod, steps=steps, step_execution="op_per_step", outputs={"a": "@activity('la').output.value", "b": "@activity('lb').output.value"}))
    out = md(result)["outputs"]
    assert len(out["a"]) == 20 and sorted(r["id"] for r in out["a"]) == sorted(r["id"] for r in out["b"])


def test_checks_and_saved_variables(mod, tmp_path):
    steps = [{"name": "n", "op": "lookup", "query": "SELECT 3 AS n"},
             {"name": "enough", "op": "check", "depends_on": "n", "condition": "@greater(activity('n').output.firstRow.n, 1)"},
             {"name": "too_many", "op": "check", "depends_on": "n", "condition": "@greater(activity('n').output.firstRow.n, 5)"}]
    result = run(_c(mod, steps=steps, step_execution="op_per_step"))
    assert {e.check_name: e.passed for e in result.get_asset_check_evaluations()} == {"enough": True, "too_many": False}
