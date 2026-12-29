"""step_previews and step_execution: op_per_step: a step hands on its query, against the stand-in Snowflake connection."""
import pickle

import dagster as dg
import pytest

from .test_snowflake_pipeline import _c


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

STEPS = [
    {"id": "paid", "source": {"kind": "sql", "sql": "SELECT * FROM orders WHERE amount > 0"}},
    {"id": "totals", "source": {"kind": "sql", "sql": "SELECT region AS REGION, sum(amount) AS TOTAL FROM <<paid>> GROUP BY region"}, "depends_on": "paid"},
    {"name": "save", "op": "write", "input": "totals", "table": "totals_out", "asset_key": "totals_out", "depends_on": "totals"},
]


@pytest.fixture
def orders(fake):
    fake.db.execute("CREATE TABLE orders AS SELECT * FROM (VALUES (1, 'EU', 10), (2, 'US', 5), (3, 'EU', 0)) t(id, region, amount)")
    return fake.db


@both
def test_steps_and_previews(mod, orders, mode):
    result = run(_c(mod, steps=STEPS, step_previews=True, step_execution=mode))
    assert sorted(orders.execute("SELECT * FROM totals_out").fetchall()) == [("EU", 10), ("US", 5)]
    text = previews(result)
    assert "**paid**: 2 rows, 3 columns" in text and "**totals**: 2 rows, 2 columns" in text
    assert md(result, "totals_out")
    if mode == "op_per_step":
        assert ops(result) == {"p.paid", "p.totals", "p.save", "p.result"}


@both
def test_a_dataframe_from_python_reaches_later_steps(mod, orders, frames, mode):
    steps = STEPS[:2] + [{"name": "names", "op": "call_python", "function": "step_frames:names"},
                         {"id": "named", "source": {"kind": "sql", "sql": "SELECT NAME, TOTAL FROM <<totals>> JOIN <<names>> USING (REGION)"}, "depends_on": ["totals", "names"]},
                         {"name": "save", "op": "write", "input": "named", "table": "named_out", "depends_on": "named"}]
    run(_c(mod, steps=steps, step_execution=mode))
    assert sorted(orders.execute("SELECT * FROM named_out").fetchall()) == [("Europe", 10), ("States", 5)]
