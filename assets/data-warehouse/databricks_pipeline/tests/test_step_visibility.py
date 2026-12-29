"""step_previews and step_execution: op_per_step: a step hands on its query, against the stand-in Databricks workspace."""
import pickle

import dagster as dg
import pytest

from .test_databricks_pipeline import _c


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
    {"id": "eu", "source": {"kind": "sql", "sql": "SELECT * FROM orders WHERE region = @{pipeline().parameters.a}"}},
    {"id": "us", "source": {"kind": "sql", "sql": "SELECT * FROM orders WHERE region = @{pipeline().parameters.b}"}},
    {"id": "all", "source": {"kind": "sql", "sql": "SELECT * FROM <<eu>> UNION ALL SELECT * FROM <<us>>"}, "depends_on": ["eu", "us"]},
    {"name": "save", "op": "write", "input": "all", "table": "all_out", "asset_key": "all_out", "depends_on": "all"},
    {"name": "saved", "op": "check", "asset_key": "all_out", "condition": "@greater(activity('save').output.tableRowCount, 0)", "depends_on": "save"},
    {"name": "small", "op": "check", "condition": "@less(activity('save').output.tableRowCount, 2)", "depends_on": "save"},
]


@pytest.fixture
def orders(ws):
    ws.db.execute("CREATE TABLE orders AS SELECT * FROM (VALUES (1, 'EU', 10), (2, 'US', 5), (3, 'EU', 0)) t(id, region, amount)")
    ws.db.execute("CREATE TABLE all_out (id INTEGER, region VARCHAR, amount INTEGER)")
    return ws


@both
def test_steps_with_parameters_and_checks(mod, orders, mode):
    """The two queries are made in separate ops: their parameters must not take each other's place."""
    result = run(_c(mod, parameters={"a": "EU", "b": "US"}, steps=STEPS, step_previews=True, step_execution=mode))
    assert sorted(orders.db.execute("SELECT id, region FROM all_out").fetchall()) == [(1, "EU"), (2, "US"), (3, "EU")]
    text = previews(result)
    assert "**eu**: 2 rows" in text and "**us**: 1 row" in text and "**all**: 3 rows" in text
    checks = {(e.asset_key.to_user_string(), e.check_name): e.passed for e in result.get_asset_check_evaluations()}
    saved = ("p", "all_out__saved") if mode == "asset_per_step" else ("all_out", "saved")      # another step writes all_out
    assert checks == {saved: True, ("p", "small"): False}
    if mode == "op_per_step":
        assert ops(result) == {"p.eu", "p.us", "p.all", "p.save", "p.saved", "p.small", "p.result"}
