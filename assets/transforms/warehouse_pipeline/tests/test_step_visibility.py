"""step_previews and step_execution: op_per_step: the data stays in the warehouse, on a real DuckDB file."""
import pickle

import dagster as dg
import pytest
import sqlalchemy as sa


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


@pytest.fixture
def db(tmp_path):
    engine = sa.create_engine(f"duckdb:///{(tmp_path / 'w.db').as_posix()}")
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE orders AS SELECT * FROM (VALUES (1, \'EU\', 10), (2, \'US\', 5), (3, \'EU\', 0)) t("ID", "REGION", "AMOUNT")')
    engine.dispose()
    return str(engine.url)


def query(db, sql):
    engine = sa.create_engine(db)
    try:
        with engine.connect() as conn:
            return [tuple(r) for r in conn.exec_driver_sql(sql).fetchall()]
    finally:
        engine.dispose()


def _c(mod, db, **kw):
    return mod.WarehousePipelineComponent(asset_name="p", dialect="duckdb", database_url=db, **kw)


STEPS = [
    {"id": "paid", "source": {"kind": "table", "table": "orders"}, "operations": [{"op": "filter", "predicate": '"AMOUNT" > 0', "label": "Drop free orders"}]},
    {"id": "totals", "source": {"kind": "ref", "ref": "paid"},
     "operations": [{"op": "group_by", "group_by": ["REGION"], "aggregations": {"TOTAL": {"col": "AMOUNT", "agg": "sum"}}}]},
]


@both
def test_steps_and_a_sink_table(mod, db, mode):
    result = run(_c(mod, db, steps=STEPS, sinks=[{"from": "totals", "table": "out"}], step_previews=True, step_execution=mode))
    assert sorted(query(db, 'SELECT "REGION", "TOTAL" FROM out')) == [("EU", 10), ("US", 5)]
    text = previews(result)
    assert "**paid**: 2 rows" in text and "| source | 3 |" in text and "| Drop free orders | 2 |" in text
    if mode == "op_per_step":
        assert ops(result) == {"p.paid", "p.totals", "p.result"}


def test_an_op_hands_on_its_query_and_not_its_rows(mod, db):
    kept = Pickled()
    c = _c(mod, db, steps=STEPS, sinks=[{"from": "totals", "table": "out"}], step_execution="op_per_step")
    assert dg.materialize(c.build_defs(None).assets, resources={"io_manager": kept}).success
    text = b"".join(kept.kept.values())
    assert b"SELECT" in text and b"DataFrame" not in text


@both
def test_a_dataframe_from_python_reaches_later_steps(mod, db, frames, mode):
    steps = STEPS + [{"name": "names", "op": "call_python", "function": "step_frames:names"},
                     {"id": "named", "source": {"kind": "ref", "ref": "totals"}, "depends_on": ["totals", "names"],
                      "operations": [{"op": "sql", "sql": 'SELECT n."NAME", t."TOTAL" FROM <<totals>> t JOIN <<names>> n ON t."REGION" = n."REGION"'}]},
                     {"name": "save", "op": "write", "input": "named", "table": "named", "depends_on": "named"}]
    result = run(_c(mod, db, steps=steps, step_previews=True, step_execution=mode))
    assert sorted(query(db, 'SELECT "NAME", "TOTAL" FROM named')) == [("Europe", 10), ("States", 5)]
    assert "**names**: 2 rows" in previews(result)
    assert query(db, "SELECT table_name FROM information_schema.tables WHERE table_name LIKE '\\_dagster%' ESCAPE '\\'") == []


@both
def test_an_assert_op_still_stops_the_write(mod, db, mode):
    steps = [{"id": "o", "source": {"kind": "table", "table": "orders"},
              "operations": [{"op": "assert", "checks": [{"id": "has_amount", "predicate": '"AMOUNT" > 0'}]}]}]
    result = run(_c(mod, db, steps=steps, sinks=[{"from": "o", "table": "out"}], step_execution=mode, parameters={"x": 1}), raise_on_error=False)
    assert not result.success and "has_amount" in str([e.message for e in result.all_events] + [str(e.step_failure_data.error) for e in result.all_events if e.event_type_value == "STEP_FAILURE"])
    assert query(db, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'out'") == [(0,)]


def test_every_plain_sink_shows_the_steps_it_uses(mod, db):
    steps = STEPS + [{"id": "other", "source": {"kind": "table", "table": "orders"}, "operations": [{"op": "limit", "n": 1}]}]
    c = _c(mod, db, steps=steps, step_previews=True, sinks=[{"from": "totals", "table": "a", "asset_name": "a"}, {"from": "other", "table": "b", "asset_name": "b"}])
    result = run(c)
    a, b = md(result, "a")["step_previews"], md(result, "b")["step_previews"]
    assert "**paid**" in a and "**totals**" in a and "**other**" not in a
    assert "**other**: 1 rows" in b.replace("1 row,", "1 rows,") and "**totals**" not in b


def test_several_plain_sinks_need_write_steps(mod, db):
    with pytest.raises(ValueError, match="write steps"):
        _c(mod, db, steps=STEPS, sinks=[{"from": "totals", "table": "a", "asset_name": "a"}, {"from": "paid", "table": "b", "asset_name": "b"}],
           step_execution="op_per_step").build_defs(None)
