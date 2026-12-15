"""persist_only and write_disposition on GcsIngestionComponent (same fields and behaviour as
s3_ingestion/sftp_ingestion).

Same approach as test_gcs_ingestion.py: only the GCS layer is faked; loads go through REAL dlt into
a real local DuckDB. pipeline.run() is wrapped (not replaced) to record the write_disposition it
was handed.
"""
from datetime import datetime, timezone

import pandas as pd
import pytest

from .test_gcs_ingestion import (  # noqa: F401  (the autouse fixture must be importable here too)
    _FakeBlob,
    _FakeGcsClient,
    _build,
    _dlt_data_dir,
    _materialize_one,
    mod,
)

CSV = b"id,amount\n1,10\n2,20\n3,30\n"


def _client(**files):
    return _FakeGcsClient(blobs=[_FakeBlob(n, datetime.now(timezone.utc), content=c) for n, c in files.items()])


def _handled_outputs(result):
    return [e for e in result.all_events if e.event_type_value == "HANDLED_OUTPUT"]


def _table_ids():
    import dlt

    pipeline = dlt.pipeline(pipeline_name="gcs_orders_pipeline", destination="duckdb", dataset_name="gcs_orders")
    with pipeline.sql_client() as client:
        with client.execute_query("SELECT id FROM gcs_orders.orders ORDER BY id") as cur:
            return [r[0] for r in cur.fetchall()]


@pytest.fixture()
def dispositions(monkeypatch):
    """Records the write_disposition of every pipeline.run() call; the real run still happens."""
    import dlt

    seen = []
    real_pipeline = dlt.pipeline

    def _pipeline(*args, **kwargs):
        pipe = real_pipeline(*args, **kwargs)
        real_run = pipe.run

        def _run(data, **kw):
            seen.append(kw.get("write_disposition"))
            return real_run(data, **kw)

        pipe.run = _run
        return pipe

    monkeypatch.setattr(dlt, "pipeline", _pipeline)
    return seen


# --- persist_only -------------------------------------------------------------------------

def test_persist_only_defaults_to_true(mod):
    assert _build(mod).persist_only is True


def test_persist_only_default_returns_a_materialize_result_and_no_dataframe(mod):
    result = _materialize_one(_build(mod), _client(**{"orders.csv": CSV}), "partner-bucket", "orders.csv")
    assert result.success
    assert result.asset_materializations_for_node("gcs_orders")
    assert _handled_outputs(result) == []


def test_persist_only_false_returns_this_runs_rows_as_a_dataframe(mod):
    result = _materialize_one(_build(mod, persist_only=False), _client(**{"orders.csv": CSV}), "partner-bucket", "orders.csv")
    assert result.success
    df = result.output_for_node("gcs_orders")
    assert isinstance(df, pd.DataFrame)
    assert sorted(df["id"].tolist()) == [1, 2, 3]
    assert set(df["_source_file"]) == {"gs://partner-bucket/orders.csv"}


def test_persist_only_false_returns_only_the_objects_loaded_this_run(mod):
    component = _build(mod, persist_only=False, dedup_mode="none")
    client = _client(**{"a.csv": b"id,amount\n1,10\n", "b.csv": b"id,amount\n2,20\n3,30\n"})
    assert _materialize_one(component, client, "partner-bucket", "a.csv").success
    result = _materialize_one(component, client, "partner-bucket", "b.csv")
    assert result.success
    assert sorted(result.output_for_node("gcs_orders")["id"].tolist()) == [2, 3]
    assert _table_ids() == [1, 2, 3]


# --- write_disposition --------------------------------------------------------------------

def test_write_disposition_defaults_to_none(mod):
    assert _build(mod).write_disposition is None


def test_write_disposition_rejects_unknown_value(mod):
    with pytest.raises(Exception):
        _build(mod, write_disposition="upsert")


@pytest.mark.parametrize("chunk_size", [None, 1])
def test_write_disposition_unset_passes_append(mod, dispositions, chunk_size):
    result = _materialize_one(_build(mod, chunk_size=chunk_size), _client(**{"orders.csv": CSV}), "partner-bucket", "orders.csv")
    assert result.success
    assert dispositions and all(d == "append" for d in dispositions)


def test_write_disposition_set_reaches_pipeline_run(mod, dispositions):
    result = _materialize_one(_build(mod, write_disposition="replace"), _client(**{"orders.csv": CSV}), "partner-bucket", "orders.csv")
    assert result.success
    assert dispositions == ["replace"]


def test_write_disposition_replace_replaces_the_table_per_object(mod):
    component = _build(mod, write_disposition="replace", dedup_mode="none")
    client = _client(**{"a.csv": b"id,amount\n9,90\n", "orders.csv": CSV})
    assert _materialize_one(component, client, "partner-bucket", "a.csv").success
    assert _materialize_one(component, client, "partner-bucket", "orders.csv").success
    assert _table_ids() == [1, 2, 3]


def test_write_disposition_replace_appends_later_chunks_of_one_object(mod, dispositions):
    component = _build(mod, write_disposition="replace", chunk_size=1, dedup_mode="none")
    client = _client(**{"a.csv": b"id,amount\n9,90\n", "orders.csv": CSV})
    assert _materialize_one(component, client, "partner-bucket", "a.csv").success
    dispositions.clear()
    assert _materialize_one(component, client, "partner-bucket", "orders.csv").success
    assert dispositions == ["replace", "append", "append"]
    assert _table_ids() == [1, 2, 3]
