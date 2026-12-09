"""Committed tests for S3ToDatabaseAssetComponent, covering the
backfill_policy='single_run' support added alongside the rest of the
repo's backfill_policy rollout (see assets/ai/synthetic_data_generator and
the 31 ingestion "Tier B" components fixed earlier).

Unlike those dlt-based connectors, this component writes directly to SQL
via df.to_sql() and returns a bare MaterializeResult with no IO-managed
value -- so a single_run backfill here has no multi-partition-output IO
manager constraint to work around; the real risk was purely in the
asset's OWN partition-key handling (it read exactly one S3 key per call,
templated from a single context.partition_key, which doesn't exist for a
multi-partition single_run backfill).

Mocks ONLY boto3.s3 (a fake client exposing .get_object(Bucket, Key), the
one method this component actually calls) and uses a real temp-file
SQLite database for the write side -- every other behavior (partition
date/key templating, CSV parsing, concatenation across a backfill range,
real SQL write) is exercised for real through dg.materialize().
"""
import tempfile
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def db_path(tmp_path):
    return tmp_path / "test.db"


class _FakePaginator:
    def __init__(self, client):
        self.client = client

    def paginate(self, Bucket, Prefix):
        matched = [k for k in self.client.files if k.startswith(Prefix)]
        yield {"Contents": [{"Key": k} for k in matched]}


class FakeS3Client:
    """Maps an S3 key to canned CSV bytes; records every get_object call."""

    def __init__(self, files: dict):
        self.files = files
        self.get_object_calls = []

    def get_object(self, Bucket, Key):
        self.get_object_calls.append({"Bucket": Bucket, "Key": Key})
        if Key not in self.files:
            raise KeyError(f"no such fake S3 key: {Key}")
        return {"Body": BytesIO(self.files[Key].encode())}

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return _FakePaginator(self)


def _make_component(mod, db_path, **overrides):
    kwargs = dict(
        asset_name="s3_orders",
        database_url=f"sqlite:///{db_path}",
        table_name="orders",
        if_exists="append",
    )
    kwargs.update(overrides)
    return mod.S3ToDatabaseAssetComponent(**kwargs)


def _materialize(component, fake_s3, bucket, key, partition_key=None, tags=None):
    asset_def = component.build_defs(context=None).assets[0]
    with patch("boto3.client", return_value=fake_s3):
        return dg.materialize(
            [asset_def],
            run_config={"ops": {component.asset_name: {"config": {"s3_bucket": bucket, "s3_key": key}}}},
            partition_key=partition_key,
            tags=tags or {},
        )


def _materialize_static(component, fake_s3):
    """No run_config at all -- exercises the static s3_bucket/s3_key fallback
    (and wildcard mode, which has no run_config path)."""
    asset_def = component.build_defs(context=None).assets[0]
    with patch("boto3.client", return_value=fake_s3):
        return dg.materialize([asset_def])


class FakeRedshiftConnection:
    """Records every executed SQL statement's text; pg_last_copy_count() returns a
    canned, per-call row count (one value per COPY, consumed in order) so a test can
    assert the real row-count metadata without a real Redshift connection."""

    def __init__(self, copy_counts):
        self.executed = []
        self._copy_counts = list(copy_counts)

    def execute(self, clause):
        sql = str(clause)
        self.executed.append(sql)
        if "pg_last_copy_count" in sql:
            return _Scalar(self._copy_counts.pop(0) if self._copy_counts else 0)
        return _Scalar(None)


class _Scalar:
    def __init__(self, value):
        self._value = value

    def scalar(self):
        return self._value


class FakeRedshiftEngine:
    def __init__(self, copy_counts=()):
        self.conn = FakeRedshiftConnection(copy_counts)

    def begin(self):
        return _NullContext(self.conn)


class _NullContext:
    def __init__(self, value):
        self._value = value

    def __enter__(self):
        return self._value

    def __exit__(self, *a):
        return False


def _materialize_redshift_copy(mod, fake_engine, component, bucket, key, partition_key=None):
    asset_def = component.build_defs(context=None).assets[0]
    with patch.object(mod, "create_engine", return_value=fake_engine):
        return dg.materialize(
            [asset_def],
            run_config={"ops": {component.asset_name: {"config": {"s3_bucket": bucket, "s3_key": key}}}},
            partition_key=partition_key,
        )


def test_redshift_copy_plain_append_builds_correct_copy_sql(mod, db_path):
    component = _make_component(
        mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:aws:iam::1:role/r",
        file_format="csv", table_name="orders",
    )
    engine = FakeRedshiftEngine(copy_counts=[2])
    result = _materialize_redshift_copy(mod, engine, component, "my-bucket", "data/orders.csv")
    assert result.success
    copy_calls = [s for s in engine.conn.executed if s.startswith("COPY")]
    assert copy_calls == ["COPY orders FROM 's3://my-bucket/data/orders.csv' IAM_ROLE 'arn:aws:iam::1:role/r' FORMAT AS CSV"]
    md = result.asset_materializations_for_node(component.asset_name)[0].metadata
    assert md["row_count"].value == 2


def test_redshift_copy_custom_delimiter_and_copy_options(mod, db_path):
    component = _make_component(
        mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:r",
        file_format="csv", csv_delimiter="|", copy_options="IGNOREHEADER 1",
    )
    engine = FakeRedshiftEngine(copy_counts=[0])
    _materialize_redshift_copy(mod, engine, component, "b", "k.csv")
    copy_sql = next(s for s in engine.conn.executed if s.startswith("COPY"))
    assert copy_sql == "COPY orders FROM 's3://b/k.csv' IAM_ROLE 'arn:r' FORMAT AS CSV DELIMITER '|' IGNOREHEADER 1"


def test_redshift_copy_json_format_clause(mod, db_path):
    component = _make_component(mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:r", file_format="json")
    engine = FakeRedshiftEngine(copy_counts=[0])
    _materialize_redshift_copy(mod, engine, component, "b", "k.json")
    copy_sql = next(s for s in engine.conn.executed if s.startswith("COPY"))
    assert "FORMAT AS JSON 'auto'" in copy_sql


def test_redshift_copy_replace_truncates_before_copy(mod, db_path):
    component = _make_component(mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:r", if_exists="replace")
    engine = FakeRedshiftEngine(copy_counts=[5])
    _materialize_redshift_copy(mod, engine, component, "b", "k.csv")
    assert any("TRUNCATE TABLE orders" in s for s in engine.conn.executed)
    truncate_idx = next(i for i, s in enumerate(engine.conn.executed) if "TRUNCATE" in s)
    copy_idx = next(i for i, s in enumerate(engine.conn.executed) if s.startswith("COPY"))
    assert truncate_idx < copy_idx


def test_redshift_copy_upsert_uses_staging_table_pattern(mod, db_path):
    component = _make_component(
        mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:r", upsert_keys=["id"],
    )
    engine = FakeRedshiftEngine(copy_counts=[3])
    result = _materialize_redshift_copy(mod, engine, component, "b", "k.csv")
    assert result.success
    executed = engine.conn.executed
    assert any("CREATE TEMP TABLE" in s and "LIKE orders" in s for s in executed)
    assert any(s.startswith("COPY staging_orders") for s in executed)
    assert any(s.startswith("DELETE FROM orders USING staging_orders") and "orders.id = staging_orders" in s for s in executed)
    assert any(s.startswith("INSERT INTO orders SELECT * FROM staging_orders") for s in executed)
    assert any(s.startswith("DROP TABLE staging_orders") for s in executed)
    md = result.asset_materializations_for_node(component.asset_name)[0].metadata
    assert md["row_count"].value == 3


def test_redshift_copy_dry_run_executes_nothing(mod, db_path):
    component = _make_component(mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:r", dry_run=True)
    engine = FakeRedshiftEngine()
    result = _materialize_redshift_copy(mod, engine, component, "b", "k.csv")
    assert result.success
    assert engine.conn.executed == []


def test_redshift_copy_requires_iam_role(mod, db_path):
    with pytest.raises(Exception, match="redshift_iam_role"):
        _make_component(mod, db_path, load_mode="redshift_copy")


def test_redshift_copy_rejects_wildcard(mod, db_path):
    with pytest.raises(Exception, match="wildcard"):
        _make_component(
            mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:r",
            s3_bucket="b", s3_key="prefix/", wildcard="*.csv",
        )


def test_redshift_copy_rejects_auto_format(mod, db_path):
    with pytest.raises(Exception, match="file_format"):
        _make_component(mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:r", file_format="auto")


def test_redshift_copy_rejects_if_exists_fail(mod, db_path):
    with pytest.raises(Exception, match="if_exists"):
        _make_component(mod, db_path, load_mode="redshift_copy", redshift_iam_role="arn:r", if_exists="fail")


def test_redshift_fields_reject_pandas_mode(mod, db_path):
    with pytest.raises(Exception, match="load_mode='redshift_copy'"):
        _make_component(mod, db_path, redshift_iam_role="arn:r")


def test_single_partition_reads_one_file_and_writes_it(mod, db_path):
    fake = FakeS3Client({"data/sales_2024-01-02.csv": "id,total\n1,10.0\n2,20.0\n"})
    component = _make_component(
        mod, db_path, partition_type="daily", partition_start="2024-01-01",
    )
    result = _materialize(
        component, fake, "my-bucket", "data/sales_{partition_date}.csv",
        partition_key="2024-01-02",
    )
    assert result.success
    assert len(fake.get_object_calls) == 1

    engine = create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        rows = conn.execute(text("select count(*) from orders")).scalar()
    assert rows == 2


def test_backfill_policy_single_run_is_wired_onto_the_asset(mod, db_path):
    component = _make_component(
        mod, db_path, partition_type="daily", partition_start="2024-01-01",
        backfill_policy="single_run",
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.backfill_policy == dg.BackfillPolicy.single_run()


def test_backfill_policy_unset_by_default(mod, db_path):
    component = _make_component(mod, db_path, partition_type="daily", partition_start="2024-01-01")
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.backfill_policy is None


def test_single_run_backfill_reads_one_file_per_day_and_writes_the_combined_total(mod, db_path):
    """Real bug before the fix: the asset read exactly ONE S3 key per call,
    templated from a single context.partition_key -- which doesn't exist
    (raises) for a multi-partition single_run backfill (has_partition_key
    is False; has_partition_key_range is True instead). Confirmed fixed:
    a 3-day single_run backfill now reads all 3 days' files and writes
    their combined total in one SQL write."""
    fake = FakeS3Client({
        "data/sales_2024-01-02.csv": "id,total\n1,10.0\n2,20.0\n",
        "data/sales_2024-01-03.csv": "id,total\n3,30.0\n",
        "data/sales_2024-01-04.csv": "id,total\n4,40.0\n5,50.0\n6,60.0\n",
    })
    component = _make_component(
        mod, db_path, partition_type="daily", partition_start="2024-01-01",
        backfill_policy="single_run",
    )
    result = _materialize(
        component, fake, "my-bucket", "data/sales_{partition_date}.csv",
        tags={
            "dagster/asset_partition_range_start": "2024-01-02",
            "dagster/asset_partition_range_end": "2024-01-04",
        },
    )
    assert result.success
    assert len(fake.get_object_calls) == 3
    assert {c["Key"] for c in fake.get_object_calls} == {
        "data/sales_2024-01-02.csv", "data/sales_2024-01-03.csv", "data/sales_2024-01-04.csv",
    }

    engine = create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        rows = conn.execute(text("select count(*) from orders")).scalar()
    assert rows == 6  # 2 + 1 + 3


def test_static_bucket_and_key_need_no_run_config(mod, db_path):
    """A converter-generated static Copy activity -- no sensor, no run_config
    at all -- mirrors adls_to_database_asset's Pattern 2."""
    fake = FakeS3Client({"data/sales.csv": "id,total\n1,10.0\n2,20.0\n"})
    component = _make_component(
        mod, db_path, s3_bucket="my-bucket", s3_key="data/sales.csv",
    )
    result = _materialize_static(component, fake)
    assert result.success
    assert fake.get_object_calls == [{"Bucket": "my-bucket", "Key": "data/sales.csv"}]

    engine = create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        rows = conn.execute(text("select count(*) from orders")).scalar()
    assert rows == 2


def test_run_config_still_takes_precedence_over_static_fields(mod, db_path):
    fake = FakeS3Client({
        "static/sales.csv": "id,total\n1,10.0\n",
        "from_run_config/sales.csv": "id,total\n2,20.0\n3,30.0\n",
    })
    component = _make_component(
        mod, db_path, s3_bucket="static-bucket", s3_key="static/sales.csv",
    )
    result = _materialize(component, fake, "run-config-bucket", "from_run_config/sales.csv")
    assert result.success
    assert fake.get_object_calls == [
        {"Bucket": "run-config-bucket", "Key": "from_run_config/sales.csv"}
    ]


def test_wildcard_loads_every_matching_object_into_one_table(mod, db_path):
    fake = FakeS3Client({
        "incoming/a.csv": "id,total\n1,10.0\n",
        "incoming/b.csv": "id,total\n2,20.0\n3,30.0\n",
        "incoming/notes.txt": "not a match",
    })
    component = _make_component(
        mod, db_path, s3_bucket="my-bucket", s3_key="incoming", wildcard="*.csv",
    )
    result = _materialize_static(component, fake)
    assert result.success
    assert {c["Key"] for c in fake.get_object_calls} == {"incoming/a.csv", "incoming/b.csv"}

    engine = create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        rows = conn.execute(text("select count(*) from orders")).scalar()
    assert rows == 3


def test_wildcard_recursive_includes_nested_objects(mod, db_path):
    fake = FakeS3Client({
        "incoming/a.csv": "id,total\n1,10.0\n",
        "incoming/2024-01-01/b.csv": "id,total\n2,20.0\n",
    })
    component = _make_component(
        mod, db_path, s3_bucket="my-bucket", s3_key="incoming",
        wildcard="*.csv", recursive=True,
    )
    result = _materialize_static(component, fake)
    assert result.success
    assert {c["Key"] for c in fake.get_object_calls} == {
        "incoming/a.csv", "incoming/2024-01-01/b.csv",
    }


def test_wildcard_non_recursive_excludes_nested_objects(mod, db_path):
    fake = FakeS3Client({
        "incoming/a.csv": "id,total\n1,10.0\n",
        "incoming/2024-01-01/b.csv": "id,total\n2,20.0\n",
    })
    component = _make_component(
        mod, db_path, s3_bucket="my-bucket", s3_key="incoming", wildcard="*.csv",
    )
    result = _materialize_static(component, fake)
    assert result.success
    assert fake.get_object_calls == [{"Bucket": "my-bucket", "Key": "incoming/a.csv"}]


def test_wildcard_requires_static_bucket_and_key(mod, db_path):
    with pytest.raises(Exception):
        _make_component(mod, db_path, wildcard="*.csv")


def test_wildcard_with_no_matches_raises_a_clear_failure(mod, db_path):
    fake = FakeS3Client({"incoming/notes.txt": "no csvs here"})
    component = _make_component(
        mod, db_path, s3_bucket="my-bucket", s3_key="incoming", wildcard="*.csv",
    )
    with pytest.raises(Exception, match="no objects under s3://my-bucket/incoming/ matched wildcard"):
        _materialize_static(component, fake)
