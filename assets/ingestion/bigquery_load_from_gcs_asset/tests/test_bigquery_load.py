"""The load job that is asked for: columns, CSV settings, partitions."""
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pytest

pytest.importorskip("google.cloud.bigquery")
ROOT = Path(__file__).resolve().parents[4]


@pytest.fixture
def mod():
    import importlib.util

    spec = importlib.util.spec_from_file_location("bq_load", Path(__file__).resolve().parents[1] / "component.py")
    m = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = m
    spec.loader.exec_module(m)
    return m


@pytest.fixture
def load(mod, monkeypatch):
    """Runs a load and returns what BigQuery was asked for."""
    from google.cloud import bigquery

    asked = {}

    class Client:
        def __init__(self, **kw):
            asked["client"] = kw

        def load_table_from_uri(self, source_uris, destination, job_config):
            asked.update(uris=source_uris, table=destination, job=job_config.to_api_repr()["load"])
            return SimpleNamespace(result=lambda: None, output_rows=3, input_files=1, input_file_bytes=9)

        def get_table(self, table):
            asked["looked_at"] = table
            return SimpleNamespace(num_rows=3, num_bytes=9)

    monkeypatch.setattr(bigquery, "Client", Client)
    monkeypatch.setattr(mod, "_google_credentials", lambda component, key, scopes=None: None)

    def run(partition=None, **settings):
        made = mod.BigQueryLoadFromGcsAssetComponent(**{
            "asset_name": "t", "source_uris": ["gs://b/x.csv"], "destination_table_id": "p.d.t", "format": "csv", "project_id": "p", **settings})
        assert dg.materialize(made.build_defs(None).assets, partition_key=partition).success
        return asked

    return run


def test_columns_are_the_ones_given(load):
    columns = [
        {"name": "id", "type": "INTEGER", "mode": "REQUIRED", "description": "Order number"},
        {"name": "at", "type": "TIMESTAMP"},
        {"name": "lines", "type": "RECORD", "mode": "REPEATED", "fields": [{"name": "sku", "type": "STRING"}]},
    ]
    job = load(autodetect=False, table_schema=columns)["job"]
    got = job["schema"]["fields"]
    assert [(c["name"], c["type"], c["mode"]) for c in got] == [("id", "INTEGER", "REQUIRED"), ("at", "TIMESTAMP", "NULLABLE"), ("lines", "RECORD", "REPEATED")]
    assert got[0]["description"] == "Order number"
    assert got[2]["fields"][0]["name"] == "sku"


def test_csv_settings(load):
    job = load(skip_leading_rows=1, csv_field_delimiter="|", csv_allow_quoted_newlines=True, csv_allow_jagged_rows=True, csv_null_marker="NULL",
               csv_encoding="ISO-8859-1", ignore_unknown_values=True, max_bad_records=5, schema_update_options=["ALLOW_FIELD_ADDITION"])["job"]
    assert str(job["skipLeadingRows"]) == "1" and str(job["maxBadRecords"]) == "5"
    assert (job["fieldDelimiter"], job["nullMarker"], job["encoding"]) == ("|", "NULL", "ISO-8859-1")
    assert job["allowQuotedNewlines"] and job["allowJaggedRows"] and job["ignoreUnknownValues"]
    assert job["schemaUpdateOptions"] == ["ALLOW_FIELD_ADDITION"]


@pytest.mark.parametrize("every,key,table_type,want", [
    ("daily", "2026-01-05", None, "p.d.t$20260105"),
    ("monthly", "2026-02-01", "MONTH", "p.d.t$202602"),
    ("hourly", "2026-01-05-07:00", "HOUR", "p.d.t$2026010507"),
])
def test_a_partition_loads_its_own_files_into_its_own_part_of_the_table(load, every, key, table_type, want):
    start = "2026-01-01-00:00" if every == "hourly" else "2026-01-01"
    table = {"table_partition_field": "day", "table_partition_type": table_type} if table_type else {}
    asked = load(partition=key, partition_type=every, partition_start=start, source_uris=["gs://b/{partition_key}/*.csv"],
                 destination_table_id="p.d.t${partition_id}", **table)
    assert asked["uris"] == [f"gs://b/{key}/*.csv"]
    assert asked["table"] == want and asked["looked_at"] == "p.d.t"


def test_the_old_name_still_means_the_tables_own_partitioning(mod):
    with pytest.warns(DeprecationWarning):
        old = mod.BigQueryLoadFromGcsAssetComponent(asset_name="t", source_uris=["gs://b/x"], destination_table_id="d.t", partition_field="day", partition_type="DAY")
    assert (old.table_partition_type, old.table_partition_field, old.partition_type) == ("DAY", "day", None)
    new = mod.BigQueryLoadFromGcsAssetComponent(asset_name="t", source_uris=["gs://b/x"], destination_table_id="d.t", partition_type="daily", partition_start="2026-01-01")
    assert (new.partition_type, new.table_partition_type) == ("daily", None)


@pytest.fixture
def outside(mod, monkeypatch):
    """Makes an external table and returns the table BigQuery was asked for."""
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    did = []

    class Client:
        project = "p"
        there = None

        def __init__(self, **kw):
            pass

        def get_table(self, table):
            if self.there is None:
                raise NotFound(table)
            return SimpleNamespace(table_type=self.there)

        def delete_table(self, table, not_found_ok):
            did.append(("delete", table))

        def create_dataset(self, dataset, exists_ok):
            did.append(("dataset", dataset.full_dataset_id or f"{dataset.project}.{dataset.dataset_id}", dataset.location))

        def create_table(self, table):
            did.append(("create", table.to_api_repr()))
            return table

        def query(self, sql):
            did.append(("sql", sql))
            return SimpleNamespace(result=lambda: None)

    monkeypatch.setattr(bigquery, "Client", Client)
    monkeypatch.setattr(mod, "_google_credentials", lambda component, key, scopes=None: None)

    def run(there=None, partition=None, ok=True, **settings):
        did.clear()
        Client.there = there
        made = mod.BigQueryLoadFromGcsAssetComponent(**{
            "asset_name": "t", "source_uris": ["gs://b/x/*.jsonl"], "destination_table_id": "p.d.t", "format": "json", "project_id": "p", "external_table": True, **settings})
        result = dg.materialize(made.build_defs(None).assets, partition_key=partition, raise_on_error=False)
        assert result.success is ok
        return did

    return run


def test_external_table_reads_the_files_in_place(outside):
    (kind, table), = outside(autodetect=False, table_schema=[{"name": "ok", "type": "BOOLEAN"}], ignore_unknown_values=True, hive_partition_mode="CUSTOM",
                             hive_partition_prefix="gs://b/x/{dt:DATE}/{ts:TIMESTAMP}/", require_partition_filter=True)
    ext = table["externalDataConfiguration"]
    assert kind == "create" and ext["sourceFormat"] == "NEWLINE_DELIMITED_JSON" and ext["sourceUris"] == ["gs://b/x/*.jsonl"]
    assert ext["autodetect"] is False and ext["ignoreUnknownValues"] is True
    assert ext["hivePartitioningOptions"] == {"mode": "CUSTOM", "sourceUriPrefix": "gs://b/x/{dt:DATE}/{ts:TIMESTAMP}/", "requirePartitionFilter": True}
    assert table["schema"]["fields"] == [{"name": "ok", "type": "BOOLEAN", "mode": "NULLABLE"}]


def test_external_csv_and_geojson(outside):
    ext = outside(format="csv", skip_leading_rows=1, csv_field_delimiter="|", csv_null_marker="NULL")[0][1]["externalDataConfiguration"]
    assert ext["autodetect"] is True and ext["csvOptions"]["fieldDelimiter"] == "|" and str(ext["csvOptions"]["skipLeadingRows"]) == "1"
    assert ext["csvOptions"]["nullMarkers"] == ["NULL"]
    assert outside(format="geojson")[0][1]["externalDataConfiguration"]["jsonExtension"] == "GEOJSON"


def test_only_an_external_table_is_replaced(outside):
    assert [d[0] for d in outside(there="EXTERNAL")] == ["delete", "create"]
    assert outside(there="TABLE", ok=False) == []


def test_dataset_and_sql_afterwards(outside):
    did = outside(create_dataset=True, location="us-west2", post_sql="SELECT * FROM p.d.t WHERE dt = '{partition_key}' LIMIT 1", partition="2026-01-05",
                  partition_type="daily", partition_start="2026-01-01")
    assert did[0] == ("dataset", "p.d", "us-west2") or did[0] == ("dataset", "p:d", "us-west2")
    assert did[-1] == ("sql", "SELECT * FROM p.d.t WHERE dt = '2026-01-05' LIMIT 1")


def test_a_load_can_take_columns_from_folder_names_too(load):
    job = load(format="geojson", hive_partition_prefix="gs://b/orders/")["job"]
    assert job["hivePartitioningOptions"] == {"mode": "AUTO", "sourceUriPrefix": "gs://b/orders/"} and job["jsonExtension"] == "GEOJSON"
