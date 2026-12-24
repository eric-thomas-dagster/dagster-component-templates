"""Sensors, monitors and external assets sign in with the connection chosen in `resource_key`.

Each case registers a real connection component from this library, runs the sensor through Dagster, and checks that the
service was reached with that connection's login. Only the service's own client is replaced."""
import importlib.util
import json
import re
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = {c["id"]: c for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]}
SQL = ["sql_check", "sql_monitor", "sql_observation_sensor", "external_sql_asset"]


@dg.job(name="j")
def JOB():
    pass


def _make(component_id, **settings):
    entry = MANIFEST[component_id]
    spec = importlib.util.spec_from_file_location(f"case_{component_id}", ROOT / entry["path"] / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return getattr(module, entry["component_type"].rsplit(".", 1)[-1])(**settings).build_defs(None)


def _tick(component_id, connection_id, connection, cursor=None, **settings):
    resources = _make(connection_id, resource_key="shared", **connection).resources
    if component_id.startswith("external_"):
        settings.setdefault("create_observation_sensor", True)
    made = _make(component_id, resource_key="shared", **settings)
    (sensor,) = made.sensors
    project = dg.Definitions.merge(made, dg.Definitions(
        resources=resources, assets=[] if made.assets else [dg.AssetSpec("raw/thing".split("/")), dg.AssetSpec("a")], jobs=[JOB]))
    with dg.build_sensor_context(resources=resources, cursor=cursor, definitions=project, instance=dg.DagsterInstance.ephemeral()) as context:
        result = sensor.evaluate_tick(context)  # what the Dagster daemon calls
    assert result.asset_events or result.run_requests or result.cursor, result.skip_message
    return result


@pytest.fixture
def seen():
    return {}


def _names(component_id):
    return {"asset_key": "raw/thing"} if component_id.startswith("external_") else {"asset_key": "raw/thing", "sensor_name": "s"}


@pytest.mark.parametrize("component_id", ["s3_observation_sensor", "external_s3_asset"])
def test_s3(component_id, seen, monkeypatch):
    botocore = pytest.importorskip("botocore.client")
    pytest.importorskip("dagster_aws")

    def call(self, operation, _):
        seen.update(key=self._request_signer._credentials.access_key, region=self.meta.region_name)
        return {}

    monkeypatch.setattr(botocore.BaseClient, "_make_api_call", call)
    monkeypatch.setenv("K", "my-key")
    monkeypatch.setenv("S", "my-secret")
    _tick(component_id, "aws_s3_resource",
          {"region_name": "eu-west-1", "aws_access_key_id_env_var": "K", "aws_secret_access_key_env_var": "S"},
          bucket_name="b", **_names(component_id))
    assert seen == {"key": "my-key", "region": "eu-west-1"}


@pytest.mark.parametrize("component_id", ["gcs_observation_sensor", "external_gcs_asset", "gcs_monitor"])
def test_gcs(component_id, seen, monkeypatch):
    storage = pytest.importorskip("google.cloud.storage")
    pytest.importorskip("dagster_gcp")
    from datetime import datetime, timezone

    blob = SimpleNamespace(name="a.csv", size=3, updated=datetime(2026, 1, 1, tzinfo=timezone.utc), content_type="text/csv",
                           md5_hash="x", generation=1, etag="e", time_created=datetime(2026, 1, 1, tzinfo=timezone.utc), metadata={})

    class Client:
        def __init__(self, project=None, **_):
            seen.setdefault("projects", []).append(project)

        def list_blobs(self, *_, **__):
            return [blob]

        def bucket(self, _):
            return SimpleNamespace(list_blobs=self.list_blobs)

    monkeypatch.setattr(storage, "Client", Client)
    monkeypatch.setattr(storage.client, "Client", Client)
    extra = {"sensor_name": "s", "job_name": "j"} if component_id == "gcs_monitor" else _names(component_id)
    _tick(component_id, "gcs_resource", {"project": "connection-project"}, bucket_name="b", **extra)
    assert seen["projects"] == ["connection-project"]


@pytest.mark.parametrize("component_id", ["bigquery_table_observation_sensor", "external_bigquery_table"])
def test_bigquery(component_id, seen, monkeypatch):
    bigquery = pytest.importorskip("google.cloud.bigquery")
    pytest.importorskip("dagster_gcp")

    class Client:
        def __init__(self, project=None, **_):
            seen.setdefault("projects", []).append(project)

        def get_table(self, _):
            return SimpleNamespace(modified=None, created=None, num_rows=4, num_bytes=1)

    monkeypatch.setattr(bigquery, "Client", Client)
    result = _tick(component_id, "bigquery_resource", {"project": "billing"}, project_id="data", dataset_id="d", table_id="t",
                   **_names(component_id))
    assert seen["projects"] == ["billing"]
    assert result.asset_events[0].metadata["row_count"].value == 4


@pytest.mark.parametrize("component_id", ["adls_observation_sensor", "external_adls_asset", "adls_monitor"])
def test_adls(component_id, seen, monkeypatch):
    datalake = pytest.importorskip("azure.storage.filedatalake")
    from datetime import datetime, timezone

    file = SimpleNamespace(name="a.csv", is_directory=False, content_length=3, etag="e",
                           last_modified=datetime(2026, 1, 1, tzinfo=timezone.utc))

    class Client:
        def __init__(self, account_url=None, credential=None):
            seen.update(url=account_url, key=credential.named_key.key)

        def get_file_system_client(self, _):
            return SimpleNamespace(get_paths=lambda **_: [file])

    monkeypatch.setattr(datalake, "DataLakeServiceClient", Client)
    monkeypatch.setenv("AK", "account-key")
    extra = {"sensor_name": "s", "job_name": "j"} if component_id == "adls_monitor" else _names(component_id)
    result = _tick(component_id, "adls_resource", {"storage_account_name": "lake", "account_key_env_var": "AK"},
                   container_name="c", **extra)
    assert seen == {"url": "https://lake.dfs.core.windows.net", "key": "account-key"}
    if component_id != "adls_monitor":
        assert result.asset_events[0].metadata["account_name"].value == "lake"


class FakeDb:
    """A DB-API connection answering the few statements the table sensors send."""

    def __init__(self):
        self.closed = False

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    commit = rollback = __exit__

    def execute(self, sql, *_):
        self.description = [("a",)]
        self.row = (7,)

    def fetchone(self):
        return self.row

    def close(self):
        self.closed = True


@pytest.mark.parametrize("component_id", ["snowflake_table_observation_sensor", "external_snowflake_table"])
def test_snowflake(component_id, seen, monkeypatch):
    connector = pytest.importorskip("snowflake.connector")
    pytest.importorskip("dagster_snowflake")
    db = FakeDb()
    monkeypatch.setattr(connector, "connect", lambda **kw: seen.update(kw) or db)
    monkeypatch.setenv("P", "pw")
    result = _tick(component_id, "snowflake_resource", {"account": "acme", "user": "me", "password_env_var": "P"},
                   database="d", schema_name="s", table_name="t", **_names(component_id))
    assert (seen["account"], seen["user"], seen["password"]) == ("acme", "me", "pw")
    assert result.asset_events[0].metadata["row_count"].value == 7
    assert db.closed


@pytest.mark.parametrize("component_id", ["databricks_table_observation_sensor", "external_databricks_table"])
def test_databricks(component_id, seen, monkeypatch):
    sql = pytest.importorskip("databricks.sql")
    monkeypatch.setattr(sql, "connect", lambda **kw: seen.update(kw) or FakeDb())
    monkeypatch.setenv("T", "tok")
    _tick(component_id, "databricks_sql_resource",
          {"server_hostname": "h.cloud", "http_path": "/sql/1", "access_token_env_var": "T"},
          schema_name="s", table_name="t", **_names(component_id))
    assert seen == {"server_hostname": "h.cloud", "http_path": "/sql/1", "access_token": "tok"}


@pytest.mark.parametrize("component_id", ["redis_stream_observation_sensor", "external_redis_stream_asset"])
def test_redis(component_id, seen, monkeypatch):
    redis = pytest.importorskip("redis")

    class Redis:
        def __init__(self, **kwargs):
            seen.update(kwargs)

        def xlen(self, _):
            return 5

        def xinfo_groups(self, _):
            return [{"pending": 2}]

    monkeypatch.setattr(redis, "Redis", Redis)
    monkeypatch.setenv("P", "pw")
    result = _tick(component_id, "redis_resource", {"host": "cache.example", "password_env_var": "P", "ssl": True},
                   stream_name="orders", **_names(component_id))
    assert (seen["host"], seen["password"], seen["ssl"]) == ("cache.example", "pw", True)
    assert result.asset_events[0].metadata["host"].value == "cache.example"


class FakeSftp:
    closed = signed_out = False

    def listdir_attr(self, _):
        return [SimpleNamespace(st_mode=0o100644, st_size=3, st_mtime=1)]

    def get_channel(self):
        return SimpleNamespace(get_transport=lambda: SimpleNamespace(close=lambda: setattr(self, "signed_out", True)))

    def close(self):
        self.closed = True


@pytest.fixture
def sftp(seen, monkeypatch):
    paramiko = pytest.importorskip("paramiko")
    fake = FakeSftp()

    class Ssh:
        load_system_host_keys = set_missing_host_key_policy = lambda self, *_: None

        def connect(self, **kwargs):
            seen.update(kwargs)

        def open_sftp(self):
            return fake

    monkeypatch.setattr(paramiko, "SSHClient", Ssh)
    monkeypatch.setenv("P", "pw")
    return fake


SFTP = {"host": "files.example", "username": "me", "password_env_var": "P"}


@pytest.mark.parametrize("component_id", ["sftp_path_observation_sensor", "external_sftp_path"])
def test_sftp(component_id, seen, sftp):
    result = _tick(component_id, "sftp_resource", SFTP, remote_path="/in", **_names(component_id))
    assert (seen["hostname"], seen["username"], seen["password"]) == ("files.example", "me", "pw")
    assert result.asset_events[0].metadata["host"].value == "files.example"
    assert sftp.closed and sftp.signed_out


def test_sftp_arrival_check(seen, sftp):
    defs = _make("external_sftp_path", asset_key="raw/thing", remote_path="/in", resource_key="shared", check_arrival=True)
    (check,) = defs.asset_checks
    resources = _make("sftp_resource", resource_key="shared", **SFTP).resources
    result = dg.materialize([check], resources=resources, selection=dg.AssetSelection.all_asset_checks())
    assert [e.passed for e in result.get_asset_check_evaluations()] == [True]
    assert seen["username"] == "me" and sftp.signed_out


def test_sharepoint(seen, monkeypatch):
    requests = pytest.importorskip("requests")

    def answer(url, headers=None, data=None, **_):
        if data:
            seen.update(url=url, client=data["client_id"])
        else:
            seen["auth"] = headers["Authorization"]
        body = {"access_token": "tok", "id": "site", "value": [{"id": "drive", "name": "Docs", "size": 1,
                                                              "lastModifiedDateTime": "2026-01-01T00:00:00Z", "file": {}}]}
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: body, status_code=200)

    monkeypatch.setattr(requests, "post", answer)
    monkeypatch.setattr(requests, "get", answer)
    for name in "TCS":
        monkeypatch.setenv(name, f"value-{name}")
    _tick("external_sharepoint_library", "sharepoint_resource",
          {"tenant_id_env_var": "T", "client_id_env_var": "C", "client_secret_env_var": "S"},
          asset_key="raw/thing", site_url="https://x.sharepoint.com/sites/a", library_name="Docs")
    assert "value-T" in seen["url"] and seen["client"] == "value-C" and seen["auth"] == "Bearer tok"


@pytest.mark.parametrize("component_id", ["kafka_observation_sensor", "external_kafka_asset", "kafka_monitor"])
def test_kafka(component_id, seen, monkeypatch):
    kafka = pytest.importorskip("kafka")

    class Consumer:
        def __init__(self, *topics, **kwargs):
            seen.update(kwargs)

        def partitions_for_topic(self, _):
            return {0}

        def end_offsets(self, partitions):
            return {p: 3 for p in partitions}

        def __iter__(self):
            return iter([SimpleNamespace(topic="t", partition=0, offset=2, key=b"k", value=b"v", timestamp=1, headers=[])])

        def poll(self, **_):
            return {kafka.TopicPartition("t", 0): list(self)}

        assign = seek = close = seek_to_beginning = commit = subscribe = lambda self, *_, **__: None
        committed = position = lambda self, *_: 0
        beginning_offsets = lambda self, partitions: {p: 0 for p in partitions}

    monkeypatch.setattr(kafka, "KafkaConsumer", Consumer)
    monkeypatch.setenv("U", "me")
    monkeypatch.setenv("P", "pw")
    extra = {"sensor_name": "s", "job_name": "j", "group_id": "g"} if component_id == "kafka_monitor" else _names(component_id)
    _tick(component_id, "kafka_resource",
          {"bootstrap_servers": "broker:9093", "security_protocol": "SASL_SSL", "sasl_mechanism": "PLAIN",
           "sasl_username_env_var": "U", "sasl_password_env_var": "P"}, topic="t", **extra)
    assert (seen["bootstrap_servers"], seen["security_protocol"]) == (["broker:9093"], "SASL_SSL")
    assert (seen["sasl_plain_username"], seen["sasl_plain_password"]) == ("me", "pw")


@pytest.mark.parametrize("component_id", ["pubsub_observation_sensor", "external_pubsub_asset", "pubsub_monitor"])
def test_pubsub(component_id, seen, monkeypatch):
    pubsub = pytest.importorskip("google.cloud.pubsub_v1")
    import os
    from datetime import datetime, timezone

    message = SimpleNamespace(message_id="1", data=b"x", attributes={}, publish_time=datetime(2026, 1, 1, tzinfo=timezone.utc))

    class Client:
        def __init__(self, **_):
            seen["file"] = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")

        def get_topic(self, **_):
            return SimpleNamespace(message_retention_duration=None)

        def pull(self, **_):
            return SimpleNamespace(received_messages=[SimpleNamespace(message=message, ack_id="a")])

        acknowledge = close = lambda self, **_: None

    monkeypatch.setattr(pubsub, "PublisherClient", Client)
    monkeypatch.setattr(pubsub, "SubscriberClient", Client)
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "x")  # so that monkeypatch puts it back afterwards
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS")
    monkeypatch.setenv("GC", "/keys/service.json")
    extra = ({"sensor_name": "s", "job_name": "j", "project": "p", "subscription": "sub"} if component_id == "pubsub_monitor"
             else {**_names(component_id), "project_id": "p", "topic_id": "t"})
    _tick(component_id, "pubsub_resource", {"credentials_env_var": "GC"}, **extra)
    assert seen["file"] == "/keys/service.json"


def test_http(seen, monkeypatch):
    requests = pytest.importorskip("requests")

    def send(self, request, **_):
        seen.update(url=request.url, auth=request.headers.get("Authorization"))
        response = requests.Response()
        response.status_code, response._content, response.url, response.request = 200, b'{"n": 1}', request.url, request
        return response

    monkeypatch.setattr(requests.Session, "send", send)
    monkeypatch.setenv("TOK", "secret")
    result = _tick("http_poll_sensor", "http_resource",
                   {"base_url": "https://api.example", "auth_type": "bearer", "auth_token_env_var": "TOK"},
                   sensor_name="s", asset_keys=["a"], url="/v1/n", json_path="n")
    assert result.run_requests
    assert seen == {"url": "https://api.example/v1/n", "auth": "Bearer secret"}


@pytest.fixture(params=["duckdb_resource", "sql_url_resource"])
def database(request, tmp_path):
    """A real database with one table, reached through a connection that has only get_connection(), and one with an engine."""
    path = tmp_path / "shop.db"
    if request.param == "duckdb_resource":
        pytest.importorskip("dagster_duckdb")
        db = pytest.importorskip("duckdb").connect(str(path))
        connection = {"database": str(path)}
    else:
        pytest.importorskip("sqlalchemy")
        db = sqlite3.connect(path)
        connection = {"connection_url": f"sqlite:///{path.as_posix()}"}
    db.execute("CREATE TABLE orders (id INTEGER, day VARCHAR)")
    db.execute("INSERT INTO orders VALUES (1, '2026-01-01'), (2, '2026-01-02')")
    db.commit()
    db.close()
    return request.param, connection


def test_sql_observation(database):
    settings = {"sensor_name": "s", "asset_key": "a", "table_name": "orders"}
    result = _tick("sql_observation_sensor", *database, watermark_column="day", **settings)
    assert result.asset_events[0].metadata["row_count"].value == 2
    result = _tick("sql_observation_sensor", *database, partition_column="day", dynamic_partition_name="days", **settings)
    assert [e.partition for e in result.asset_events] == ["2026-01-01", "2026-01-02"]


def test_external_sql(database):
    result = _tick("external_sql_asset", *database, asset_key="a", table_name="orders")
    assert result.asset_events[0].metadata["row_count"].value == 2


def test_sql_monitor(database):
    settings = {"sensor_name": "s", "job_name": "j", "table_name": "orders", "watermark_column": "day", "id_column": "id"}
    assert _tick("sql_monitor", *database, **settings).cursor == "2026-01-02"
    result = _tick("sql_monitor", *database, cursor="2026-01-01", **settings)
    assert len(result.run_requests) == 1 and result.cursor == "2026-01-02"


@pytest.mark.parametrize("sql, passed", [("SELECT COUNT(*) = 2 FROM orders", True), ("SELECT COUNT(*) > 5 FROM orders", False)])
def test_sql_check(database, sql, passed):
    connection_id, connection = database
    (check,) = _make("sql_check", asset_key="a", sql=sql, resource_key="shared").asset_checks
    result = dg.materialize([check], resources=_make(connection_id, resource_key="shared", **connection).resources,
                            selection=dg.AssetSelection.all_asset_checks(), raise_on_error=False)
    assert [e.passed for e in result.get_asset_check_evaluations()] == [passed]


def test_a_python_resource_with_observe_is_still_asked():
    class Mine:
        def observe(self, source):
            return {"data_version": "v", "source": source}

    (sensor,) = _make("s3_observation_sensor", sensor_name="s", asset_key="a", bucket_name="b", resource_key="mine").sensors
    result = sensor(dg.build_sensor_context(resources={"mine": Mine()}))
    assert result.asset_events[0].metadata["source"].value == "b"


@pytest.mark.parametrize("component_id", ["kafka_observation_sensor", "snowflake_table_observation_sensor"])
def test_neither_a_connection_nor_settings_is_an_error(component_id):
    extra = {"topic": "t"} if component_id.startswith("kafka") else {
        "database": "d", "schema_name": "s", "table_name": "t"}
    with pytest.raises(ValueError, match="choose a connection"):
        _make(component_id, sensor_name="s", asset_key="a", **extra)


def test_sql_helper_copies_are_identical():
    pattern = re.compile(r"# BEGIN sql connection helper.*?# END sql connection helper", re.S)
    copies = {pattern.search((ROOT / MANIFEST[i]["path"] / "component.py").read_text(encoding="utf-8")).group(0) for i in SQL}
    assert len(copies) == 1
