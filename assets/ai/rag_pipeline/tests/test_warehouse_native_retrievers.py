"""Tests for the bigquery/snowflake warehouse-native retriever kinds in `_vector_search`.

These query a plain warehouse table's embedding column directly -- the kind
`context_engineering_pipeline`'s SQL execution mode writes its chunk/embedding
`output_table` to -- instead of a dedicated vector store. Mocks only the
unavoidable BigQuery/Snowflake client API, never the network.
"""
import json
import sys
import types

import pytest

from .conftest import load_component_module

mod = load_component_module()


# ── bigquery ──────────────────────────────────────────────────────────────

class _FakeBQQueryJob:
    def __init__(self, rows):
        self._rows = rows

    def result(self):
        return self._rows


class _FakeBQClient:
    captured_sql = None

    def __init__(self, project=None, credentials=None, location=None):
        self.project = project
        self.credentials = credentials
        self.location = location

    def query(self, sql):
        _FakeBQClient.captured_sql = sql
        return _FakeBQQueryJob([
            {"content": "doc one", "metadata": '{"source": "a.txt"}', "distance": 0.1},
            {"content": "doc two", "metadata": '{"source": "b.txt"}', "distance": 0.4},
        ])


@pytest.fixture
def fake_bigquery_sdk(monkeypatch):
    fake_bigquery_mod = types.SimpleNamespace(Client=_FakeBQClient)
    fake_google_cloud = types.ModuleType("google.cloud")
    fake_google_cloud.bigquery = fake_bigquery_mod

    class _FakeCreds:
        @staticmethod
        def from_service_account_info(info):
            return {"fake_creds_for": info.get("project_id")}

    fake_service_account_mod = types.SimpleNamespace(Credentials=_FakeCreds)
    fake_google_oauth2 = types.ModuleType("google.oauth2")
    fake_google_oauth2.service_account = fake_service_account_mod

    monkeypatch.setitem(sys.modules, "google.cloud", fake_google_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.bigquery", fake_bigquery_mod)
    monkeypatch.setitem(sys.modules, "google.oauth2", fake_google_oauth2)
    monkeypatch.setitem(sys.modules, "google.oauth2.service_account", fake_service_account_mod)
    yield
    _FakeBQClient.captured_sql = None


def test_bigquery_retriever_returns_docs_with_similarity_score(fake_bigquery_sdk):
    retriever = {
        "kind": "bigquery",
        "table": "proj.dataset.chunks",
        "embedding_column": "embedding",
        "content_column": "content",
        "metadata_column": "metadata",
        "credentials": {"project_id": "my-proj"},
    }
    docs = mod._vector_search(retriever, embedding=[0.1, 0.2, 0.3], top_k=2)

    assert len(docs) == 2
    assert docs[0]["text"] == "doc one"
    assert docs[0]["metadata"] == {"source": "a.txt"}  # JSON-string metadata column parsed to a dict
    assert docs[0]["score"] == pytest.approx(1.0 - 0.1)
    assert docs[1]["score"] == pytest.approx(1.0 - 0.4)


def test_bigquery_retriever_builds_vector_search_sql(fake_bigquery_sdk):
    retriever = {
        "kind": "bigquery",
        "table": "proj.dataset.chunks",
        "embedding_column": "embedding",
        "credentials": {"project_id": "my-proj"},
        "distance_type": "COSINE",
        "use_brute_force": True,
    }
    mod._vector_search(retriever, embedding=[0.5, 0.25], top_k=5)

    sql = _FakeBQClient.captured_sql
    assert "VECTOR_SEARCH(" in sql
    assert "TABLE `proj.dataset.chunks`" in sql
    assert "'embedding'" in sql
    assert "top_k => 5" in sql
    assert "distance_type => 'COSINE'" in sql
    assert '"use_brute_force": true' in sql


def test_bigquery_retriever_falls_back_to_adc_without_credentials(fake_bigquery_sdk, monkeypatch):
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    retriever = {"kind": "bigquery", "table": "proj.dataset.chunks"}
    docs = mod._vector_search(retriever, embedding=[1.0], top_k=1)
    assert len(docs) == 2  # fake client still returns its fixed rows regardless of creds path


# ── snowflake ─────────────────────────────────────────────────────────────

class _FakeSFCursor:
    captured_sql = None

    def __init__(self):
        self.description = None
        self._rows = []

    def execute(self, sql):
        _FakeSFCursor.captured_sql = sql
        self.description = [("CONTENT",), ("METADATA",), ("SCORE",)]
        self._rows = [
            ("doc one", json.dumps({"source": "a.txt"}), 0.92),
            ("doc two", json.dumps({"source": "b.txt"}), 0.51),
        ]

    def fetchall(self):
        return self._rows


class _FakeSFConnection:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.closed = False

    def cursor(self):
        return _FakeSFCursor()

    def close(self):
        self.closed = True


@pytest.fixture
def fake_snowflake_sdk(monkeypatch):
    connect_calls = []

    def _connect(**kwargs):
        connect_calls.append(kwargs)
        return _FakeSFConnection(**kwargs)

    fake_connector_mod = types.SimpleNamespace(connect=_connect)
    fake_snowflake_pkg = types.ModuleType("snowflake")
    fake_snowflake_pkg.connector = fake_connector_mod

    monkeypatch.setitem(sys.modules, "snowflake", fake_snowflake_pkg)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector_mod)
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "user")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "pw")
    yield connect_calls


def test_snowflake_retriever_returns_docs_parsing_json_metadata(fake_snowflake_sdk):
    retriever = {
        "kind": "snowflake",
        "table": "chunks",
        "embedding_column": "embedding",
        "content_column": "content",
        "metadata_column": "metadata",
    }
    docs = mod._vector_search(retriever, embedding=[0.1, 0.2], top_k=2)

    assert len(docs) == 2
    assert docs[0]["text"] == "doc one"
    assert docs[0]["metadata"] == {"source": "a.txt"}
    assert docs[0]["score"] == pytest.approx(0.92)


def test_snowflake_retriever_cosine_orders_desc_and_casts_vector(fake_snowflake_sdk):
    retriever = {"kind": "snowflake", "table": "chunks", "embedding_column": "embedding"}
    mod._vector_search(retriever, embedding=[0.1, 0.2, 0.3], top_k=7)

    sql = _FakeSFCursor.captured_sql
    assert "VECTOR_COSINE_SIMILARITY(embedding," in sql
    assert "::VECTOR(FLOAT, 3)" in sql
    assert "ORDER BY score DESC" in sql
    assert "LIMIT 7" in sql


def test_snowflake_retriever_l2_orders_ascending(fake_snowflake_sdk):
    retriever = {"kind": "snowflake", "table": "chunks", "distance_metric": "l2"}
    mod._vector_search(retriever, embedding=[1.0, 2.0], top_k=3)

    sql = _FakeSFCursor.captured_sql
    assert "VECTOR_L2_DISTANCE(" in sql
    assert "ORDER BY score ASC" in sql


def test_snowflake_retriever_uses_env_var_credentials(fake_snowflake_sdk):
    retriever = {"kind": "snowflake", "table": "chunks", "database": "DB", "schema": "PUBLIC", "warehouse": "WH"}
    mod._vector_search(retriever, embedding=[0.1], top_k=1)

    connect_calls = fake_snowflake_sdk
    assert connect_calls[-1]["account"] == "acct"
    assert connect_calls[-1]["user"] == "user"
    assert connect_calls[-1]["password"] == "pw"
    assert connect_calls[-1]["database"] == "DB"
    assert connect_calls[-1]["schema"] == "PUBLIC"
    assert connect_calls[-1]["warehouse"] == "WH"


def test_unsupported_retriever_kind_still_raises():
    with pytest.raises(ValueError, match="unsupported retriever kind"):
        mod._vector_search({"kind": "not_a_real_kind"}, embedding=[1.0], top_k=1)
