"""Vector stores and graph databases can be used through a connection that is set up once. Chroma and Qdrant are run for real
(in a folder); Pinecone, Weaviate, Postgres, Neo4j and FalkorDB, and the models, are replaced."""
import importlib.util
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
PIPELINES = ["knowledge_graph_builder", "context_engineering_pipeline", "rag_pipeline"]


def _dir(name):
    return next(p.parent for p in ROOT.glob(f"*/**/{name}/component.py"))


def _module(name):
    spec = importlib.util.spec_from_file_location(f"store_{name}", _dir(name) / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _build(name, attributes):
    module = _module(name)
    cls = next(c for n, c in vars(module).items() if n.endswith("Component") and getattr(c, "__module__", "") == module.__name__)
    return cls(**attributes).build_defs(None)


def _connection(kind, **attributes):
    """The real connection component; the steps know it as `shared`."""
    return _build(f"{kind}_resource", {"resource_key": "shared", **attributes}).resources["shared"]


def _run(name, attributes, frames, **resources):
    """Materialize the step with the frames as its inputs. Returns the result and the value of its (last) asset."""
    assets = list(_build(name, attributes).assets)
    keys = {k for a in assets for k in a.keys}
    inputs = {k for a in assets for k in a.dependency_keys} - keys

    def source(key):
        @dg.asset(key=key)
        def _source():
            return frames
        return _source

    resources = {"io_manager": dg.mem_io_manager, **resources}
    result = dg.materialize([*assets, *(source(k) for k in inputs)], resources=resources, raise_on_error=False)
    why = [((e.cause or e).cls_name, (e.cause or e).message) for x in result.all_events if x.is_step_failure for e in [x.step_failure_data.error]]
    assert not why, why
    return result


def _env(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    return name


# ---- the connections themselves

def test_chroma_connection_reaches_a_server_with_its_key(monkeypatch):
    chromadb = pytest.importorskip("chromadb"); pytest.importorskip("dagster_chroma")
    seen = {}
    monkeypatch.setattr(chromadb, "HttpClient", lambda **kw: seen.update(kw) or "client")
    key = _env(monkeypatch, "CHROMA_KEY", "secret")

    @dg.op(required_resource_keys={"cloud"})
    def use(context):
        with context.resources.cloud.get_client() as client:
            assert client == "client"

    @dg.job(resource_defs={"cloud": _connection("chroma", host="https://api.trychroma.com", api_key_env_var=key, tenant="t", database="d")})
    def job():
        use()

    assert job.execute_in_process().success
    assert (seen["host"], seen["port"], seen["ssl"], seen["headers"]) == ("api.trychroma.com", 443, True, {"x-chroma-token": "secret"})
    assert (seen["tenant"], seen["database"]) == ("t", "d")


@pytest.mark.parametrize("settings, expected", [
    ({"url": "https://x.qdrant.io", "api_key_env_var": "QDRANT_KEY"}, {"url": "https://x.qdrant.io", "api_key": "secret", "host": None}),
    ({"host": "q"}, {"host": "q", "url": None, "port": 6333}),
    ({}, {"host": "localhost"}),
])
def test_qdrant_connection_passes_its_settings_on(monkeypatch, settings, expected):
    resource = pytest.importorskip("dagster_qdrant.resource")
    seen = {}
    monkeypatch.setenv("QDRANT_KEY", "secret")
    monkeypatch.setattr(resource, "QdrantClient", lambda **kw: seen.update(kw) or SimpleNamespace(close=lambda: None))

    @dg.op(required_resource_keys={"q"})
    def use(context):
        with context.resources.q.get_client():
            pass

    @dg.job(resource_defs={"q": _connection("qdrant", **settings)})
    def job():
        use()

    assert job.execute_in_process().success
    assert {k: seen[k] for k in expected} == expected


@pytest.mark.parametrize("url, call, expected", [
    ("https://my.weaviate.cloud", "connect_to_weaviate_cloud", {"cluster_url": "https://my.weaviate.cloud"}),
    ("http://db:8081", "connect_to_local", {"host": "db", "port": 8081}),
    (None, "connect_to_local", {"host": "localhost", "port": 8080}),
    ("https://own.example.com", "connect_to_custom", {"http_host": "own.example.com", "http_port": 443, "http_secure": True}),
])
def test_weaviate_connection_reaches_cloud_local_and_own_servers(monkeypatch, url, call, expected):
    weaviate = pytest.importorskip("weaviate"); pytest.importorskip("dagster_weaviate")
    seen = {}
    monkeypatch.setattr(weaviate, call, lambda **kw: seen.update(kw) or SimpleNamespace(close=lambda: None))
    key = _env(monkeypatch, "WEAVIATE_KEY", "secret")

    @dg.op(required_resource_keys={"w"})
    def use(context):
        with context.resources.w.get_client():
            pass

    @dg.job(resource_defs={"w": _connection("weaviate", url=url, api_key_env_var=key)})
    def job():
        use()

    assert job.execute_in_process().success
    assert {k: seen[k] for k in expected} == expected and seen["auth_credentials"].api_key == "secret"


def test_gemini_connection_can_be_created():
    pytest.importorskip("dagster_gemini")
    assert _connection("gemini", api_key_env_var="GEMINI_API_KEY").generative_model_name


def test_gcs_connection_uses_its_credentials(monkeypatch):
    storage = pytest.importorskip("google.cloud.storage"); pytest.importorskip("dagster_gcp")
    seen = {}
    monkeypatch.setattr(storage.Client, "from_service_account_info", lambda info, project: seen.update(info=info, project=project) or "client")
    key = _env(monkeypatch, "GCS_KEY", json.dumps({"client_email": "a@b"}))
    clients = []

    @dg.op(required_resource_keys={"g"})
    def use(context):
        clients.append(context.resources.g)  # Dagster hands out the client itself

    @dg.job(resource_defs={"g": _connection("gcs", project="p", gcp_credentials_env_var=key)})
    def job():
        use()

    assert job.execute_in_process().success
    assert clients == ["client"] and seen == {"info": {"client_email": "a@b"}, "project": "p"}


def test_postgres_connection_accepts_any_password():
    connection = _module("postgres_resource").PostgresResource(host="h", database="d", username="u", password="p@ss/w:rd")
    assert connection.connection_string.startswith("postgresql://u:p%40ss%2Fw%3Ard@h:5432/d")


# ---- the forms

TYPES = {
    "vector_store_writer": {"pinecone_resource_key": {"PineconeResource"}, "chroma_resource_key": {"ChromaResource"}, "qdrant_resource_key": {"QdrantResource"}},
    "vector_store_query": {"pinecone_resource_key": {"PineconeResource"}},
    "pinecone_asset": {"resource_key": {"PineconeResource"}},
    "pinecone_reader": {"resource_key": {"PineconeResource"}},
    "chromadb_reader": {"resource_key": {"ChromaResource"}},
    "pgvector_asset": {"resource_key": {"PostgresResource"}},
    "pgvector_reader": {"resource_key": {"PostgresResource"}},
    "knowledge_graph_builder": {"graph_resource_key": {"Neo4jResource", "FalkorDBResource", "PostgresResource"}},
    "context_engineering_pipeline": {"vector_store_resource_key": {"ChromaResource", "PineconeResource", "QdrantResource", "PostgresResource"}},
    "rag_pipeline": {"vector_store_resource_key": {"ChromaResource", "PineconeResource", "QdrantResource", "PostgresResource", "WeaviateResource"}},
}


@pytest.mark.parametrize("step", TYPES)
def test_the_form_offers_the_right_connections(step):
    schema = json.loads((_dir(step) / "schema.json").read_text(encoding="utf-8"))["attributes"]
    for setting, types in TYPES[step].items():
        assert schema[setting]["ui:widget"] == "resource-picker" and set(schema[setting]["x-dagster-resource-type"]) == types


def test_the_store_helper_is_the_same_everywhere():
    copies = {re.search(r"# BEGIN store connection.*?# END store connection", (_dir(p) / "component.py").read_text(encoding="utf-8"), re.S)[0]
              for p in PIPELINES}
    assert len(copies) == 1


# ---- the simple steps

ROWS = pd.DataFrame({"id": ["a", "b"], "text": ["apples", "bears"], "embedding": [[1.0, 0.0], [0.0, 1.0]]})


def _round_trip(provider, shared):
    setting = {"chromadb": "chroma"}.get(provider, provider) + "_resource_key"
    common = {"provider": provider, "collection_name": "things", setting: "shared", "upstream_asset_key": "up"}
    _run("vector_store_writer", {**common, "asset_name": "write", "id_column": "id"}, ROWS, shared=shared)
    result = _run("vector_store_query", {**common, "asset_name": "ask", "top_k": 1}, pd.DataFrame({"embedding": [[0.9, 0.1]]}), shared=shared)
    return result.output_for_node("ask")


def test_chroma_connection_from_writing_to_reading(tmp_path):
    pytest.importorskip("chromadb"); pytest.importorskip("dagster_chroma")
    shared = _connection("chroma", local_path=str(tmp_path / "chroma"))
    assert list(_round_trip("chromadb", shared)["id"]) == ["a"]
    result = _run("chromadb_reader", {"asset_name": "read", "collection_name": "things", "resource_key": "shared",
                                      "query_embeddings": [[0.1, 0.9]], "n_results": 1}, None, shared=shared)
    assert "bears" in result.output_for_node("read").to_string()


def test_qdrant_connection_from_writing_to_reading(tmp_path):
    pytest.importorskip("qdrant_client"); pytest.importorskip("dagster_qdrant")
    found = _round_trip("qdrant", _connection("qdrant", local_path=str(tmp_path / "qdrant")))
    assert found["payload"][0]["text"] == "apples"


class _Index(dict):
    def upsert(self, vectors, **_):
        self.update({v["id"]: v for v in vectors})

    def query(self, vector, top_k, **_):
        ranked = sorted(self.values(), key=lambda v: -sum(a * b for a, b in zip(v["values"], vector)))
        return {"matches": [{"id": v["id"], "score": 1.0, "metadata": v["metadata"]} for v in ranked[:top_k]]}


@pytest.fixture
def pinecone(monkeypatch):
    index, keys = _Index(), []
    monkeypatch.setitem(sys.modules, "pinecone", SimpleNamespace(
        Pinecone=lambda api_key: keys.append(api_key) or SimpleNamespace(Index=lambda name: index)))
    monkeypatch.setenv("SHARED_PINECONE", "from-connection")
    return SimpleNamespace(index=index, keys=keys, shared=_connection("pinecone", api_key_env_var="SHARED_PINECONE"))


def test_pinecone_connection_in_every_pinecone_step(pinecone):
    assert list(_round_trip("pinecone", pinecone.shared)["id"]) == ["a"]
    _run("pinecone_asset", {"asset_name": "p", "index_name": "i", "upstream_asset_key": "up", "resource_key": "shared", "id_column": "id",
                            "vector_column": "embedding"}, ROWS, shared=pinecone.shared)
    monkey = _module("pinecone_reader")
    assert "resource_key" in monkey.PineconeReaderComponent.model_fields
    assert set(pinecone.keys) == {"from-connection"} and len(pinecone.keys) == 3


def test_postgres_connection_in_the_pgvector_steps(monkeypatch):
    sqlalchemy = pytest.importorskip("sqlalchemy")
    urls = []

    class Stop(Exception):
        pass

    def create_engine(url, **_):
        urls.append(str(url))
        raise Stop

    monkeypatch.setattr(sqlalchemy, "create_engine", create_engine)
    shared = _module("postgres_resource").PostgresResource(host="h", database="d", username="u", password="p")
    common = {"resource_key": "shared", "embedding_column": "embedding"}
    for step, attributes in (
        ("pgvector_reader", {**common, "asset_name": "r", "table_name": "t", "query_embedding": [1.0]}),
        ("pgvector_asset", {"resource_key": "shared", "asset_name": "w", "upstream_asset_key": "up", "id_column": "id", "text_column": "text",
                            "target_table": "t", "precomputed_embedding_column": "embedding", "dimensions": 2}),
    ):
        with pytest.raises(AssertionError, match="Stop"):
            _run(step, attributes, ROWS, shared=shared)
    assert len(urls) == 2 and all(u.startswith("postgresql://u:p@h:5432/d") for u in urls)


# ---- the pipelines

@pytest.fixture
def models(monkeypatch):
    """Stands in for LiteLLM. Records the login of every call."""
    litellm = pytest.importorskip("litellm")
    calls = []

    def login(kw):
        calls.append((kw.get("api_key"), kw.get("api_base")))

    def completion(**kw):
        login(kw)
        text = '[{"subject": "Ann", "relation": "works at", "object": "Acme", "confidence": 0.9}]' if "JSON array" in str(kw) else '{"category": "fruit"}'
        message = SimpleNamespace(content=text, reasoning_content=None)
        return SimpleNamespace(choices=[SimpleNamespace(message=message)], usage=None)

    def embedding(**kw):
        login(kw)
        return SimpleNamespace(data=[{"embedding": [float(len(t)), 1.0]} for t in kw["input"]], usage=None)

    monkeypatch.setattr(litellm, "completion", completion)
    monkeypatch.setattr(litellm, "embedding", embedding)
    monkeypatch.setenv("SHARED_MODEL", "from-connection")
    return SimpleNamespace(calls=calls, shared=_build(
        "litellm_resource", {"resource_key": "model", "api_key_env_var": "SHARED_MODEL", "api_base": "http://proxy"}).resources["model"])


DOCS = pd.DataFrame({"doc": ["d1", "d2"], "body": ["Ann works at Acme and likes apples.", "Bears live in the woods, far from Acme."]})
LOGIN = ("from-connection", "http://proxy")


@pytest.mark.parametrize("per_step", [False, True])
def test_context_pipeline_writes_and_checks_through_its_connections(tmp_path, models, per_step):
    pytest.importorskip("chromadb"); pytest.importorskip("dagster_chroma")
    shared = _connection("chroma", local_path=str(tmp_path / "chroma"))
    attributes = {
        "asset_name": "kb", "upstream_asset_key": "docs", "id_column": "doc", "text_column": "body", "per_step_ops": per_step,
        "llm_resource_key": "model", "embedding_resource_key": "model", "vector_store_resource_key": "shared",
        "retrieval_eval": {"queries": [{"query": "x", "expected": ["d1"]}], "k": 5},
        "steps": [
            {"id": "chunks", "op": "chunk"},
            {"id": "kinds", "op": "classify", "mode": "llm", "candidate_labels": ["fruit"]},
            {"id": "vectors", "op": "embed", "provider": "litellm", "reuse_from": {"provider": "chromadb", "collection_name": "docs_kb"}},
            {"id": "store", "op": "write_vector_store", "provider": "chromadb", "collection_name": "docs_kb"},
        ],
    }
    try:
        _run("context_engineering_pipeline", attributes, DOCS, shared=shared, model=models.shared)
    except (ValueError, KeyError) as exc:  # a change in the shape of retrieval_eval, not of the connections
        raise AssertionError(exc) from exc
    with shared.get_client() as client:
        assert client.get_collection("docs_kb").count() == 2
    assert models.calls and set(models.calls) == {LOGIN}
    before = len(models.calls)
    _run("context_engineering_pipeline", attributes, DOCS, shared=shared, model=models.shared)
    assert len(models.calls) - before == 3  # two chunks classified, the eval question embedded; the chunks' own embeddings reused


def test_context_pipeline_refuses_a_connection_of_another_store(tmp_path):
    pytest.importorskip("dagster_chroma")
    steps = [{"id": "chunks", "op": "chunk"}, {"id": "store", "op": "write_vector_store", "provider": "qdrant", "collection_name": "docs_kb"}]
    with pytest.raises(AssertionError, match="needs a QdrantResource connection, but 'shared' is a ChromaResource"):
        _run("context_engineering_pipeline", {"asset_name": "kb", "upstream_asset_key": "docs", "id_column": "doc", "text_column": "body",
                                              "vector_store_resource_key": "shared", "steps": steps}, DOCS,
             shared=_connection("chroma", local_path=str(tmp_path)))


RAG = {"asset_name": "answers", "upstream_asset_key": "questions", "query_column": "q", "vector_store_resource_key": "shared",
       "llm_resource_key": "model", "embedding_resource_key": "model",
       "steps": [{"id": "find", "op": "retrieve", "retriever": "kb", "top_k": 1}, {"id": "answer", "op": "generate", "source": "find"}]}


@pytest.fixture
def openai_embeddings(monkeypatch):
    openai = pytest.importorskip("openai")
    logins = []
    create = lambda model, input: SimpleNamespace(data=[SimpleNamespace(embedding=[0.9, 0.1])])
    monkeypatch.setattr(openai, "OpenAI", lambda api_key, base_url=None: logins.append((api_key, base_url)) or SimpleNamespace(
        embeddings=SimpleNamespace(create=create)))
    return logins


def test_rag_pipeline_reads_through_its_connections(tmp_path, models, openai_embeddings):
    pytest.importorskip("chromadb"); pytest.importorskip("dagster_chroma")
    shared = _connection("chroma", local_path=str(tmp_path / "chroma"))
    with shared.get_client() as client:
        client.create_collection("docs_kb").add(ids=["a", "b"], documents=["apples", "bears"], embeddings=[[1.0, 0.0], [0.0, 1.0]])
    result = _run("rag_pipeline", {**RAG, "retrievers": {"kb": {"kind": "chromadb", "collection_name": "docs_kb"}}}, pd.DataFrame({"q": ["fruit?"]}),
                  shared=shared, model=models.shared)
    assert "apples" in result.output_for_node("answers").to_string()
    assert openai_embeddings == [LOGIN] and models.calls == [LOGIN]


def test_rag_pipeline_asks_weaviate_and_a_retriever_can_have_its_own_connection(models, openai_embeddings):
    pytest.importorskip("weaviate")
    asked = []

    class WeaviateResource:
        def get_client(self):
            import contextlib

            def near_vector(**kw):
                asked.append(kw)
                return SimpleNamespace(objects=[SimpleNamespace(properties={"text": "apples"}, metadata=SimpleNamespace(distance=0.25))])

            query = SimpleNamespace(near_vector=near_vector)
            return contextlib.nullcontext(SimpleNamespace(collections=SimpleNamespace(get=lambda name: SimpleNamespace(query=query))))

    retrievers = {"kb": {"kind": "weaviate", "collection_name": "Things", "resource_key": "own"}}
    _run("rag_pipeline", {**RAG, "vector_store_resource_key": None, "retrievers": retrievers}, pd.DataFrame({"q": ["fruit?"]}),
         own=WeaviateResource(), model=models.shared)
    assert asked[0]["near_vector"] == [0.9, 0.1] and asked[0]["limit"] == 1


GRAPH_ROW = {"nodes": 2, "edges": 1, "n": 2, "e": 1, "c": 2, "node_count": 2, "edge_count": 1, "name": "Ann", "type": None, "mentions": 1,
             "source": "Ann", "target": "Acme", "relation": "works at", "weight": 1}


def _graph_steps(**graph):
    return [{"id": "chunks", "op": "chunk"}, {"id": "triples", "op": "extract", "method": "llm", "model": "m"},
            {"id": "graph", "op": "write_graph", **graph}]


def _graph(models, shared, steps, **more):
    return _run("knowledge_graph_builder", {"asset_name": "kg", "upstream_asset_key": "docs", "id_column": "doc", "text_column": "body",
                                            "graph_resource_key": "shared", "llm_resource_key": "model", "steps": steps, **more}, DOCS,
                shared=shared, model=models.shared)


@pytest.mark.parametrize("provider, database", [(None, "graphs"), ("arcadedb", "graphs"), ("memgraph", None)])
def test_graph_builder_writes_to_the_neo4j_connection(monkeypatch, models, provider, database):
    neo4j = pytest.importorskip("neo4j")
    logins, databases, queries = [], set(), []

    class Session:
        __enter__ = lambda self: self
        __exit__ = lambda self, *_: None

        def run(self, query, params):
            queries.append(query)
            return [GRAPH_ROW] if "RETURN" in query else []

    driver = SimpleNamespace(session=lambda database=None: databases.add(database) or Session(), close=lambda: None)
    monkeypatch.setattr(neo4j.GraphDatabase, "driver", lambda uri, auth: logins.append((uri, auth)) or driver)
    module = _module("neo4j_resource")
    monkeypatch.setattr(module.GraphDatabase, "driver", lambda uri, auth: logins.append((uri, auth)) or driver, raising=False)
    shared = module.Neo4jResource(uri="bolt://db", username="u", password="p", database="graphs")
    try:
        _graph(models, shared, _graph_steps(**({"provider": provider} if provider else {})))
    finally:
        assert set(logins) == {("bolt://db", ("u", "p"))} and databases == {database}
        assert any("MERGE" in q for q in queries) and set(models.calls) == {LOGIN}


def test_graph_builder_writes_to_the_falkordb_connection(monkeypatch, models):
    logins, queries = [], []

    def query(text, params):
        queries.append(text)
        return SimpleNamespace(header=[(1, k) for k in GRAPH_ROW], result_set=[list(GRAPH_ROW.values())] if "RETURN" in text else [])

    monkeypatch.setitem(sys.modules, "falkordb", SimpleNamespace(
        FalkorDB=lambda **kw: logins.append(kw) or SimpleNamespace(select_graph=lambda name: SimpleNamespace(query=query))))
    monkeypatch.setenv("FALKOR_PASSWORD", "p")
    _graph(models, _connection("falkordb", host="db", password_env_var="FALKOR_PASSWORD"), _graph_steps())
    assert logins[0] == {"host": "db", "port": 6379, "username": None, "password": "p"} and any("MERGE" in q for q in queries)


def test_graph_builder_writes_to_the_postgres_connection(monkeypatch, models):
    psycopg = pytest.importorskip("psycopg")
    urls = []

    def connect(url, **_):
        urls.append(url)
        raise ConnectionError("stop here")

    monkeypatch.setattr(psycopg, "connect", connect)
    shared = _module("postgres_resource").PostgresResource(host="h", database="d", username="u", password="p")
    with pytest.raises(AssertionError, match="stop here"):
        _graph(models, shared, _graph_steps())
    assert urls == ["postgresql://u:p@h:5432/d?sslmode=prefer"]


def test_graph_builder_says_when_the_store_has_no_connection(models):
    shared = _module("postgres_resource").PostgresResource(host="h", database="d", username="u", password="p")
    with pytest.raises(AssertionError, match="'networkx' doesn't use a connection"):
        _graph(models, shared, _graph_steps(provider="networkx"))
    with pytest.raises(AssertionError, match="needs a Neo4jResource connection"):
        _graph(models, shared, _graph_steps(provider="neo4j"))
