"""An agent's search tools (knowledge_search_server, knowledge_graph_search_server) use the connections a project has.
Chroma and Qdrant are real folders and the server is its own process, as an agent starts it; the embedding service is a small
local stand-in. The other stores are checked up to the address and login they are given."""
import asyncio
import http.server
import importlib.util
import json
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
FILES = {n: ROOT / "assets" / "ai" / n / "component.py" for n in ("knowledge_search_server", "knowledge_graph_search_server")}


def _module(name):
    spec = importlib.util.spec_from_file_location(f"searching_{name}", FILES[name])
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def connect(tmp_path):
    def write(kind, **attributes):
        folder = tmp_path / "defs" / attributes["resource_key"]
        folder.mkdir(parents=True)
        (folder / "defs.yaml").write_text(yaml.safe_dump({"type": f"x.{kind}", "attributes": attributes}), encoding="utf-8")
    return write


@pytest.fixture
def server(tmp_path):
    """The resources of a search server in the project, and what it tells the process it starts."""
    def build(name, cls, **attributes):
        here = tmp_path / "defs" / "search"
        here.mkdir(parents=True, exist_ok=True)
        component = getattr(_module(name), cls)(mcp_server_resource_key="lookup", inspection_asset_name=None, **attributes)
        defs = component.build_defs(SimpleNamespace(path=here))
        assert not defs.assets
        return defs.resources["lookup"]
    return build


knowledge = lambda server, **a: server("knowledge_search_server", "KnowledgeSearchServerComponent", collection_name="docs", **a)  # noqa: E731
graph = lambda server, **a: server("knowledge_graph_search_server", "KnowledgeGraphSearchServerComponent", **a)  # noqa: E731


@pytest.mark.parametrize("kind, login, provider, address, key", [
    ("ChromaResourceComponent", {}, "chromadb", "./chroma_db", None),
    ("ChromaResourceComponent", {"local_path": "data/vectors"}, "chromadb", "data/vectors", None),
    ("ChromaResourceComponent", {"host": "https://api.trychroma.com", "tenant": "t", "database": "d", "api_key_env_var": "CK"},
     "chromadb", "https://api.trychroma.com?tenant=t&database=d", "CK"),
    ("ChromaResourceComponent", {"host": "localhost", "port": 8001}, "chromadb", "http://localhost:8001", None),
    ("QdrantResourceComponent", {"local_path": "qdrant_data"}, "qdrant", "./qdrant_data", None),
    ("QdrantResourceComponent", {"url": "https://x.qdrant.io", "api_key_env_var": "QK"}, "qdrant", "https://x.qdrant.io", "QK"),
    ("QdrantResourceComponent", {"host": "vectors"}, "qdrant", "http://vectors:6333", None),
    ("PineconeResourceComponent", {"api_key_env_var": "PK"}, "pinecone", None, "PK"),
    ("PostgresResourceComponent", {"host": "db", "database": "kb", "username": "a@b", "password_env_var": "PW"},
     "pgvector", "postgresql://a%40b@db:5432/kb?sslmode=prefer", "PW"),
])
def test_vector_store_connection_becomes_an_address_and_the_name_of_a_key(connect, server, monkeypatch, kind, login, provider, address, key):
    connect(kind, resource_key="store", **login)
    if key:
        monkeypatch.setenv(key, "s3cret")
    lookup = knowledge(server, provider=provider, vector_store_resource_key="store")
    assert (lookup.env.get("KNOWLEDGE_SEARCH_CONNECTION_STRING"), lookup.env.get("KNOWLEDGE_SEARCH_API_KEY_ENV_VAR")) == (address, key)
    assert "s3cret" not in json.dumps(lookup.env)
    assert lookup.model_dump()["env"].get(key or "") == ("s3cret" if key else None)


@pytest.mark.parametrize("kind, login, asked, expected", [
    ("Neo4jResourceComponent", {"uri": "bolt://g:7687", "username": "neo", "password_env_var": "PW", "database": "facts"}, {},
     {"PROVIDER": "neo4j", "URI": "bolt://g:7687", "USERNAME": "neo", "PASSWORD_ENV_VAR": "PW", "DATABASE": "facts"}),
    ("Neo4jResourceComponent", {"uri": "bolt://m:7687", "password_env_var": "PW", "database": "neo4j"}, {"provider": "memgraph"},
     {"PROVIDER": "memgraph", "URI": "bolt://m:7687"}),
    ("FalkorDBResourceComponent", {"host": "f", "password_env_var": "PW"}, {}, {"PROVIDER": "falkordb", "HOST": "f", "PORT": "6379"}),
    ("PostgresResourceComponent", {"host": "db", "database": "kb", "username": "me", "password_env_var": "PW"}, {},
     {"PROVIDER": "postgres", "POSTGRES_URL": "postgresql://me@db:5432/kb?sslmode=prefer", "PASSWORD_ENV_VAR": "PW"}),
])
def test_graph_connection_says_which_store_and_how_to_sign_in(connect, server, monkeypatch, kind, login, asked, expected):
    connect(kind, resource_key="facts", **login)
    monkeypatch.setenv("PW", "s3cret")
    lookup = graph(server, graph_resource_key="facts", **asked)
    assert {k: lookup.env.get(f"KNOWLEDGE_GRAPH_SEARCH_{k}") for k in expected} == expected
    assert "s3cret" not in json.dumps(lookup.env) and lookup.model_dump()["env"]["PW"] == "s3cret"


def test_postgres_graph_signs_in_with_the_password_from_its_variable(monkeypatch):
    module = _module("knowledge_graph_search_server")
    asked = []
    monkeypatch.setattr(module, "_pg_graph_load", lambda cfg, name: asked.append(module._pg_graph_url(cfg)))
    monkeypatch.setenv("PW", "p@ss")
    apart = module.KnowledgeGraphSearchResource(provider="postgres", postgres_url="postgresql://me@db:5432/kb", password_env_var="PW")
    apart._graph()
    monkeypatch.setenv("DATABASE_URL", "postgresql://other/db")
    whole = module.KnowledgeGraphSearchResource(provider="postgres")
    whole._graph()
    assert asked == ["postgresql://me:p%40ss@db:5432/kb", "postgresql://other/db"]


def test_a_connection_that_does_not_fit_is_refused(connect, server):
    connect("PineconeResourceComponent", resource_key="store", api_key_env_var="PK")
    connect("Neo4jResourceComponent", resource_key="open", uri="bolt://g", password="written down")
    with pytest.raises(ValueError, match="vector_store_resource_key='gone' doesn't name a connection"):
        knowledge(server, vector_store_resource_key="gone")
    with pytest.raises(ValueError, match="needs a Postgres connection"):
        knowledge(server, provider="pgvector", vector_store_resource_key="store")
    with pytest.raises(ValueError, match="is not a connection that provider"):
        graph(server, provider="neo4j", graph_resource_key="store")
    with pytest.raises(ValueError, match="password_env_var"):
        graph(server, graph_resource_key="open")


@pytest.fixture
def embeddings():
    """An OpenAI-shaped embedding service: [1, 0] for anything about refunds, [0, 1] for the rest."""
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            data = [{"object": "embedding", "index": i, "embedding": [1.0, 0.0] if "refund" in t else [0.0, 1.0]} for i, t in enumerate(body["input"])]
            answer = json.dumps({"object": "list", "data": data, "model": "m", "usage": {"prompt_tokens": 1, "total_tokens": 1}}).encode()
            self.server.keys.append(self.headers["Authorization"])
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

        def log_message(self, *args):
            pass
    service = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    service.keys = []
    threading.Thread(target=service.serve_forever, daemon=True).start()
    yield service
    service.shutdown()


def _fill_qdrant(folder):
    from qdrant_client import QdrantClient, models
    client = QdrantClient(path=str(folder))
    client.create_collection("docs", vectors_config=models.VectorParams(size=2, distance=models.Distance.COSINE))
    client.upsert("docs", [models.PointStruct(id=i, vector=v, payload={"chunk_text": t, "title": "T", "source_id": "d"})
                           for i, (v, t) in enumerate([([1.0, 0.0], "Refunds take 5 days."), ([0.0, 1.0], "We ship on Mondays.")])])
    client.close()


def _fill_chroma(folder):
    import chromadb
    client = chromadb.PersistentClient(path=str(folder))
    client.create_collection("docs").add(ids=["a", "b"], embeddings=[[1.0, 0.0], [0.0, 1.0]], documents=["Refunds take 5 days.", "We ship on Mondays."],
                                         metadatas=[{"title": "T", "source_id": "d"}] * 2)


@pytest.mark.parametrize("kind, provider, fill", [("QdrantResourceComponent", "qdrant", _fill_qdrant), ("ChromaResourceComponent", "chromadb", _fill_chroma)])
def test_the_process_an_agent_starts_finds_passages_through_the_connections(connect, server, embeddings, monkeypatch, tmp_path, kind, provider, fill):
    pytest.importorskip("mcp")
    pytest.importorskip("openai")
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    fill(tmp_path / "store")
    connect(kind, resource_key="store", local_path=str(tmp_path / "store"))
    connect("LiteLLMResourceComponent", resource_key="model", api_key_env_var="MODEL_KEY", api_base=f"http://127.0.0.1:{embeddings.server_port}/v1")
    monkeypatch.setenv("MODEL_KEY", "k1")
    tool = knowledge(server, provider=provider, vector_store_resource_key="store", embed_provider="openai", embedding_resource_key="model").model_dump()

    async def ask():
        params = StdioServerParameters(command=tool["command"][0], args=[str(FILES["knowledge_search_server"])], env=tool["env"])
        async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
            await session.initialize()
            both = [await session.call_tool("search_knowledge", {"query": q, "top_k": 1}) for q in ("refund policy", "delivery")]
            return [json.loads(r.content[0].text) for r in both]
    first, second = asyncio.run(asyncio.wait_for(ask(), 90))
    assert (first["chunks"][0]["text"], second["chunks"][0]["text"]) == ("Refunds take 5 days.", "We ship on Mondays.")
    assert set(embeddings.keys) == {"Bearer k1"}


def test_a_qdrant_folder_that_is_not_there_says_so(tmp_path):
    with pytest.raises(ValueError, match="Build the knowledge base first"):
        _module("knowledge_search_server")._query_vector_store([1.0, 0.0], provider="qdrant", connection_string=str(tmp_path / "none"),
                                                               collection_name="docs", top_k=1, api_key_env_var=None)
    assert not (tmp_path / "none").exists()


def test_the_search_model_is_loaded_once(monkeypatch):
    loads = []

    class Model:
        def __init__(self, name):
            loads.append(name)

        def encode(self, texts, **kwargs):
            import numpy as np
            return np.array([[1.0, 0.0]] * len(texts))
    monkeypatch.setitem(sys.modules, "sentence_transformers", SimpleNamespace(SentenceTransformer=Model))
    embed = _module("knowledge_search_server")._embed_query
    assert embed("a", "sentence_transformers", None, None) == embed("b", "sentence_transformers", None, None) == [1.0, 0.0]
    assert loads == ["all-MiniLM-L6-v2"]
