"""AI steps sign in to their model with the connection chosen for them.

Each step that has `_model_login` is built from its own example with a connection instead of a key, then run until it signs in.
What the model's client was given has to be the connection's key and address, never the key in the example's environment variable."""
import ast
import base64
import importlib.util
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
MARK = re.compile(r"# BEGIN model login.*?# END model login\n", re.S)
CATALOG = json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]
SOURCES = {c["id"]: (ROOT / c["path"], c["component_type"].rsplit(".", 1)[-1]) for c in CATALOG if (ROOT / c["path"] / "component.py").exists()}
TEXT = {i: (p / "component.py").read_text(encoding="utf-8") for i, (p, _) in SOURCES.items() if p.parent.name in ("ai", "analytics", "sources", "source", "asset_checks", "infrastructure")}
COPIES = sorted(i for i, t in TEXT.items() if "# BEGIN model login" in t)
# The pipelines hand their connections to the steps in them: see tests/test_store_connections.py.
STEPS = [i for i in COPIES if "model_connection = self." in TEXT[i]]
# These need more than their example to get to the model: each has a test of its own at the end.
OWN_TEST = {"chromadb_asset", "llm_confidence_gate", "llm_multi_path_router", "smart_retry"}
KEYS = {i: re.search(r"model_connection = self\.(\w+)", TEXT[i])[1] for i in STEPS}

MODELS = {"LiteLLMResource", "OpenAIResource", "AnthropicResource", "GeminiResource"}


def test_the_copies_are_identical():
    assert len({MARK.search(TEXT[i])[0] for i in COPIES}) == 1 and len(STEPS) > 50


@pytest.mark.parametrize("step", STEPS)
def test_the_form_offers_model_connections(step):
    settings = json.loads((SOURCES[step][0] / "schema.json").read_text(encoding="utf-8"))["attributes"]
    assert settings[KEYS[step]]["ui:widget"] == "resource-picker" and not settings[KEYS[step]]["required"]
    assert set(settings[KEYS[step]]["x-dagster-resource-type"]) <= MODELS


@pytest.mark.parametrize("step", STEPS)
def test_signs_in_with_the_context_of_the_run(step):
    """build_defs has a `context` of its own, without connections: a function in it must take the run's as a parameter."""
    wrong = []

    def look(node, owner):
        for child in ast.iter_child_nodes(node):
            inner = owner
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if "context" in [a.arg for a in [*child.args.posonlyargs, *child.args.args, *child.args.kwonlyargs]]:
                    inner = child.name
            elif isinstance(child, ast.Call) and isinstance(child.func, ast.Name) and child.func.id in ("_model_login", "_client") \
                    and owner in (None, "build_defs"):
                wrong.append(child.lineno)
            look(child, inner)

    look(ast.parse(TEXT[step]), None)
    assert not wrong


def _login(step):
    module = {"os": __import__("os")}
    exec(MARK.search(TEXT[step])[0], module)  # noqa: S102 -- the code under test
    return module["_model_login"]


def test_login(monkeypatch):
    login = _login(STEPS[0])
    monkeypatch.setenv("KEY", "k")
    monkeypatch.delenv("NOPE", raising=False)
    context = SimpleNamespace(resources=SimpleNamespace(
        lite=SimpleNamespace(login=lambda: {"api_key": "a", "api_base": "http://b", "api_version": "v"}),
        openai=SimpleNamespace(api_key="o", base_url=None), gemini=SimpleNamespace(api_key="g")))
    assert login(context, None, "KEY", "NOPE") == {"api_key": "k"}
    assert login(context, None) == {}
    assert login(context, "lite", "KEY") == {"api_key": "a", "api_base": "http://b", "api_version": "v"}
    assert login(context, "lite", sdk=True) == {"api_key": "a", "base_url": "http://b"}
    assert login(context, "openai") == {"api_key": "o"} and login(context, "gemini") == {"api_key": "g"}
    with pytest.raises(ValueError, match="'NOPE' is not set. Set it, or choose a connection"):
        login(context, None, "NOPE", required=True)


class _Connection(dg.ConfigurableResource):
    """What litellm_resource registers, as far as a step can see."""

    def login(self):
        return {"api_key": "from-connection", "api_base": "http://from-connection"}


LLM = {"llm_provider": "openai", "llm_model": "gpt-4o-mini"}
EXTRA = {  # what makes the example of a step reach its model: PDF, PNG and DB stand for files made by the test
    "pinecone_reader": {"query_text": "x"},
    "document_chunker": {"strategy": "qa", "qa_source": "llm", "qa_model": "gpt-4o-mini"},
    "entity_extractor": {"method": "llm", **LLM},
    "sentiment_analyzer": {"method": "llm", "provider": "openai", "model": "gpt-4o-mini"},
    "zero_shot_classifier": {"mode": "llm"},
    "rag_grounding_check": {"mode": "llm_judge"},
    "priority_scorer": {"method": "llm", "upstream_asset_key": "tickets", **LLM},
    "structured_document_extractor": {"input_type": "text"},
    "synthetic_prompt_generator": {"paraphrase_model": "gpt-4o-mini"},
    "financial_table_extractor": {"classify_tables": True},
    "vector_index_snapshot": {"embedder_provider": "openai"},
    "inference_provider_ab_test": {"providers": [{"alias": "a", "model": "gpt-4o-mini"}, {"alias": "b", "model": "claude", "resource_key": "shared"}]},
}
FILES = {"image_captioner": "PNG", "image_llm_extractor": "PNG", "document_section_splitter": "PDF", "financial_table_extractor": "PDF",
         "footnote_reference_linker": "PDF"}
# These need a program or a file the test can't make: ffmpeg and a video.
NOT_RUN = {"video_scene_summarizer"}


def _png(path):
    path.write_bytes(base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="))
    return str(path)


def _pdf(path):
    """One page with a sentence and a ruled table of two by two."""
    lines = "".join(f"100 {y} m 300 {y} l S " for y in (500, 540, 580)) + "".join(f"{x} 500 m {x} 580 l S " for x in (100, 200, 300))
    page = (lines + "BT /F 12 Tf " + "".join(f"1 0 0 1 {x} {y} Tm ({t}) Tj " for x, y, t in
            ((110, 550, "Year"), (210, 550, "Total"), (110, 510, "2025"), (210, 510, "12"), (100, 700, "Revenue rose [1]. 1 Unaudited."))) + "ET").encode()
    parts = [b"<</Type/Catalog/Pages 2 0 R>>", b"<</Type/Pages/Kids[3 0 R]/Count 1>>",
             b"<</Type/Page/Parent 2 0 R/MediaBox[0 0 612 792]/Contents 4 0 R/Resources<</Font<</F 5 0 R>>>>>>",
             b"<</Length %d>>stream\n%s\nendstream" % (len(page), page), b"<</Type/Font/Subtype/Type1/BaseFont/Helvetica>>"]
    data, at = b"%PDF-1.4\n", []
    for n, part in enumerate(parts, 1):
        at.append(len(data))
        data += b"%d 0 obj%s endobj\n" % (n, part)
    table = b"".join(b"%010d 00000 n \n" % a for a in at)
    path.write_bytes(data + b"xref\n0 6\n0000000000 65535 f \n" + table + b"trailer<</Size 6/Root 1 0 R>>\nstartxref\n%d\n%%%%EOF" % len(data))
    return str(path)


def _build(step, **more):
    folder, name = SOURCES[step]
    example = next(d for d in yaml.safe_load_all((folder / "example.yaml").read_text(encoding="utf-8")) if d and "attributes" in d)
    spec = importlib.util.spec_from_file_location(f"case3_{step}", folder / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    settings = {**example["attributes"], **EXTRA.get(step, {}), KEYS[step]: "shared", **more}
    return settings, getattr(module, name)(**settings)


@pytest.mark.parametrize("step", [s for s in STEPS if s not in NOT_RUN | OWN_TEST])
def test_signs_in_with_the_connection(step, monkeypatch, tmp_path):
    litellm, openai, anthropic, cohere = (pytest.importorskip(m) for m in ("litellm", "openai", "anthropic", "cohere"))
    if FILES.get(step) == "PDF":
        pytest.importorskip("pdfplumber")
    monkeypatch.setitem(sys.modules, "pinecone", SimpleNamespace(Pinecone=lambda **_: SimpleNamespace(Index=lambda *_: None)))
    monkeypatch.setenv("DATABASE_URL", "sqlite://")
    monkeypatch.setenv("POSTGRES_URL", "sqlite://")
    monkeypatch.setattr("time.sleep", lambda *_: None)
    for name in set(re.findall(r"\b[A-Z][A-Z0-9_]*(?:KEY|TOKEN)\b", TEXT[step])):
        monkeypatch.setenv(name, "from-environment")
    seen = []

    def signed_in(*_, **given):
        seen.append((given.get("api_key"), given.get("api_base") or given.get("base_url")))
        raise RuntimeError("signed in")

    if step == "vector_index_snapshot":
        functions = pytest.importorskip("chromadb.utils.embedding_functions")
        monkeypatch.setattr(functions, "OpenAIEmbeddingFunction", signed_in)
    for client, names in ((litellm, ("completion", "embedding", "rerank")), (openai, ("OpenAI", "AsyncOpenAI")), (anthropic, ("Anthropic",)), (cohere, ("Client",))):
        for name in names:
            monkeypatch.setattr(client, name, signed_in)

    settings, component = _build(step)
    made = component.build_defs(None)
    assets = [a for a in made.assets if isinstance(a, dg.AssetsDefinition)]
    assert any("shared" in a.required_resource_keys for a in assets)
    text = {"PDF": lambda: _pdf(tmp_path / "a.pdf"), "PNG": lambda: _png(tmp_path / "a.png")}.get(FILES.get(step), lambda: "some text")()
    named = [n for k, v in settings.items() if re.search("column|field", k) for n in (v if isinstance(v, list) else str(v).split(","))]
    if step == "vector_index_snapshot":
        named += ["doc_id", "content", "content_hash"]
    rows = pd.DataFrame({"id": [1], "text": [text], **{n: [text] for n in named if isinstance(n, str)}})
    if step == "llm_evaluator":
        rows = {"final_answer": text}  # what the agent steps return
    ours = {k for a in assets for k in a.keys}
    given = [dg.AssetsDefinition.from_op(dg.op(name="given_" + "_".join(k.path))(lambda: rows), keys_by_output_name={"result": k})
             for k in {k for a in assets for k in a.dependency_keys} - ours]
    key = next((a.partitions_def.get_partition_keys()[0] for a in assets if a.partitions_def), None)
    result = dg.materialize([*given, *assets], resources={"shared": _Connection()}, partition_key=key, raise_on_error=False, instance=dg.DagsterInstance.ephemeral())
    why = [e.step_failure_data.error for e in result.all_events if e.is_step_failure]
    why = [((e.cause or e).cls_name, (e.cause or e).message.strip()) for e in why]
    assert seen, why
    assert set(seen) == {("from-connection", "http://from-connection")}


# ---- steps with a test of their own

LOGIN = ("from-connection", "http://from-connection")


@pytest.fixture
def calls(monkeypatch):
    """Stands in for LiteLLM: every call is recorded and answered."""
    litellm = pytest.importorskip("litellm")
    calls = []

    def completion(**given):
        calls.append((given["model"], given.get("api_key"), given.get("api_base")))
        answer = "transient" if "ONE word" in str(given["messages"]) else '{"score": 9, "reason": "good"}'
        message = SimpleNamespace(content=answer, reasoning_content=None, tool_calls=None)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], usage=None)

    monkeypatch.setattr(litellm, "completion", completion)
    monkeypatch.setenv("OWN_KEY", "from-environment")
    return calls


def _component(step, **settings):
    folder, name = SOURCES[step]
    spec = importlib.util.spec_from_file_location(f"own_{step}", folder / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module, getattr(module, name)(**settings)


def test_confidence_gate_judges_with_the_connection(calls):
    _, gate = _component("llm_confidence_gate", asset_key="reply", llm_resource_key="shared", scorer={"kind": "llm_judge", "model": "m"})

    @dg.asset
    def reply():
        return "some text"

    result = dg.materialize([reply, *gate.build_defs(None).asset_checks], resources={"shared": _Connection()})
    assert result.success and calls == [("m", *LOGIN)]


def test_smart_retry_asks_the_connection_about_an_unknown_error(calls):
    module, _ = _component("smart_retry", asset_name="x", compute={"kind": "python", "python": "a:b"})
    assert module._llm_classify(OSError("?"), {"model": "m", "login": {"api_key": LOGIN[0], "api_base": LOGIN[1]}}) == "transient"
    assert module._llm_classify(OSError("?"), {"model": "m", "api_key_env_var": "OWN_KEY"}) == "transient"
    assert calls == [("m", *LOGIN), ("m", "from-environment", None)]
    _, retry = _component("smart_retry", asset_name="x", compute={"kind": "python", "python": "json:nothing_here"}, llm_resource_key="shared",
                          llm_fallback={"model": "m"}, retry_policy={"max_attempts": 1})
    del calls[:]
    assert not dg.materialize(list(retry.build_defs(None).assets), resources={"shared": _Connection()}, raise_on_error=False).success
    assert calls == [("m", *LOGIN)]


def test_chromadb_asset_makes_embeddings_with_the_connection(monkeypatch):
    openai = pytest.importorskip("openai")
    pytest.importorskip("chromadb")
    seen, added = [], []
    create = lambda model, input: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0], index=i) for i, _ in enumerate(input)], usage=None)
    monkeypatch.setattr(openai, "OpenAI", lambda api_key, base_url: seen.append((api_key, base_url)) or SimpleNamespace(embeddings=SimpleNamespace(create=create)))

    class Chroma(dg.ConfigurableResource):
        def get_client(self):
            import contextlib
            collection = SimpleNamespace(upsert=lambda **kw: added.append(kw), add=lambda **kw: added.append(kw), count=lambda: 1)
            return contextlib.nullcontext(SimpleNamespace(get_or_create_collection=lambda **_: collection))

    _, step = _component("chromadb_asset", asset_name="c", upstream_asset_key="rows", collection_name="things", id_column="id", text_column="text",
                         chroma_resource_key="chroma", embedding_resource_key="shared")

    @dg.asset
    def rows():
        return pd.DataFrame({"id": ["a"], "text": ["x"]})

    assert dg.materialize([rows, *step.build_defs(None).assets], resources={"shared": _Connection(), "chroma": Chroma()}).success
    assert seen == [LOGIN] and added


def test_vector_store_query_embeds_and_ranks_with_its_connections(monkeypatch):
    litellm = pytest.importorskip("litellm")
    pytest.importorskip("chromadb")
    pytest.importorskip("dagster_chroma")
    seen = []

    def embedding(**kw):
        seen.append(("embed", kw.get("api_key"), kw.get("api_base")))
        return SimpleNamespace(data=[{"embedding": [1.0, 0.0]}])

    def rerank(**kw):
        seen.append(("rerank", kw.get("api_key"), kw.get("api_base")))
        return SimpleNamespace(results=[{"index": i, "relevance_score": 1.0} for i, _ in enumerate(kw["documents"])])

    monkeypatch.setattr(litellm, "embedding", embedding)
    monkeypatch.setattr(litellm, "rerank", rerank)

    class Chroma(dg.ConfigurableResource):
        def get_client(self):
            import contextlib
            found = {"ids": [["a"]], "documents": [["apples"]], "metadatas": [[{}]], "distances": [[0.1]]}
            return contextlib.nullcontext(SimpleNamespace(get_collection=lambda **_: SimpleNamespace(query=lambda **_: found)))

    _, step = _component("vector_store_query", asset_name="found", upstream_asset_key="rows", provider="chromadb", collection_name="things",
                         chroma_resource_key="chroma", query_text="fruit", embed_provider="litellm", embedding_resource_key="shared",
                         rerank_model="m", rerank_resource_key="shared")

    @dg.asset
    def rows():
        return pd.DataFrame({"query": ["fruit"]})

    result = dg.materialize([rows, *step.build_defs(None).assets], resources={"shared": _Connection(), "chroma": Chroma()}, raise_on_error=False)
    assert result.success, [e.step_failure_data.error.cause or e.step_failure_data.error for e in result.all_events if e.is_step_failure]
    assert seen == [("embed", *LOGIN), ("rerank", *LOGIN)]


def test_video_step_uses_the_gemini_connection(monkeypatch, tmp_path):
    module, step = _component("veo_video_generation", asset_name="v", upstream_asset_key="rows", prompt_template="{name}", output_dir=str(tmp_path), resource_key="shared")
    seen = []

    def make_client(*_, api_key=None, **__):
        seen.append(api_key)
        raise RuntimeError("signed in")

    monkeypatch.setattr(module, "make_client", make_client)

    class Gemini(dg.ConfigurableResource):
        api_key: str = "from-connection"

    @dg.asset
    def rows():
        return pd.DataFrame({"name": ["a"]})

    dg.materialize([rows, *step.build_defs(None).assets], resources={"shared": Gemini()}, raise_on_error=False)
    assert seen == ["from-connection"]


@pytest.mark.parametrize("per_step_ops", [False, True])
def test_agentic_pipeline_signs_in_unless_a_step_has_its_own_key(calls, per_step_ops):
    module, pipeline = _component(
        "agentic_pipeline", asset_name_prefix="bot", source={"kind": "literal", "text": "hello"}, llm_resource_key="shared", per_step_ops=per_step_ops,
        steps=[{"id": "one", "op": "llm_call", "model": "gpt-shared"},
               {"id": "two", "op": "llm_call", "model": "gpt-own", "api_key_env_var": "OWN_KEY"},
               {"id": "three", "op": "debate", "proposers": [{"model": "gpt-shared"}, {"model": "gpt-own", "api_key_env_var": "OWN_KEY"}],
                "arbitrator": {"model": "gpt-shared"}},
               {"id": "four", "op": "sub_pipeline", "steps": [{"id": "inner", "op": "llm_call", "model": "gpt-shared"}]},
               {"id": "five", "op": "plan", "max_steps": 1, "model": "gpt-shared"}],
        outputs={"assets": ["one", "two", "three", "four"]})
    saved = []

    class Keep(dg.InMemoryIOManager):
        def handle_output(self, context, obj):
            saved.append(repr(obj))
            super().handle_output(context, obj)

    made = pipeline.build_defs(None)
    result = dg.materialize([a for a in made.assets if isinstance(a, dg.AssetsDefinition)], resources={"shared": _Connection(), "io_manager": Keep()}, raise_on_error=False)
    why = [e.step_failure_data.error.cause or e.step_failure_data.error for e in result.all_events if e.is_step_failure]
    assert not [e for e in why if "bot_five" not in str(e) and "plan" not in str(e)], why
    assert len(calls) >= 6 and {c for c in calls} == {("gpt-shared", *LOGIN), ("gpt-own", "from-environment", None)}
    assert saved and not any(LOGIN[0] in s for s in saved)  # the key never gets into what is stored between steps
    assert module._MODEL_LOGIN.get() is None or per_step_ops


def test_agentic_pipeline_without_a_connection_is_unchanged(calls):
    _, pipeline = _component("agentic_pipeline", asset_name_prefix="bot", source={"kind": "literal", "text": "hello"},
                             steps=[{"id": "one", "op": "llm_call", "model": "gpt-x"}], outputs={"assets": ["one"]})
    assert dg.materialize([a for a in pipeline.build_defs(None).assets if isinstance(a, dg.AssetsDefinition)]).success
    assert calls == [("gpt-x", None, None)]


@pytest.mark.parametrize("shape", [{"use_dynamic_partitions": False}, {"use_dynamic_partitions": True}, {"fanout_mode": True, "fanout_mapping_key_column": "case_id"}])
def test_router_plans_and_classifies_with_the_connection(monkeypatch, shape):
    openai = pytest.importorskip("openai")
    seen = []

    def client(**given):
        seen.append((given.get("api_key"), given.get("base_url")))
        message = SimpleNamespace(content='{"done": true, "reasoning": "r", "emit": [], "summary": "s"}')
        return SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=lambda **_: SimpleNamespace(choices=[SimpleNamespace(message=message)], usage=None))))

    monkeypatch.setattr(openai, "OpenAI", client)
    partitions = {} if "fanout_mode" in shape else {"partition_type": "static", "partition_values": "c1,c2", "partition_static_column": "case_id"}
    _, router = _component("llm_multi_path_router", asset_name="router", upstream_asset_key="cases", task_template="Look at {case_id}", max_iterations=1,
                           llm_resource_key="shared", tools=[{"name": "t", "description": "d", "system_message": "s"}],
                           outputs=[{"name": "branch", "description": "b"}], **partitions, **shape)

    @dg.asset
    def cases():
        return pd.DataFrame({"case_id": ["c1"]})

    assets = [a for a in router.build_defs(None).assets if "shared" in a.required_resource_keys]
    result = dg.materialize([cases, *assets], resources={"shared": _Connection()}, partition_key="c1" if partitions else None, raise_on_error=False)
    assert result.success, [(e.step_failure_data.error.cause or e.step_failure_data.error).message for e in result.all_events if e.is_step_failure]
    assert len(seen) >= (1 if "fanout_mode" in shape else 2) and set(seen) == {LOGIN}
