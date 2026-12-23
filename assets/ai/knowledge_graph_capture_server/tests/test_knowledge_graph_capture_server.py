"""Committed tests for KnowledgeGraphCaptureServerComponent. Real networkx throughout.
capture_triple/auto-discovery involve no paid call; capture_text's own LLM extraction call
(litellm.completion) is monkeypatched -- the only paid call in this file."""
import json

import networkx as nx
import pytest

from .conftest import load_component_module


def _sentence_transformers_available() -> bool:
    try:
        import sentence_transformers  # noqa: F401
        return True
    except ImportError:
        return False


requires_sentence_transformers = pytest.mark.skipif(not _sentence_transformers_available(), reason="sentence-transformers not installed")


class _FakeChoice:
    def __init__(self, content):
        self.message = type("M", (), {"content": content})()


class _FakeResponse:
    def __init__(self, content):
        self.choices = [_FakeChoice(content)]


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def resource(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    return mod.KnowledgeGraphCaptureResource(provider="networkx", path=path), path


def _load_graph(mod, path):
    return mod._build_networkx_graph(path)


def test_capture_requires_all_three_fields(resource):
    res, _ = resource
    out = res.capture_triple(subject="", relation="headquarters", object="Seattle")
    assert "error" in out


def test_first_capture_into_empty_graph_is_sole(mod, resource):
    res, path = resource
    out = res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")
    assert out == {
        "written": True, "conflict_status": "sole", "timestamp_basis": "n/a", "competing_objects": [],
        "node_count": 2, "edge_count": 1,
    }
    g = _load_graph(mod, path)
    edge = list(g.get_edge_data("Acme Corp", "Seattle").values())[0]
    assert edge["conflict_status"] == "sole"
    assert edge["mention_count"] == 1
    assert edge["competing_objects"] == []


def test_second_distinct_object_produces_majority_minority_on_both_edges(mod, resource):
    res, path = resource
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")  # 2nd mention of Seattle
    out = res.capture_triple(subject="Acme Corp", relation="headquarters", object="Austin")  # 1st mention of Austin
    assert out["conflict_status"] == "minority"
    assert out["competing_objects"] == [{"object": "Seattle", "mention_count": 2, "status": "majority"}]

    g = _load_graph(mod, path)
    seattle_edge = list(g.get_edge_data("Acme Corp", "Seattle").values())[0]
    austin_edge = list(g.get_edge_data("Acme Corp", "Austin").values())[0]
    assert seattle_edge["conflict_status"] == "majority"
    assert seattle_edge["mention_count"] == 2
    assert austin_edge["conflict_status"] == "minority"
    assert austin_edge["mention_count"] == 1
    assert seattle_edge["conflict_group_id"] == austin_edge["conflict_group_id"]


def test_a_third_capture_can_flip_which_edge_is_majority(mod, resource):
    res, path = resource
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")  # Seattle: 1
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Austin")    # Austin: 1 (tie -> Seattle wins as first-seen max())
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Austin")    # Austin: 2 -> now Austin should be majority

    g = _load_graph(mod, path)
    seattle_edge = list(g.get_edge_data("Acme Corp", "Seattle").values())[0]
    austin_edge = list(g.get_edge_data("Acme Corp", "Austin").values())[0]
    assert austin_edge["mention_count"] == 2
    assert austin_edge["conflict_status"] == "majority"
    assert seattle_edge["conflict_status"] == "minority"  # rewritten, not left stale


def test_repeat_of_existing_exact_triple_increments_mention_count_not_duplicate_edge(mod, resource):
    res, path = resource
    res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp", evidence="e1")
    res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp", evidence="e2")

    g = _load_graph(mod, path)
    assert g.number_of_edges() == 1  # not duplicated
    edge = list(g.get_edge_data("Alice", "Acme Corp").values())[0]
    assert edge["mention_count"] == 2
    assert edge["evidences"] == ["e1", "e2"]
    assert len(edge["chunk_ids"]) == 2 and edge["chunk_ids"][0] != edge["chunk_ids"][1]


def test_node_mention_count_accumulates_across_captures(mod, resource):
    res, path = resource
    res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp")
    res.capture_triple(subject="Alice", relation="title", object="Engineer")
    g = _load_graph(mod, path)
    assert g.nodes["Alice"]["mention_count"] == 2  # one per capture mentioning Alice


def test_node_type_set_on_first_capture_and_preserved_after(mod, resource):
    res, path = resource
    res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp", subject_type="PERSON", object_type="ORG")
    res.capture_triple(subject="Alice", relation="title", object="Engineer")  # no subject_type this time
    g = _load_graph(mod, path)
    assert g.nodes["Alice"]["type"] == "PERSON"  # not clobbered by the later call's missing type


def test_exact_match_only_creates_new_node_for_a_non_canonical_alias(mod, resource):
    """Documented limitation: no resolve-style alias merging at capture time."""
    res, path = resource
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")
    res.capture_triple(subject="ACME CORP.", relation="headquarters", object="Austin")
    g = _load_graph(mod, path)
    assert g.has_node("Acme Corp") and g.has_node("ACME CORP.")  # two separate nodes, not merged
    # each is therefore 'sole' within its own (subject, relation) group -- no conflict detected
    # across the alias boundary, which is exactly the documented limitation.
    e1 = list(g.get_edge_data("Acme Corp", "Seattle").values())[0]
    e2 = list(g.get_edge_data("ACME CORP.", "Austin").values())[0]
    assert e1["conflict_status"] == "sole"
    assert e2["conflict_status"] == "sole"


def test_confidence_keeps_the_higher_value_on_repeat_capture(mod, resource):
    res, path = resource
    res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp", confidence=0.6)
    res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp", confidence=0.9)
    res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp", confidence=0.2)
    g = _load_graph(mod, path)
    edge = list(g.get_edge_data("Alice", "Acme Corp").values())[0]
    assert edge["confidence"] == 0.9


def test_component_rejects_sql_tables_provider_at_build_time(mod):
    with pytest.raises(Exception):
        mod.KnowledgeGraphCaptureServerComponent.model_validate({"provider": "sql_tables"})


def test_component_neo4j_requires_uri(mod):
    import dagster as dg
    comp = mod.KnowledgeGraphCaptureServerComponent(provider="neo4j")
    with pytest.raises(ValueError, match="uri"):
        comp.build_defs(context=None)


def test_competing_objects_json_serializable_for_neo4j_style_storage(mod, resource):
    """competing_objects must be JSON-encodable (neo4j/falkordb properties can't hold a list of
    maps directly -- see _capture_graph_query, which json.dumps it)."""
    res, path = resource
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")
    out = res.capture_triple(subject="Acme Corp", relation="headquarters", object="Austin")
    json.dumps(out["competing_objects"])  # must not raise


# ─── entity_schema (user-declared, enforced fields per entity type) ───────────────────────

def _entity_schema():
    return {
        "Hypothesis": {"fields": {
            "confidence_level": {"type": "enum", "values": ["low", "medium", "high"]},
            "domain": {"type": "string", "required": True},
        }},
    }


@pytest.fixture()
def resource_with_schema(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    return mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, entity_schema=_entity_schema()), path


def test_capture_without_entity_schema_is_byte_identical_to_today(mod, resource):
    """Backward compatibility: no entity_schema configured -> capture_triple's result shape and
    the persisted node's `fields` default to {} exactly as before (fields support added nothing
    unasked-for)."""
    res, path = resource
    out = res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")
    assert set(out.keys()) == {"written", "conflict_status", "timestamp_basis", "competing_objects", "node_count", "edge_count"}
    g = _load_graph(mod, path)
    assert g.nodes["Acme Corp"]["fields"] == {}


def test_capture_validates_and_persists_entity_schema_fields(mod, resource_with_schema):
    res, path = resource_with_schema
    out = res.capture_triple(
        subject="Hyp1", relation="supported_by", object="Evi1", subject_type="Hypothesis",
        subject_fields={"confidence_level": "high", "domain": "biology"},
    )
    assert out["written"] is True
    g = _load_graph(mod, path)
    assert g.nodes["Hyp1"]["fields"] == {"confidence_level": "high", "domain": "biology"}


def test_capture_required_field_missing_drop_field_default_keeps_capture(mod, resource_with_schema):
    res, path = resource_with_schema
    out = res.capture_triple(subject="Hyp1", relation="r", object="ObjX", subject_type="Hypothesis",
                              subject_fields={"confidence_level": "high"})  # domain (required) missing
    assert out["written"] is True
    g = _load_graph(mod, path)
    assert g.nodes["Hyp1"]["fields"] == {"confidence_level": "high"}  # just the bad field dropped


def test_capture_required_field_missing_fail_rejects_whole_capture(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, entity_schema=_entity_schema(), on_invalid_field="fail")
    out = res.capture_triple(subject="Hyp1", relation="r", object="ObjX", subject_type="Hypothesis")
    assert "error" in out
    g = _load_graph(mod, path)
    assert not g.has_node("Hyp1")  # nothing written


def test_capture_closed_vocabulary_rejects_undeclared_type(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, entity_schema=_entity_schema(), closed_vocabulary=True)
    out = res.capture_triple(subject="EntX", relation="r", object="EntY", subject_type="RandomUndeclared", object_type="AlsoUndeclared")
    assert "error" in out
    g = _load_graph(mod, path)
    assert not g.has_node("EntX")


def test_capture_second_capture_does_not_clobber_already_persisted_field(mod, resource_with_schema):
    res, path = resource_with_schema
    res.capture_triple(subject="Hyp1", relation="r", object="ObjX", subject_type="Hypothesis",
                        subject_fields={"domain": "biology"})
    res.capture_triple(subject="Hyp1", relation="r", object="ObjY", subject_type="Hypothesis",
                        subject_fields={"domain": "chemistry", "confidence_level": "high"})
    g = _load_graph(mod, path)
    assert g.nodes["Hyp1"]["fields"] == {"domain": "biology", "confidence_level": "high"}  # domain NOT clobbered


# ─── lens (narrows entity_schema to a declared type subset) ────────────────────────────────

def _lens_schema():
    return {
        "Hypothesis": {"fields": {"domain": {"type": "string", "required": True}}},
        "Evidence": {"fields": {"strength": {"type": "number"}}},
    }


def test_lens_requires_entity_schema(mod, tmp_path):
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=str(tmp_path / "kg.json"))
    out = res.capture_triple(subject="A", relation="r", object="B", subject_type="Hypothesis", object_type="Evidence", lens="research")
    assert "error" in out and "entity_schema" in out["error"]


def test_lens_must_be_a_declared_key(mod, tmp_path):
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=str(tmp_path / "kg.json"), entity_schema=_lens_schema(), lenses={"research": ["Hypothesis", "Evidence"]})
    out = res.capture_triple(subject="A", relation="r", object="B", subject_type="Hypothesis", object_type="Evidence", lens="nope")
    assert "error" in out and "nope" in out["error"]


def test_lens_rejects_a_type_outside_its_subset(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, entity_schema=_lens_schema(), lenses={"hyp_only": ["Hypothesis"]})
    out = res.capture_triple(subject="A", relation="r", object="B", subject_type="Hypothesis", object_type="Evidence", lens="hyp_only")
    assert "error" in out
    g = mod._build_networkx_graph(path)
    assert not g.has_node("A")  # nothing written -- closed-vocabulary-style rejection


def test_lens_accepts_types_within_its_subset_and_validates_their_fields(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, entity_schema=_lens_schema(), lenses={"research": ["Hypothesis", "Evidence"]})
    out = res.capture_triple(subject="Hyp1", relation="tested_by", object="Ev1", subject_type="Hypothesis", object_type="Evidence",
                              subject_fields={"domain": "biology"}, object_fields={"strength": 0.8}, lens="research")
    assert out["written"] is True
    g = mod._build_networkx_graph(path)
    assert g.nodes["Hyp1"]["fields"] == {"domain": "biology"}
    assert g.nodes["Ev1"]["fields"] == {"strength": 0.8}


def test_component_build_defs_rejects_lens_referencing_undeclared_type(mod):
    comp = mod.KnowledgeGraphCaptureServerComponent(entity_schema=_lens_schema(), lenses={"bad": ["NotAType"]})
    with pytest.raises(ValueError, match="NotAType"):
        comp.build_defs(context=None)


def test_component_build_defs_rejects_lens_without_entity_schema(mod):
    comp = mod.KnowledgeGraphCaptureServerComponent(lenses={"research": ["Hypothesis"]})
    with pytest.raises(ValueError, match="entity_schema"):
        comp.build_defs(context=None)


# ─── capture_text (live, single-call structuring) ──────────────────────────────────────────

def test_capture_text_requires_model(mod, tmp_path):
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=str(tmp_path / "kg.json"))
    out = res.capture_text("Acme Corp is headquartered in Seattle.")
    assert "error" in out and "model" in out["error"]


def test_capture_text_extracts_and_writes_multiple_triples(mod, tmp_path, monkeypatch):
    import litellm
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, model="gpt-4o-mini")
    payload = [
        {"subject": "Acme Corp", "relation": "headquarters", "object": "Seattle", "confidence": 0.9, "evidence": "e1"},
        {"subject": "Acme Corp", "relation": "founded_by", "object": "Jane Doe", "confidence": 0.8, "evidence": "e2"},
    ]
    monkeypatch.setattr(litellm, "completion", lambda **kwargs: _FakeResponse(json.dumps(payload)))
    out = res.capture_text("Acme Corp, headquartered in Seattle, was founded by Jane Doe.")
    assert out["triples_extracted"] == 2
    assert out["triples_written"] == 2
    assert out["triples_errored"] == 0
    g = mod._build_networkx_graph(path)
    assert g.has_edge("Acme Corp", "Seattle")
    assert g.has_edge("Acme Corp", "Jane Doe")


def test_capture_text_min_confidence_skips_low_confidence_triples(mod, tmp_path, monkeypatch):
    import litellm
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, model="gpt-4o-mini")
    payload = [{"subject": "A", "relation": "r", "object": "B", "confidence": 0.1}]
    monkeypatch.setattr(litellm, "completion", lambda **kwargs: _FakeResponse(json.dumps(payload)))
    out = res.capture_text("some text", min_confidence=0.5)
    assert out["triples_extracted"] == 1
    assert out["triples_written"] == 0
    assert out["triples_skipped"] == 1


def test_capture_text_entity_filter_basic_drops_noisy_entities(mod, tmp_path, monkeypatch):
    import litellm
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, model="gpt-4o-mini")
    payload = [{"subject": "it", "relation": "r", "object": "B", "confidence": 0.9}]
    monkeypatch.setattr(litellm, "completion", lambda **kwargs: _FakeResponse(json.dumps(payload)))
    out = res.capture_text("some text")
    assert out["triples_written"] == 0
    assert out["triples_skipped"] == 1


def test_capture_text_with_lens_restricts_extraction_schema(mod, tmp_path, monkeypatch):
    import litellm
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(
        provider="networkx", path=path, model="gpt-4o-mini",
        entity_schema=_lens_schema(), lenses={"hyp_only": ["Hypothesis"]},
    )
    seen = {}

    def fake_completion(**kwargs):
        seen["prompt"] = kwargs["messages"][0]["content"]
        return _FakeResponse(json.dumps([{"subject": "Ev1", "relation": "r", "object": "Hyp1", "subject_type": "Evidence", "object_type": "Hypothesis"}]))

    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = res.capture_text("text", lens="hyp_only")
    assert "Hypothesis" in seen["prompt"]
    assert "Evidence" not in seen["prompt"]  # the prompt's own schema hint is narrowed to the lens
    # Evidence isn't in the lens -> closed-vocabulary rejection of this triple (subject_type=Evidence)
    assert out["triples_written"] == 0
    assert "error" in out["results"][0]


def test_capture_text_bad_lens_returns_error_without_calling_the_model(mod, tmp_path, monkeypatch):
    import litellm
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, model="gpt-4o-mini", entity_schema=_lens_schema(), lenses={"research": ["Hypothesis"]})
    called = []
    monkeypatch.setattr(litellm, "completion", lambda **kwargs: called.append(1) or _FakeResponse("[]"))
    out = res.capture_text("text", lens="nope")
    assert "error" in out
    assert not called


# ─── auto-discovery (z-score-against-own-pool; see _zscores' own docstring) ────────────────

def test_zscores_single_candidate_pool_is_always_zero(mod):
    assert mod._zscores({"a": 0.9}) == {"a": 0.0}


def test_zscores_zero_variance_pool_is_all_zero(mod):
    assert mod._zscores({"a": 0.5, "b": 0.5, "c": 0.5}) == {"a": 0.0, "b": 0.0, "c": 0.0}


def test_zscores_standardizes_against_the_pool(mod):
    z = mod._zscores({"a": 0.9, "b": 0.5, "c": 0.1})
    assert z["a"] > 0 > z["c"]
    assert z["b"] == pytest.approx(0.0, abs=1e-9)


def _seed_graph_for_discovery(mod, path, *, with_neighbor_overlap=False):
    g = __import__("networkx").MultiDiGraph()
    g.add_node("NewThing", type=None, aliases=["NewThing"], mention_count=1, fields={})
    g.add_node("CloseMatch", type=None, aliases=["CloseMatch"], mention_count=1, fields={})
    g.add_node("FarMatch", type=None, aliases=["FarMatch"], mention_count=1, fields={})
    g.add_node("Unrelated", type=None, aliases=["Unrelated"], mention_count=1, fields={})
    if with_neighbor_overlap:
        g.add_node("SharedNeighbor", type=None, aliases=["SharedNeighbor"], mention_count=1, fields={})
        g.add_edge("NewThing", "SharedNeighbor", relation="relates_to", mention_count=1)
        g.add_edge("CloseMatch", "SharedNeighbor", relation="relates_to", mention_count=1)
    data = __import__("networkx").node_link_data(g, edges="edges")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)


def _patch_fixed_embeddings(monkeypatch, mod, vectors: dict):
    """vectors: {name: [float, ...]}. _embed_texts is patched to return each requested name's
    vector in order, so _cosine's real math still runs against controlled inputs -- same
    pattern knowledge_graph_builder's own resolve tests use for _embed_texts/_cosine."""
    def fake_embed(texts, provider, model, api_key_env_var):
        return [vectors[t] for t in texts]
    monkeypatch.setattr(mod, "_embed_texts", fake_embed)


def test_auto_discover_embedding_channel_admits_a_close_match_above_z_floor(mod, tmp_path, monkeypatch):
    path = str(tmp_path / "kg.json")
    _seed_graph_for_discovery(mod, path)
    _patch_fixed_embeddings(monkeypatch, mod, {
        "NewThing": [1.0, 0.0], "CloseMatch": [0.99, 0.01], "FarMatch": [0.7, 0.3], "Unrelated": [0.0, 1.0],
    })
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, auto_discover=True, auto_link_z_min=0.5)
    out = res._run_auto_discovery("NewThing", None)
    linked_names = {c["other"] for c in out["linked"]}
    assert "CloseMatch" in linked_names
    assert "Unrelated" not in linked_names
    g = mod._build_networkx_graph(path)
    assert g.has_edge("NewThing", "CloseMatch")
    edge = list(g.get_edge_data("NewThing", "CloseMatch").values())[0]
    assert edge["method"] == "auto-discovered"
    assert edge["channel"] == "embedding"


def test_auto_discover_shared_neighbor_channel(mod, tmp_path, monkeypatch):
    path = str(tmp_path / "kg.json")
    _seed_graph_for_discovery(mod, path, with_neighbor_overlap=True)
    # No embedding similarity signal at all (below min_similarity for everyone) -- isolates the
    # shared-neighbor channel. Only one candidate (CloseMatch) is generated at all, and a
    # singleton pool always standardizes to z=0 (see _zscores) -- auto_link_z_min must be <= 0
    # for a lone candidate to ever admit, which is itself correct, intended behavior: a
    # candidate can't "stand out from its own pool" when it IS the whole pool.
    _patch_fixed_embeddings(monkeypatch, mod, {
        "NewThing": [1.0, 0.0], "CloseMatch": [0.0, 1.0], "FarMatch": [0.0, 1.0],
        "Unrelated": [0.0, 1.0], "SharedNeighbor": [0.0, 1.0],
    })
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, auto_discover=True, auto_link_z_min=-1.0, auto_link_min_similarity=0.99)
    out = res._run_auto_discovery("NewThing", None)
    linked_names = {c["other"] for c in out["linked"]}
    assert "CloseMatch" in linked_names  # shares "SharedNeighbor" with NewThing
    assert "FarMatch" not in linked_names
    for c in out["linked"]:
        if c["other"] == "CloseMatch":
            assert c["source"] == "neighbor"


def test_auto_discover_path_redundancy_skips_already_connected_candidate(mod, tmp_path, monkeypatch):
    path = str(tmp_path / "kg.json")
    _seed_graph_for_discovery(mod, path, with_neighbor_overlap=True)
    _patch_fixed_embeddings(monkeypatch, mod, {
        "NewThing": [1.0, 0.0], "CloseMatch": [0.99, 0.01], "FarMatch": [0.0, 1.0],
        "Unrelated": [0.0, 1.0], "SharedNeighbor": [1.0, 0.0],
    })
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, auto_discover=True, auto_link_z_min=0.5)
    # SharedNeighbor is already directly connected to NewThing -- must never be (re-)linked,
    # even though its embedding similarity is a perfect match.
    out = res._run_auto_discovery("NewThing", None)
    all_candidates = {c["other"] for c in out["linked"] + out["suggested_links"]}
    assert "SharedNeighbor" not in all_candidates


def test_auto_discover_cap_trims_excess_admits_by_worst_z_first(mod, tmp_path, monkeypatch):
    path = str(tmp_path / "kg.json")
    g = __import__("networkx").MultiDiGraph()
    g.add_node("NewThing", type=None, aliases=["NewThing"], mention_count=1, fields={})
    vectors = {"NewThing": [1.0, 0.0]}
    for i in range(5):
        name = f"Match{i}"
        g.add_node(name, type=None, aliases=[name], mention_count=1, fields={})
        # Decreasing similarity so each candidate gets a distinct, ordered z-score.
        vectors[name] = [1.0 - (i + 1) * 0.05, (i + 1) * 0.05]
    data = __import__("networkx").node_link_data(g, edges="edges")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)
    monkeypatch.setattr(mod, "_embed_texts", lambda texts, provider, model, api_key_env_var: [vectors[t] for t in texts])
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, auto_discover=True, auto_link_z_min=-10.0, auto_link_max_links=2, auto_link_min_similarity=0.0)
    out = res._run_auto_discovery("NewThing", None)
    assert len(out["linked"]) == 2
    # the best two (Match0, Match1 -- highest similarity) are admitted; the rest suggested.
    assert {c["other"] for c in out["linked"]} == {"Match0", "Match1"}
    assert out["dropped_count"] + len(out["linked"]) + len(out["suggested_links"]) == 5


def test_auto_discover_runs_only_for_brand_new_nodes(mod, tmp_path, monkeypatch):
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, auto_discover=True)
    res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp")  # both new
    out = res.capture_triple(subject="Alice", relation="works_at", object="Acme Corp")  # repeat -- neither new
    assert out["auto_discovery"] == {}


@requires_sentence_transformers
def test_auto_discover_with_real_embeddings_end_to_end(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    g = __import__("networkx").MultiDiGraph()
    g.add_node("Snowflake", type="ORG", aliases=["Snowflake"], mention_count=3, fields={})
    g.add_node("Pizza Recipe", type=None, aliases=["Pizza Recipe"], mention_count=1, fields={})
    data = __import__("networkx").node_link_data(g, edges="edges")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path, auto_discover=True, auto_link_z_min=0.3, auto_link_min_similarity=0.1)
    out = res.capture_triple(subject="Databricks", relation="competes_with", object="Snowflake", subject_type="ORG")
    # Databricks (brand-new) is semantically much closer to "Snowflake" than to "Pizza Recipe" --
    # real embeddings should reflect that, whatever the exact score.
    discovery = out["auto_discovery"].get("Databricks", {})
    linked_or_suggested = {c["other"] for c in discovery.get("linked", []) + discovery.get("suggested_links", [])}
    assert "Pizza Recipe" not in linked_or_suggested


# ─── per-mention timestamp tracking (timestamp_basis, 'current'/'superseded') ──────────────

def test_timestamps_accumulate_and_default_to_mention_count_without_valid_at(resource):
    """No valid_at anywhere -> every capture still gets a wall-clock timestamp stored (for
    provenance/future batch use), but ranking stays mention-count-based -- a bare wall-clock
    'now' is not a meaningful recency signal on its own (two captures a millisecond apart
    aren't 'one is more current')."""
    res, path = resource
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle")
    out = res.capture_triple(subject="Acme Corp", relation="headquarters", object="Austin")
    assert out["conflict_status"] == "minority"
    assert out["timestamp_basis"] == "mention_count"
    mod_ = __import__("networkx")
    g = mod_.node_link_graph(json.load(open(path, encoding="utf-8")), directed=True, multigraph=True, edges="edges")
    seattle_edge = list(g.get_edge_data("Acme Corp", "Seattle").values())[0]
    austin_edge = list(g.get_edge_data("Acme Corp", "Austin").values())[0]
    assert len(seattle_edge["timestamps"]) == 2  # one per mention, even with no valid_at given
    assert len(austin_edge["timestamps"]) == 1


def test_explicit_valid_at_produces_current_superseded_by_recency(resource):
    res, path = resource
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle", valid_at="2024-01-01T00:00:00+00:00")
    res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle", valid_at="2024-01-01T00:00:00+00:00")
    out = res.capture_triple(subject="Acme Corp", relation="headquarters", object="Austin", valid_at="2024-06-01T00:00:00+00:00")
    # Austin has fewer mentions (1 vs 2) but a later valid_at -- recency wins over mention_count
    # once an explicit valid_at is supplied.
    assert out["conflict_status"] == "current"
    assert out["timestamp_basis"] == "recency"
    assert out["competing_objects"][0]["status"] == "superseded"


def test_invalid_valid_at_is_rejected(resource):
    res, _ = resource
    out = res.capture_triple(subject="Acme Corp", relation="headquarters", object="Seattle", valid_at="not-a-timestamp")
    assert "error" in out


def test_old_edge_with_no_timestamps_key_does_not_crash(mod, tmp_path):
    """Backward compatibility: an edge written before this feature existed has no `timestamps`
    key at all -- a capture into that group must not crash, and (since not every object in the
    group has one) must fall back to mention_count rather than silently erroring."""
    path = str(tmp_path / "kg.json")
    g = nx.MultiDiGraph()
    g.add_node("Acme Corp", type="ORG", aliases=["Acme Corp"], mention_count=1, fields={})
    g.add_node("Seattle", type=None, aliases=["Seattle"], mention_count=1, fields={})
    g.add_edge("Acme Corp", "Seattle", relation="headquarters", confidence=None, mention_count=3,
               chunk_ids=[], source_ids=[], content_hashes=[], evidences=[],
               conflict_group_id=None, conflict_status=None, competing_objects=None)  # no "timestamps" key
    with open(path, "w", encoding="utf-8") as f:
        json.dump(nx.node_link_data(g, edges="edges"), f)
    res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=path)
    out = res.capture_triple(subject="Acme Corp", relation="headquarters", object="Austin", valid_at="2024-01-01T00:00:00+00:00")
    assert out["conflict_status"] == "minority"
    assert out["timestamp_basis"] == "mention_count"


# ─── optional embedding-based entity resolution (opt-in, off by default) ───────────────────

def test_exact_match_behavior_is_unchanged_when_embedding_threshold_unset(resource):
    res, _ = resource
    res.capture_triple(subject="Acme Corp", relation="employs", object="Alice", subject_type="ORG")
    out = res.capture_triple(subject="Acme Corporation", relation="employs", object="Bob", subject_type="ORG")
    # No exact match for "Acme Corporation" and embedding resolution is off -> a brand-new node,
    # not merged into "Acme Corp".
    assert out["node_count"] == 4  # Acme Corp, Alice, Acme Corporation, Bob -- NOT merged


@requires_sentence_transformers
def test_embedding_similarity_threshold_merges_near_duplicate_into_existing_node(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    res = mod.KnowledgeGraphCaptureResource(
        provider="networkx", path=path, embedding_similarity_threshold=0.5,
    )
    res.capture_triple(subject="International Business Machines", relation="employs", object="Alice", subject_type="ORG")
    out = res.capture_triple(subject="IBM", relation="employs", object="Bob", subject_type="ORG")
    assert out["node_count"] == 3  # merged into the existing "International Business Machines" node, not a 4th
    g = _load_graph(mod, path)
    assert g.has_node("International Business Machines")
    assert not g.has_node("IBM")
    assert "IBM" in g.nodes["International Business Machines"]["aliases"]


@requires_sentence_transformers
def test_max_entities_for_embedding_resolve_falls_back_to_exact_match(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    # A strict threshold so "Other Org" (capture #2) does NOT accidentally merge with
    # "International Business Machines" on its own merits -- this test is about the CAP forcing
    # a fallback regardless of similarity, not about the threshold itself being lenient.
    res = mod.KnowledgeGraphCaptureResource(
        provider="networkx", path=path, embedding_similarity_threshold=0.95, max_entities_for_embedding_resolve=1,
    )
    res.capture_triple(subject="International Business Machines", relation="employs", object="Alice", subject_type="ORG")
    res.capture_triple(subject="Other Org", relation="employs", object="Carol", subject_type="ORG")  # 2nd same-type candidate -> over the cap
    out = res.capture_triple(subject="IBM", relation="employs", object="Bob", subject_type="ORG")
    assert out["node_count"] == 6  # cap exceeded -> exact-match-only fallback -> IBM is a new node
