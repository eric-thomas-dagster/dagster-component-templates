"""Committed tests for KnowledgeGraphCaptureServerComponent. Real networkx throughout -- no
mocking (no LLM/paid call is involved in a capture)."""
import json

import networkx as nx
import pytest

from .conftest import load_component_module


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
        "written": True, "conflict_status": "sole", "competing_objects": [],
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
    assert set(out.keys()) == {"written", "conflict_status", "competing_objects", "node_count", "edge_count"}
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
