"""Committed tests for KnowledgeGraphBuilderComponent. Real pandas/networkx throughout;
litellm.completion is monkeypatched (the only paid call) rather than hitting a real model.
sentence_transformers is exercised for real (skipped if not installed, same convention as
context_engineering_pipeline's own tests) since it's free/local."""
import json
import os

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module, requires_duckdb, requires_sqlglot

CLS = "KnowledgeGraphBuilderComponent"


@pytest.fixture()
def mod():
    return load_component_module()


def _sentence_transformers_available() -> bool:
    try:
        import sentence_transformers  # noqa: F401
        return True
    except ImportError:
        return False


requires_sentence_transformers = pytest.mark.skipif(not _sentence_transformers_available(), reason="sentence-transformers not installed")


def _rdflib_available() -> bool:
    try:
        import rdflib  # noqa: F401
        return True
    except ImportError:
        return False


requires_rdflib = pytest.mark.skipif(not _rdflib_available(), reason="rdflib not installed")


class _FakeChoice:
    def __init__(self, content):
        self.message = type("M", (), {"content": content})()


class _FakeResponse:
    def __init__(self, content):
        self.choices = [_FakeChoice(content)]


# ─── chunk ──────────────────────────────────────────────────────────────────

def test_chunk_produces_expected_columns_and_stable_hash(mod):
    df = pd.DataFrame({"doc_id": ["d1"], "body": ["Sentence one. Sentence two. Sentence three."]})
    out = mod._do_chunk(df, {"chunk_size": 20, "chunk_overlap": 5}, "doc_id", "body", [], _Logger())
    assert len(out) >= 1
    assert set(["doc_id", "chunk_id", "chunk_index", "total_chunks", "chunk_text", "content_hash"]) <= set(out.columns)
    assert out.iloc[0]["content_hash"] == mod._sha256(out.iloc[0]["chunk_text"])


def test_chunk_overlap_must_be_smaller_than_chunk_size(mod):
    df = pd.DataFrame({"doc_id": ["d1"], "body": ["text"]})
    with pytest.raises(ValueError, match="chunk_overlap"):
        mod._do_chunk(df, {"chunk_size": 10, "chunk_overlap": 10}, "doc_id", "body", [], _Logger())


# ─── extract (llm) ──────────────────────────────────────────────────────────

class _Logger:
    class log:
        @staticmethod
        def warning(msg):
            pass

        @staticmethod
        def info(msg):
            pass


def _chunk_df():
    return pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "d1_0", "content_hash": "hashA", "chunk_text": "Alice works at Acme Corp."},
        {"doc_id": "d1", "chunk_id": "d1_1", "content_hash": "hashB", "chunk_text": "Bob founded Beta Inc."},
    ])


def test_extract_llm_parses_json_array_and_respects_min_confidence(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        if "Alice" in messages[0]["content"]:
            payload = [
                {"subject": "Alice", "subject_type": "PERSON", "relation": "works_at", "object": "Acme Corp",
                 "object_type": "ORG", "confidence": 0.9, "evidence": "Alice works at Acme Corp."},
                {"subject": "Alice", "subject_type": "PERSON", "relation": "maybe_knows", "object": "Someone",
                 "object_type": "PERSON", "confidence": 0.1, "evidence": "n/a"},
            ]
        else:
            payload = [{"subject": "Bob", "subject_type": "PERSON", "relation": "founded", "object": "Beta Inc",
                        "object_type": "ORG", "confidence": 0.95, "evidence": "Bob founded Beta Inc."}]
        return _FakeResponse(json.dumps(payload))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "min_confidence": 0.5}, "doc_id", _Logger())
    assert len(out) == 2  # the 0.1-confidence triple is filtered out
    assert set(out["subject"]) == {"Alice", "Bob"}
    assert out.iloc[0]["chunk_id"] == "d1_0"


def test_extract_llm_requires_model(mod):
    with pytest.raises(ValueError, match="requires `model`"):
        mod._do_extract(_chunk_df(), {"method": "llm"}, "doc_id", _Logger())


def test_extract_llm_skips_failing_chunk_without_crashing_run(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        if "Alice" in messages[0]["content"]:
            raise RuntimeError("rate limited")
        return _FakeResponse(json.dumps([{"subject": "Bob", "relation": "founded", "object": "Beta Inc"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_chunk_df(), {"method": "llm", "model": "gpt-4o-mini"}, "doc_id", _Logger())
    assert len(out) == 1
    assert out.iloc[0]["subject"] == "Bob"


def test_extract_method_must_be_llm_or_spacy(mod):
    with pytest.raises(ValueError, match="method must be"):
        mod._do_extract(_chunk_df(), {"method": "bogus"}, "doc_id", _Logger())


def test_extract_spacy_raises_clear_import_error_when_spacy_missing(mod):
    with pytest.raises(ImportError, match="pip install spacy"):
        mod._do_extract(_chunk_df(), {"method": "spacy"}, "doc_id", _Logger())


# ─── extract: entity_schema (user-declared, enforced fields per entity type) ───────────────

def _single_chunk_df():
    """Single row -- unlike _chunk_df()'s 2 rows, so a non-branching fake_completion is called
    exactly once per test, keeping violation/row counts deterministic."""
    return pd.DataFrame([{"doc_id": "d1", "chunk_id": "d1_0", "content_hash": "hashA", "chunk_text": "Some hypothesis text."}])


def _entity_schema():
    return {
        "Hypothesis": {"fields": {
            "confidence_level": {"type": "enum", "values": ["low", "medium", "high"]},
            "domain": {"type": "string", "required": True},
        }},
        "Evidence": {"fields": {
            "source_url": {"type": "string"},
            "strength": {"type": "number"},
        }},
    }


def test_extract_llm_entity_schema_unset_is_byte_identical_to_today(mod, monkeypatch):
    """Critical backward-compat requirement: no entity_schema configured -> no new prompt text,
    no subject_fields/object_fields columns, filter_counts keeps its exact 3-key shape."""
    captured_prompts = []

    def fake_completion(model, messages, api_key, temperature, **_):
        captured_prompts.append(messages[0]["content"])
        return _FakeResponse(json.dumps([{"subject": "Alice", "relation": "works_at", "object": "Acme Corp", "confidence": 0.9, "evidence": "e"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "gpt-4o-mini"}, "doc_id", _Logger())
    assert "subject_fields" not in out.columns
    assert "object_fields" not in out.columns
    assert out.attrs["filter_counts"] == {"entities_filtered": 0, "triples_filtered": 0, "relations_filtered": 0}
    assert all("Declared types and fields" not in p for p in captured_prompts)


def test_extract_llm_entity_schema_validates_and_persists_fields(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        payload = [{
            "subject": "Hyp1", "subject_type": "Hypothesis", "relation": "supported_by", "object": "Evi1",
            "object_type": "Evidence", "confidence": 0.9, "evidence": "e",
            "subject_fields": {"confidence_level": "high", "domain": "biology"},
            "object_fields": {"source_url": "http://x", "strength": "7.5"},
        }]
        return _FakeResponse(json.dumps(payload))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "entity_schema": _entity_schema()}, "doc_id", _Logger())
    assert len(out) == 1
    assert out.iloc[0]["subject_fields"] == {"confidence_level": "high", "domain": "biology"}
    assert out.iloc[0]["object_fields"] == {"source_url": "http://x", "strength": 7.5}  # numeric string coerced
    assert out.attrs["filter_counts"]["schema_violations"] == 0


def test_extract_llm_entity_schema_undeclared_extra_field_silently_dropped(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        payload = [{
            "subject": "Hyp1", "subject_type": "Hypothesis", "relation": "r", "object": "ObjX", "object_type": "OTHER",
            "confidence": 0.9, "evidence": "e",
            "subject_fields": {"domain": "biology", "not_declared": "whatever"},
        }]
        return _FakeResponse(json.dumps(payload))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "entity_schema": _entity_schema()}, "doc_id", _Logger())
    assert out.iloc[0]["subject_fields"] == {"domain": "biology"}  # not_declared silently gone
    assert out.attrs["filter_counts"]["schema_violations"] == 0  # not a violation, just dropped


def test_extract_llm_entity_schema_required_field_missing_drop_field_default(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        payload = [{"subject": "Hyp1", "subject_type": "Hypothesis", "relation": "r", "object": "ObjX", "object_type": "OTHER",
                    "confidence": 0.9, "evidence": "e", "subject_fields": {"confidence_level": "high"}}]  # domain missing (required)
        return _FakeResponse(json.dumps(payload))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "entity_schema": _entity_schema()}, "doc_id", _Logger())
    assert len(out) == 1  # triple kept
    assert out.iloc[0]["subject_fields"] == {"confidence_level": "high"}  # just the bad field gone
    assert out.attrs["filter_counts"]["schema_violations"] == 1


def test_extract_llm_entity_schema_required_field_missing_drop_entity(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        return _FakeResponse(json.dumps([{"subject": "Hyp1", "subject_type": "Hypothesis", "relation": "r", "object": "ObjX",
                                           "object_type": "OTHER", "confidence": 0.9, "evidence": "e"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "entity_schema": _entity_schema(), "on_invalid_field": "drop_entity"}, "doc_id", _Logger())
    assert len(out) == 0
    assert out.attrs["filter_counts"]["schema_violations"] == 1


def test_extract_llm_entity_schema_required_field_missing_fail(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        return _FakeResponse(json.dumps([{"subject": "Hyp1", "subject_type": "Hypothesis", "relation": "r", "object": "ObjX",
                                           "object_type": "OTHER", "confidence": 0.9, "evidence": "e"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    with pytest.raises(ValueError, match="required field missing"):
        mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "entity_schema": _entity_schema(), "on_invalid_field": "fail"}, "doc_id", _Logger())


def test_extract_llm_entity_schema_enum_invalid_value_dropped(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        return _FakeResponse(json.dumps([{"subject": "Hyp1", "subject_type": "Hypothesis", "relation": "r", "object": "ObjX",
                                           "object_type": "OTHER", "confidence": 0.9, "evidence": "e",
                                           "subject_fields": {"confidence_level": "extremely-high", "domain": "biology"}}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "entity_schema": _entity_schema()}, "doc_id", _Logger())
    assert out.iloc[0]["subject_fields"] == {"domain": "biology"}  # invalid enum value dropped, domain kept
    assert out.attrs["filter_counts"]["schema_violations"] == 1


def test_extract_llm_closed_vocabulary_drops_undeclared_type(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        payload = [
            {"subject": "Hyp1", "subject_type": "Hypothesis", "relation": "r", "object": "Evi1", "object_type": "Evidence",
             "confidence": 0.9, "evidence": "e", "subject_fields": {"domain": "biology"}},
            {"subject": "EntX", "subject_type": "RandomUndeclaredType", "relation": "r", "object": "EntY", "object_type": "AlsoUndeclared",
             "confidence": 0.9, "evidence": "e"},
        ]
        return _FakeResponse(json.dumps(payload))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "entity_schema": _entity_schema(), "closed_vocabulary": True}, "doc_id", _Logger())
    assert len(out) == 1
    assert out.iloc[0]["subject"] == "Hyp1"
    assert out.attrs["filter_counts"]["schema_violations"] == 1


def test_extract_llm_closed_vocabulary_without_entity_schema_raises(mod):
    with pytest.raises(ValueError, match="closed_vocabulary=True requires entity_schema"):
        mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "x", "closed_vocabulary": True}, "doc_id", _Logger())


def test_extract_llm_entity_schema_requires_method_llm_not_spacy(mod):
    with pytest.raises(ValueError, match="entity_schema requires method='llm'"):
        mod._do_extract(_single_chunk_df(), {"method": "spacy", "entity_schema": _entity_schema()}, "doc_id", _Logger())


# ─── extract: lens (narrows entity_schema to a declared type subset) ──────────────────────

def test_extract_lens_requires_entity_schema(mod):
    with pytest.raises(ValueError, match="`lens` requires `entity_schema`"):
        mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "x", "lens": "research"}, "doc_id", _Logger())


def test_extract_lens_must_be_a_declared_key(mod):
    with pytest.raises(ValueError, match="not a declared key in `lenses`"):
        mod._do_extract(_single_chunk_df(), {
            "method": "llm", "model": "x", "entity_schema": _entity_schema(), "lens": "nope",
        }, "doc_id", _Logger())


def test_extract_lens_rejects_a_type_not_in_entity_schema(mod):
    with pytest.raises(ValueError, match="not declared in `entity_schema`"):
        mod._do_extract(_single_chunk_df(), {
            "method": "llm", "model": "x", "entity_schema": _entity_schema(),
            "lenses": {"bad": ["NotAType"]}, "lens": "bad",
        }, "doc_id", _Logger())


def test_extract_lens_narrows_prompt_and_acts_as_closed_vocabulary(mod, monkeypatch):
    captured_prompts = []

    def fake_completion(model, messages, api_key, temperature, **_):
        captured_prompts.append(messages[0]["content"])
        payload = [
            # Both endpoints in-lens (lens always acts as closed_vocabulary, so BOTH subject_type
            # and object_type must be declared keys, same as closed_vocabulary=True elsewhere) --
            # kept, fields validated against the (narrowed) schema.
            {"subject": "Hyp1", "subject_type": "Hypothesis", "relation": "r", "object": "Hyp2", "object_type": "Hypothesis",
             "confidence": 0.9, "evidence": "e", "subject_fields": {"domain": "biology"}, "object_fields": {"domain": "chemistry"}},
            # Out-of-lens type (Evidence is in entity_schema but not in this lens) -- dropped,
            # the same way closed_vocabulary drops an undeclared type.
            {"subject": "Evi1", "subject_type": "Evidence", "relation": "r", "object": "Hyp2", "object_type": "Hypothesis",
             "confidence": 0.9, "evidence": "e"},
        ]
        return _FakeResponse(json.dumps(payload))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_single_chunk_df(), {
        "method": "llm", "model": "gpt-4o-mini", "entity_schema": _entity_schema(),
        "lenses": {"hyp_only": ["Hypothesis"]}, "lens": "hyp_only",
    }, "doc_id", _Logger())
    assert len(out) == 1
    assert out.iloc[0]["subject"] == "Hyp1"
    assert "Hypothesis" in captured_prompts[0]
    assert "Evidence" not in captured_prompts[0]  # the prompt's schema hint is narrowed to the lens
    assert out.attrs["filter_counts"]["schema_violations"] == 1  # the Evidence triple's closed-vocabulary rejection


def test_extract_llm_on_invalid_field_must_be_a_valid_value(mod):
    with pytest.raises(ValueError, match="on_invalid_field must be"):
        mod._do_extract(_single_chunk_df(), {"method": "llm", "model": "x", "entity_schema": _entity_schema(), "on_invalid_field": "bogus"}, "doc_id", _Logger())


def test_validate_entity_fields_number_and_boolean_coercion(mod):
    schema = {"T": {"fields": {"n": {"type": "number"}, "b": {"type": "boolean"}}}}
    cleaned, violations = mod._validate_entity_fields("T", {"n": "3.5", "b": "TRUE"}, schema)
    assert cleaned == {"n": 3.5, "b": True}
    assert violations == []

    cleaned, violations = mod._validate_entity_fields("T", {"n": "not-a-number", "b": "maybe"}, schema)
    assert cleaned == {}
    assert len(violations) == 2


def test_validate_entity_fields_undeclared_type_is_a_no_op(mod):
    cleaned, violations = mod._validate_entity_fields("NotDeclared", {"anything": "goes"}, _entity_schema())
    assert cleaned == {} and violations == []


# ─── extract: entity_filter (noise reduction) ──────────────────────────────
# Real production evidence (docs.dagster.io, method='spacy', min_mentions: 2): the top
# "entities" by mention count were "you" (1766), "that" (1208), "we" (689), a zero-width
# space (631), "it" (492), "which" (468) -- pronouns/determiners/invisible characters, not
# real entities. entity_filter='basic' (default) drops these; 'none' restores old behavior.

def test_entity_text_is_noisy_catches_pronouns_zero_width_space_and_short_text(mod):
    assert mod._entity_text_is_noisy("you", 3) is True  # pronoun
    assert mod._entity_text_is_noisy("​", 3) is True  # zero-width space: no alphabetic char
    assert mod._entity_text_is_noisy("ab", 3) is True  # shorter than min_entity_chars
    assert mod._entity_text_is_noisy("", 3) is True
    assert mod._entity_text_is_noisy("   ", 3) is True
    assert mod._entity_text_is_noisy("Acme", 3) is False


class _FakeLexeme:
    def __init__(self, is_oov):
        self.is_oov = is_oov


class _FakeVocab:
    """Fakes just enough of spaCy's Vocab for _is_real_word: `len(vocab.vectors)` and
    `vocab[lemma].is_oov`."""
    def __init__(self, n_vectors, oov_lemmas=()):
        self.vectors = [None] * n_vectors
        self._oov_lemmas = set(oov_lemmas)

    def __getitem__(self, lemma):
        return _FakeLexeme(is_oov=lemma in self._oov_lemmas)


def test_is_real_word_requires_alphabetic_lemma(mod):
    assert mod._is_real_word("", _FakeVocab(0)) is False
    assert mod._is_real_word("123", _FakeVocab(0)) is False


def test_is_real_word_with_no_vectors_is_a_no_op(mod):
    # en_core_web_sm (this component's default spacy_model) ships with no word vectors --
    # is_oov is unreliable for it, so the check must not flag every lemma as fake.
    vocab = _FakeVocab(n_vectors=0)
    assert mod._is_real_word("dependencie", vocab) is True


def test_is_real_word_with_vectors_flags_oov_lemma(mod):
    vocab = _FakeVocab(n_vectors=1, oov_lemmas={"dependencie"})
    assert mod._is_real_word("dependencie", vocab) is False
    assert mod._is_real_word("dependency", vocab) is True


def test_extract_llm_entity_filter_basic_drops_pronoun_entities(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        payload = [
            {"subject": "you", "relation": "use", "object": "Acme Corp", "confidence": 0.9, "evidence": "e"},
            {"subject": "Alice", "relation": "works_at", "object": "Acme Corp", "confidence": 0.9, "evidence": "e"},
        ]
        return _FakeResponse(json.dumps(payload))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_chunk_df(), {"method": "llm", "model": "gpt-4o-mini"}, "doc_id", _Logger())
    assert set(out["subject"]) == {"Alice"}  # "you" dropped from both chunks
    assert out.attrs["filter_counts"] == {"entities_filtered": 2, "triples_filtered": 2, "relations_filtered": 0}


def test_extract_llm_entity_filter_none_keeps_pronoun_entities(mod, monkeypatch):
    def fake_completion(model, messages, api_key, temperature, **_):
        return _FakeResponse(json.dumps([{"subject": "you", "relation": "use", "object": "Acme Corp", "confidence": 0.9, "evidence": "e"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    out = mod._do_extract(_chunk_df(), {"method": "llm", "model": "gpt-4o-mini", "entity_filter": "none"}, "doc_id", _Logger())
    assert "you" in set(out["subject"])
    assert out.attrs["filter_counts"] == {"entities_filtered": 0, "triples_filtered": 0, "relations_filtered": 0}


def test_extract_llm_entity_filter_must_be_basic_or_none(mod):
    with pytest.raises(ValueError, match="entity_filter must be"):
        mod._do_extract(_chunk_df(), {"method": "llm", "model": "x", "entity_filter": "bogus"}, "doc_id", _Logger())


def test_resolve_min_mentions_never_sees_entities_the_extract_filter_already_dropped(mod, monkeypatch):
    """resolve's min_mentions is applied to extract's OUTPUT (a separate, later pipeline step
    reading the prior step's result), so a pronoun entity_filter='basic' drops at extract time
    never reaches resolve's mention-counting at all -- not even as a 1-mention entity that
    min_mentions=1 (the lowest possible threshold, which would keep everything with at least one
    mention) would otherwise have no reason to drop."""
    def fake_completion(model, messages, api_key, temperature, **_):
        payload = [
            {"subject": "you", "relation": "use", "object": "Acme Corp", "confidence": 0.9, "evidence": "e"},
            {"subject": "Alice", "relation": "works_at", "object": "Acme Corp", "confidence": 0.9, "evidence": "e"},
        ]
        return _FakeResponse(json.dumps(payload))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)
    extracted = mod._do_extract(_chunk_df(), {"method": "llm", "model": "gpt-4o-mini"}, "doc_id", _Logger())
    resolved = mod._do_resolve(extracted, {"min_mentions": 1}, _Logger())
    assert "you" not in resolved.attrs["entities"]
    assert set(resolved["subject"]) == {"Alice"}


class _FakeToken:
    """Fakes just enough of a spaCy Token for _extract_spacy_sentence: .text, .pos_, .dep_,
    .i (index in the sentence, used by _entity_span_at), .lemma_, .is_stop, and .children
    (iterated directly, not a real spaCy Children generator)."""
    def __init__(self, text, pos_, dep_, i, lemma_=None, is_stop=False, children=()):
        self.text = text
        self.pos_ = pos_
        self.dep_ = dep_
        self.i = i
        self.lemma_ = lemma_ if lemma_ is not None else text.lower()
        self.is_stop = is_stop
        self.children = list(children)


class _FakeSpan:
    """Fakes just enough of a spaCy entity Span for _extract_spacy_sentence: .text, .label_,
    .root (the span's syntactic head token), .start/.end (token index range)."""
    def __init__(self, text, label_, root, start, end):
        self.text = text
        self.label_ = label_
        self.root = root
        self.start = start
        self.end = end


class _FakeSent:
    def __init__(self, tokens, text):
        self._tokens = tokens
        self.text = text

    def __iter__(self):
        return iter(self._tokens)


def _pronoun_sentence():
    """'You use that.' -- a pronoun subject and a pronoun object, no named entities
    recognized (matches the real evidence: pronouns are extracted as raw dependency-parse
    children, never as spaCy NER spans, so they only ever reach this filter as raw tokens)."""
    subj = _FakeToken("You", pos_="PRON", dep_="nsubj", i=0, is_stop=True)
    verb = _FakeToken("use", pos_="VERB", dep_="ROOT", i=1, lemma_="use")
    obj = _FakeToken("that", pos_="PRON", dep_="dobj", i=2, is_stop=True)
    verb.children = [subj, obj]
    return _FakeSent([subj, verb, obj], "You use that.")


def test_extract_spacy_sentence_basic_filter_drops_pronoun_subject_and_object(mod):
    triples, entities_filtered, triples_filtered, relations_filtered = mod._extract_spacy_sentence(_pronoun_sentence(), ents=[], entity_filter="basic")
    assert triples == []
    assert entities_filtered == 2
    assert triples_filtered == 1
    assert relations_filtered == 0


def test_extract_spacy_sentence_none_filter_keeps_pronoun_nodes(mod):
    triples, entities_filtered, triples_filtered, relations_filtered = mod._extract_spacy_sentence(_pronoun_sentence(), ents=[], entity_filter="none")
    assert len(triples) == 1
    assert triples[0]["subject"] == "You"
    assert triples[0]["object"] == "that"
    assert entities_filtered == 0
    assert triples_filtered == 0
    assert relations_filtered == 0


def _real_entity_sentence():
    """'Dagster orchestrates pipelines.' -- a PROPN subject and a NOUN object, both real
    entities entity_filter='basic' must keep."""
    subj = _FakeToken("Dagster", pos_="PROPN", dep_="nsubj", i=0)
    verb = _FakeToken("orchestrates", pos_="VERB", dep_="ROOT", i=1, lemma_="orchestrate")
    obj = _FakeToken("pipelines", pos_="NOUN", dep_="dobj", i=2)
    verb.children = [subj, obj]
    return _FakeSent([subj, verb, obj], "Dagster orchestrates pipelines.")


def test_extract_spacy_sentence_basic_filter_keeps_propn_and_noun_entities(mod):
    triples, entities_filtered, triples_filtered, relations_filtered = mod._extract_spacy_sentence(_real_entity_sentence(), ents=[], entity_filter="basic")
    assert len(triples) == 1
    assert triples[0]["subject"] == "Dagster"
    assert triples[0]["object"] == "pipelines"
    assert entities_filtered == 0
    assert triples_filtered == 0
    assert relations_filtered == 0
    # A4: no NER recognition for either -> typed from POS via the default entity_type_map.
    assert triples[0]["subject_type"] == "product"   # PROPN
    assert triples[0]["object_type"] == "concept"    # NOUN


def test_extract_spacy_sentence_basic_filter_checks_entity_span_root_pos(mod):
    """When spaCy's NER recognizes a multi-token span ("Acme Corp"), the POS check applies
    to the span's root token (its syntactic head), not the raw dependency-parse child token
    the span happened to be found at."""
    root_tok = _FakeToken("Corp", pos_="PROPN", dep_="ROOT", i=2)
    raw_obj_tok = _FakeToken("Acme", pos_="PROPN", dep_="dobj", i=1)
    span = _FakeSpan("Acme Corp", "ORG", root=root_tok, start=1, end=3)
    subj = _FakeToken("Alice", pos_="PROPN", dep_="nsubj", i=0)
    verb = _FakeToken("founded", pos_="VERB", dep_="ROOT", i=3, lemma_="found")
    verb.children = [subj, raw_obj_tok]
    sent = _FakeSent([subj, verb, raw_obj_tok], "Alice founded Acme Corp.")
    triples, entities_filtered, triples_filtered, relations_filtered = mod._extract_spacy_sentence(sent, ents=[span], entity_filter="basic")
    assert len(triples) == 1
    assert triples[0]["object"] == "Acme Corp"
    assert triples[0]["object_type"] == "ORG"  # NER label wins over the POS-based type map
    assert triples[0]["subject_type"] == "product"  # Alice: PROPN, no NER recognition here
    assert entities_filtered == 0


def test_extract_spacy_sentence_uses_surface_form_when_lemma_is_not_a_real_word(mod):
    """Real production evidence: spaCy's lemmatizer sometimes produces a non-word
    ("dependencie", "instal", "partition" clipped from a bare verb form). The OLD behavior
    dropped the whole triple for this; the fix is to fall back to the verb's own surface form
    instead -- the triple survives, just without a (possibly wrong) lemma."""
    vocab = _FakeVocab(n_vectors=1, oov_lemmas={"orchestrix"})
    sent = _real_entity_sentence()
    sent._tokens[1].lemma_ = "orchestrix"  # a lemmatizer artifact, not a real word
    triples, entities_filtered, triples_filtered, relations_filtered = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic", vocab=vocab)
    assert len(triples) == 1
    assert triples[0]["relation"] == "orchestrates"  # surface form, lowercased -- not "orchestrix"
    assert triples_filtered == 0
    assert relations_filtered == 0


def test_extract_spacy_sentence_fixes_the_ies_to_ie_lemma_artifact(mod):
    """Real production evidence on en_core_web_sm (no word vectors -- _is_real_word is a
    documented no-op there): a noun like "dependencies" whose dependency role got it parsed as
    this sentence's verb (pos_="VERB" is what gets a token here at all -- see
    _extract_spacy_sentence's own filter) is lemmatized with the wrong suffix rule ("-ies" ->
    "-ie" instead of the correct "-ies" -> "-y"). Fixed to "dependency", not the bare artifact or
    the (plural) raw surface form."""
    vocab = _FakeVocab(0)  # en_core_web_sm: no vectors, _is_real_word is a no-op either way
    sent = _real_entity_sentence()
    sent._tokens[1].text = "dependencies"
    sent._tokens[1].lemma_ = "dependencie"   # the lemmatizer artifact
    triples, entities_filtered, triples_filtered, relations_filtered = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic", vocab=vocab)
    assert len(triples) == 1
    assert triples[0]["relation"] == "dependency"
    assert triples_filtered == 0
    assert relations_filtered == 0


def test_extract_spacy_sentence_keeps_genuine_short_ies_to_ie_verbs(mod):
    """"dies"/"ties"/"lies"/"vies" are real English verbs whose CORRECT lemma does end in "-ie"
    (die/tie/lie/vie) -- the "-ies"->"-ie" artifact fix must not clobber these."""
    vocab = _FakeVocab(0)
    sent = _real_entity_sentence()
    sent._tokens[1].text = "lies"
    sent._tokens[1].lemma_ = "lie"
    triples, *_ = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic", vocab=vocab)
    assert len(triples) == 1
    assert triples[0]["relation"] == "lie"


def test_extract_spacy_sentence_drops_non_alphabetic_relation(mod):
    sent = _real_entity_sentence()
    sent._tokens[1].lemma_ = "123"  # no alphabetic character at all
    sent._tokens[1].text = "123"
    triples, entities_filtered, triples_filtered, relations_filtered = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic")
    assert triples == []
    assert relations_filtered == 1


def test_extract_spacy_sentence_builds_phrasal_relation_from_preposition(mod):
    """'The library depends on Python.' -- the verb's own 'prep' child ('on') is appended to the
    relation (depend -> 'depend on'), and the object comes from inside that same prepositional
    phrase (pobj), matching real documentation-style phrasing ("X depends on Y", "X integrates
    with Y")."""
    subj = _FakeToken("library", pos_="NOUN", dep_="nsubj", i=0, lemma_="library")
    verb = _FakeToken("depends", pos_="VERB", dep_="ROOT", i=1, lemma_="depend")
    prep = _FakeToken("on", pos_="ADP", dep_="prep", i=2)
    pobj = _FakeToken("Python", pos_="PROPN", dep_="pobj", i=3)
    prep.children = [pobj]
    verb.children = [subj, prep]
    sent = _FakeSent([subj, verb, prep, pobj], "The library depends on Python.")
    triples, _, _, relations_filtered = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic")
    assert len(triples) == 1
    assert triples[0]["relation"] == "depend on"
    assert triples[0]["object"] == "Python"
    assert relations_filtered == 0


def test_extract_spacy_sentence_builds_phrasal_relation_from_particle(mod):
    """'You can install Python with pip.' (simplified to isolate the particle/prep logic: the
    direct object comes from dobj, and a SEPARATE prep child still gets appended) -- 'install' +
    'with' -> 'install with'."""
    subj = _FakeToken("you", pos_="PRON", dep_="nsubj", i=0, is_stop=True)
    verb = _FakeToken("install", pos_="VERB", dep_="ROOT", i=1, lemma_="install")
    obj = _FakeToken("Python", pos_="PROPN", dep_="dobj", i=2)
    prep = _FakeToken("with", pos_="ADP", dep_="prep", i=3)
    pip_obj = _FakeToken("pip", pos_="NOUN", dep_="pobj", i=4, lemma_="pip")
    prep.children = [pip_obj]
    verb.children = [subj, obj, prep]
    sent = _FakeSent([subj, verb, obj, prep, pip_obj], "You can install Python with pip.")
    triples, _, _, _ = mod._extract_spacy_sentence(sent, ents=[], entity_filter="none")
    assert len(triples) == 1
    assert triples[0]["relation"] == "install with"
    assert triples[0]["object"] == "Python"  # dobj wins over the prep's own pobj


def test_extract_spacy_sentence_respects_custom_entity_pos_and_min_entity_chars(mod):
    subj = _FakeToken("AI", pos_="PROPN", dep_="nsubj", i=0)  # 2 chars, under the default min_entity_chars=3
    verb = _FakeToken("helps", pos_="VERB", dep_="ROOT", i=1, lemma_="help")
    obj = _FakeToken("teams", pos_="NOUN", dep_="dobj", i=2)
    verb.children = [subj, obj]
    sent = _FakeSent([subj, verb, obj], "AI helps teams.")
    triples, _, triples_filtered, _ = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic")
    assert triples == []  # "AI" is shorter than the default min_entity_chars=3
    assert triples_filtered == 1
    triples, _, triples_filtered, _ = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic", min_entity_chars=2)
    assert len(triples) == 1  # with a lower min_entity_chars, "AI" now qualifies


# ─── extract (spacy): lemmatize_entities (A1) ──────────────────────────────

def test_extract_spacy_sentence_lemmatizes_plain_noun_entities_by_default(mod):
    """'assets' -> 'asset': a plain (non-NER) NOUN entity is lemmatized + casefolded by default,
    with the original surface form tracked separately for aliasing."""
    subj = _FakeToken("Dagster", pos_="PROPN", dep_="nsubj", i=0)
    verb = _FakeToken("manages", pos_="VERB", dep_="ROOT", i=1, lemma_="manage")
    obj = _FakeToken("assets", pos_="NOUN", dep_="dobj", i=2, lemma_="asset")
    verb.children = [subj, obj]
    sent = _FakeSent([subj, verb, obj], "Dagster manages assets.")
    triples, _, _, _ = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic")
    assert len(triples) == 1
    assert triples[0]["object"] == "asset"            # lemmatized
    assert triples[0]["object_surface"] == "assets"    # original surface form preserved
    assert triples[0]["subject"] == "Dagster"          # PROPN: never lemmatized
    assert triples[0]["subject_surface"] == "Dagster"


def test_extract_spacy_sentence_lemmatize_entities_false_keeps_surface_form(mod):
    subj = _FakeToken("Dagster", pos_="PROPN", dep_="nsubj", i=0)
    verb = _FakeToken("manages", pos_="VERB", dep_="ROOT", i=1, lemma_="manage")
    obj = _FakeToken("assets", pos_="NOUN", dep_="dobj", i=2, lemma_="asset")
    verb.children = [subj, obj]
    sent = _FakeSent([subj, verb, obj], "Dagster manages assets.")
    triples, _, _, _ = mod._extract_spacy_sentence(sent, ents=[], entity_filter="basic", lemmatize_entities=False)
    assert triples[0]["object"] == "assets"
    assert triples[0]["object_surface"] == "assets"


def test_extract_spacy_sentence_never_lemmatizes_an_ner_recognized_span(mod):
    """A named-entity span is never lemmatized even if its root token happens to be a NOUN --
    only a plain dependency-parse token (no NER recognition at all) is a lemmatization
    candidate."""
    root_tok = _FakeToken("libraries", pos_="NOUN", dep_="dobj", i=2, lemma_="library")
    span = _FakeSpan("Open Source Libraries", "ORG", root=root_tok, start=2, end=5)
    subj = _FakeToken("Dagster", pos_="PROPN", dep_="nsubj", i=0)
    verb = _FakeToken("maintains", pos_="VERB", dep_="ROOT", i=1, lemma_="maintain")
    verb.children = [subj, root_tok]
    sent = _FakeSent([subj, verb, root_tok], "Dagster maintains Open Source Libraries.")
    triples, _, _, _ = mod._extract_spacy_sentence(sent, ents=[span], entity_filter="basic")
    assert triples[0]["object"] == "Open Source Libraries"  # unchanged -- it's an NER span
    assert triples[0]["object_type"] == "ORG"


def test_extract_spacy_lemmatize_entities_merges_mentions_across_a_documentation_paragraph(mod, monkeypatch):
    """End-to-end (extract -> resolve) over a short documentation-style paragraph: 'libraries'
    (sentence 1) and 'libraries' again (sentence 2) both lemmatize to 'library' and get merged by
    resolve into ONE node with 2 mentions, with both original surface forms recorded as aliases."""
    sent1_subj = _FakeToken("Dagster", pos_="PROPN", dep_="nsubj", i=0)
    sent1_verb = _FakeToken("supports", pos_="VERB", dep_="ROOT", i=1, lemma_="support")
    sent1_obj = _FakeToken("libraries", pos_="NOUN", dep_="dobj", i=2, lemma_="library")
    sent1_verb.children = [sent1_subj, sent1_obj]
    sent1 = _FakeSent([sent1_subj, sent1_verb, sent1_obj], "Dagster supports many libraries.")

    sent2_subj = _FakeToken("Libraries", pos_="NOUN", dep_="nsubj", i=0, lemma_="library")
    sent2_verb = _FakeToken("help", pos_="VERB", dep_="ROOT", i=1, lemma_="help")
    sent2_obj = _FakeToken("teams", pos_="NOUN", dep_="dobj", i=2, lemma_="team")
    sent2_verb.children = [sent2_subj, sent2_obj]
    sent2 = _FakeSent([sent2_subj, sent2_verb, sent2_obj], "Libraries help teams.")

    class _FakeDoc:
        def __init__(self, sents):
            self.sents = sents
            self.ents = []

    class _FakeNlp:
        vocab = _FakeVocab(n_vectors=0)

        def __call__(self, text):
            return _FakeDoc([sent1, sent2])

    monkeypatch.setattr(mod, "_load_spacy", lambda model: _FakeNlp())
    df = pd.DataFrame([{"doc_id": "d1", "chunk_id": "d1_0", "content_hash": "h", "chunk_text": "Dagster supports many libraries. Libraries help teams."}])
    extracted = mod._do_extract(df, {"method": "spacy"}, "doc_id", _Logger())
    assert set(extracted["object"]) | set(extracted["subject"]) >= {"library"}
    assert "libraries" not in set(extracted["object"]) | set(extracted["subject"])  # replaced by the lemma everywhere

    resolved = mod._do_resolve(extracted, {}, _Logger())
    assert resolved.attrs["entities"]["library"]["mention_count"] == 2
    assert "libraries" in resolved.attrs["entities"]["library"]["aliases"]
    assert "Libraries" in resolved.attrs["entities"]["library"]["aliases"]


# ─── resolve ────────────────────────────────────────────────────────────────

def _triples_df():
    return pd.DataFrame([
        {"subject": "Acme Corp", "subject_type": "ORG", "relation": "employs", "object": "Alice", "object_type": "PERSON", "confidence": 0.9, "evidence": "e1", "chunk_id": "c1", "content_hash": "h1", "doc_id": "d1"},
        {"subject": "ACME CORP.", "subject_type": "ORG", "relation": "employs", "object": "Alice", "object_type": "PERSON", "confidence": 0.8, "evidence": "e2", "chunk_id": "c2", "content_hash": "h2", "doc_id": "d1"},
        {"subject": "Beta Inc", "subject_type": "ORG", "relation": "employs", "object": "Carol", "object_type": "PERSON", "confidence": 0.7, "evidence": "e3", "chunk_id": "c3", "content_hash": "h3", "doc_id": "d2"},
    ])


def test_resolve_merges_case_and_punctuation_aliases(mod):
    out = mod._do_resolve(_triples_df(), {}, _Logger())
    assert set(out["subject"]) == {"Acme Corp", "Beta Inc"}
    assert out.attrs["entities"]["Acme Corp"]["mention_count"] == 2
    assert "ACME CORP." in out.attrs["entities"]["Acme Corp"]["aliases"]


def test_resolve_min_mentions_drops_low_frequency_entities_and_their_triples(mod):
    out = mod._do_resolve(_triples_df(), {"min_mentions": 2}, _Logger())
    # "Beta Inc" (1 mention) and "Carol" (1 mention) must be dropped along with their triple;
    # the 2 remaining rows both reference the merged "Acme Corp" (2 mentions) / "Alice" (2 mentions).
    assert "Beta Inc" not in out.attrs["entities"]
    assert len(out) == 2
    assert set(out["subject"]) == {"Acme Corp"}


@requires_sentence_transformers
def test_resolve_embedding_similarity_merge(mod):
    df = pd.DataFrame([
        {"subject": "International Business Machines", "subject_type": "ORG", "relation": "employs", "object": "Alice", "object_type": "PERSON", "confidence": 0.9, "evidence": "e1", "chunk_id": "c1", "content_hash": "h1", "doc_id": "d1"},
        {"subject": "IBM", "subject_type": "ORG", "relation": "employs", "object": "Bob", "object_type": "PERSON", "confidence": 0.9, "evidence": "e2", "chunk_id": "c2", "content_hash": "h2", "doc_id": "d1"},
    ])
    out = mod._do_resolve(df, {"embedding_similarity_threshold": 0.5}, _Logger())
    assert len(out.attrs["entities"]) < 4  # IBM and International Business Machines merged into one


def test_resolve_llm_adjudication_requires_model(mod):
    df = _triples_df()
    with pytest.raises(ValueError, match="adjudication_model"):
        mod._do_resolve(df, {"embedding_similarity_threshold": 0.0, "llm_adjudication": True}, _Logger())


def test_resolve_without_fields_columns_is_byte_identical_to_today(mod):
    out = mod._do_resolve(_triples_df(), {}, _Logger())
    assert out.attrs["entities"]["Acme Corp"]["fields"] is None


def test_resolve_merges_fields_first_non_null_wins_across_aliased_mentions(mod):
    df = pd.DataFrame([
        {"subject": "Acme Corp", "subject_type": "ORG", "relation": "employs", "object": "Alice", "object_type": "PERSON",
         "confidence": 0.9, "evidence": "e1", "chunk_id": "c1", "content_hash": "h1", "doc_id": "d1",
         "subject_fields": {"domain": "biology"}},
        {"subject": "ACME CORP.", "subject_type": "ORG", "relation": "employs", "object": "Alice", "object_type": "PERSON",
         "confidence": 0.8, "evidence": "e2", "chunk_id": "c2", "content_hash": "h2", "doc_id": "d1",
         # same key, different value -- first mention's value (above) wins, silently (documented limitation)
         "subject_fields": {"domain": "chemistry", "extra_field": "only_here"}},
    ])
    out = mod._do_resolve(df, {}, _Logger())
    merged_fields = out.attrs["entities"]["Acme Corp"]["fields"]
    assert merged_fields["domain"] == "biology"  # first-seen wins
    assert merged_fields["extra_field"] == "only_here"  # non-conflicting key still merges in


# ─── resolve: review_margin / review_output_path (calibration logging) ─────

def _review_df():
    """Three ORG-type entities, each paired with the SAME person (so the PERSON bucket
    never produces a pair) -- isolates the ORG bucket to exactly the 3 candidate pairs
    this test controls cosine scores for via a monkeypatched `_cosine`/`_embed_texts`."""
    return pd.DataFrame([
        {"subject": "Acme", "subject_type": "ORG", "relation": "employs", "object": "Noone", "object_type": "PERSON"},
        {"subject": "Acme2", "subject_type": "ORG", "relation": "employs", "object": "Noone", "object_type": "PERSON"},
        {"subject": "Zeta", "subject_type": "ORG", "relation": "employs", "object": "Noone", "object_type": "PERSON"},
    ])


def _patch_fixed_cosine_scores(monkeypatch, mod, scores: dict):
    """scores: {frozenset({name_a, name_b}): cosine_score}. _embed_texts is patched to pass
    each canonical name straight through as its own "vector" so _cosine can look it up."""
    monkeypatch.setattr(mod, "_embed_texts", lambda texts, *_: list(texts))
    monkeypatch.setattr(mod, "_cosine", lambda a, b: scores[frozenset([a, b])])


def test_resolve_review_margin_without_embedding_threshold_raises(mod):
    with pytest.raises(ValueError, match="embedding_similarity_threshold"):
        mod._do_resolve(_review_df(), {"review_margin": 0.1, "review_output_path": "/tmp/unused.jsonl"}, _Logger())


def test_resolve_review_margin_without_review_output_path_raises(mod):
    with pytest.raises(ValueError, match="review_output_path"):
        mod._do_resolve(_review_df(), {"embedding_similarity_threshold": 0.8, "review_margin": 0.1}, _Logger())


def test_resolve_review_margin_logs_in_band_pairs_only_merged_and_rejected(mod, monkeypatch, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _patch_fixed_cosine_scores(monkeypatch, mod, {
        frozenset(["Acme", "Acme2"]): 0.75,  # in [0.65, 0.95], below 0.8 threshold -> logged, not merged
        frozenset(["Acme", "Zeta"]): 0.85,   # in [0.65, 0.95], at/above 0.8 threshold -> logged, merged
        frozenset(["Acme2", "Zeta"]): 0.40,  # outside the band entirely -> never logged
    })
    out = mod._do_resolve(_review_df(), {
        "embedding_similarity_threshold": 0.8,
        "review_margin": 0.15,
        "review_output_path": path,
    }, _Logger())

    assert os.path.exists(path)
    with open(path, encoding="utf-8") as f:
        records = [json.loads(line) for line in f if line.strip()]
    assert len(records) == 2  # only the two in-band pairs, never the out-of-band one

    by_pair = {frozenset([r["name_a"], r["name_b"]]): r for r in records}
    assert frozenset(["Acme2", "Zeta"]) not in by_pair  # out-of-band pair never written

    rejected = by_pair[frozenset(["Acme", "Acme2"])]
    assert rejected["merged"] is False
    assert rejected["cosine_score"] == pytest.approx(0.75)
    assert rejected["llm_adjudication_result"] is None
    assert rejected["entity_type"] == "ORG"
    assert "label" not in rejected  # left for a human to fill in afterward
    assert "timestamp" in rejected and rejected["timestamp"]

    merged_pair = by_pair[frozenset(["Acme", "Zeta"])]
    assert merged_pair["merged"] is True
    assert merged_pair["cosine_score"] == pytest.approx(0.85)

    # the actual merge decisions landed correctly regardless of logging: Acme+Zeta merged, Acme2 did not.
    assert "Acme2" in out.attrs["entities"]
    assert sum(1 for name in out.attrs["entities"] if name in ("Acme", "Zeta")) == 1


def test_resolve_review_log_appends_across_multiple_runs(mod, monkeypatch, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _patch_fixed_cosine_scores(monkeypatch, mod, {
        frozenset(["Acme", "Acme2"]): 0.75,
        frozenset(["Acme", "Zeta"]): 0.85,
        frozenset(["Acme2", "Zeta"]): 0.40,
    })
    step = {"embedding_similarity_threshold": 0.8, "review_margin": 0.15, "review_output_path": path}
    mod._do_resolve(_review_df(), step, _Logger())
    mod._do_resolve(_review_df(), step, _Logger())

    with open(path, encoding="utf-8") as f:
        records = [json.loads(line) for line in f if line.strip()]
    assert len(records) == 4  # 2 in-band pairs x 2 runs -- appended, not overwritten


# ─── detect_conflicts ───────────────────────────────────────────────────────

def _conflict_df():
    """Two sources disagree on Acme Corp's headquarters (Seattle x2, Austin x1); Bob's title has
    no disagreement at all."""
    return pd.DataFrame([
        {"subject": "Acme Corp", "relation": "headquarters", "object": "Seattle", "chunk_id": "c1", "doc_id": "d1", "updated_at": "2024-01-01"},
        {"subject": "Acme Corp", "relation": "headquarters", "object": "Seattle", "chunk_id": "c2", "doc_id": "d2", "updated_at": "2024-02-01"},
        {"subject": "Acme Corp", "relation": "headquarters", "object": "Austin", "chunk_id": "c3", "doc_id": "d3", "updated_at": "2024-06-01"},
        {"subject": "Bob", "relation": "title", "object": "Engineer", "chunk_id": "c4", "doc_id": "d4", "updated_at": "2024-01-01"},
    ])


def test_detect_conflicts_requires_subject_relation_object(mod):
    with pytest.raises(ValueError, match="subject"):
        mod._do_detect_conflicts(pd.DataFrame({"foo": [1]}), {}, _Logger())


def test_detect_conflicts_single_object_group_is_sole(mod):
    out = mod._do_detect_conflicts(_conflict_df(), {}, _Logger())
    bob_rows = out[out["subject"] == "Bob"]
    assert (bob_rows["conflict_status"] == "sole").all()
    assert bob_rows.iloc[0]["competing_objects"] == []


def test_detect_conflicts_without_timestamp_uses_mention_count_majority(mod):
    out = mod._do_detect_conflicts(_conflict_df(), {}, _Logger())
    acme = out[out["subject"] == "Acme Corp"]
    seattle_status = set(acme[acme["object"] == "Seattle"]["conflict_status"])
    austin_status = set(acme[acme["object"] == "Austin"]["conflict_status"])
    assert seattle_status == {"majority"}  # 2 mentions beats Austin's 1
    assert austin_status == {"minority"}
    austin_row = acme[acme["object"] == "Austin"].iloc[0]
    assert {c["object"] for c in austin_row["competing_objects"]} == {"Seattle"}
    assert out.attrs["stats"]["conflict_groups"] == 1
    assert out.attrs["stats"]["conflicting_edges"] == 1  # only the Austin (minority) rows count


def test_detect_conflicts_with_timestamp_marks_newest_current(mod):
    out = mod._do_detect_conflicts(_conflict_df(), {"timestamp_column": "updated_at"}, _Logger())
    acme = out[out["subject"] == "Acme Corp"]
    # Austin (2024-06-01) is newer than both Seattle rows -- current/superseded, not majority/minority,
    # even though Seattle has more mentions.
    assert set(acme[acme["object"] == "Austin"]["conflict_status"]) == {"current"}
    assert set(acme[acme["object"] == "Seattle"]["conflict_status"]) == {"superseded"}


def test_detect_conflicts_min_support_ignores_low_mention_outlier(mod):
    df = _conflict_df()
    # Add 3 more Seattle mentions so Austin's single mention falls below min_support=2 and the
    # group is no longer treated as a genuine conflict at all.
    extra = pd.DataFrame([
        {"subject": "Acme Corp", "relation": "headquarters", "object": "Seattle", "chunk_id": f"c{i}", "doc_id": f"d{i}", "updated_at": "2024-03-01"}
        for i in range(5, 8)
    ])
    df = pd.concat([df, extra], ignore_index=True)
    out = mod._do_detect_conflicts(df, {"min_support": 2}, _Logger())
    acme = out[out["subject"] == "Acme Corp"]
    assert set(acme["conflict_status"]) == {"sole"}
    assert out.attrs["stats"]["conflict_groups"] == 0


def test_detect_conflicts_on_conflict_drop_minority_removes_losing_rows(mod):
    out = mod._do_detect_conflicts(_conflict_df(), {"on_conflict": "drop_minority"}, _Logger())
    acme = out[out["subject"] == "Acme Corp"]
    assert "Austin" not in set(acme["object"])  # minority dropped
    assert set(acme["object"]) == {"Seattle"}
    assert out.attrs["stats"]["dropped_minority_rows"] == 1


def test_detect_conflicts_on_conflict_must_be_annotate_or_drop_minority(mod):
    with pytest.raises(ValueError, match="on_conflict"):
        mod._do_detect_conflicts(_conflict_df(), {"on_conflict": "bogus"}, _Logger())


def test_detect_conflicts_group_id_stable_across_runs(mod):
    out1 = mod._do_detect_conflicts(_conflict_df(), {}, _Logger())
    out2 = mod._do_detect_conflicts(_conflict_df(), {}, _Logger())
    assert set(out1["conflict_group_id"]) == set(out2["conflict_group_id"])


def test_detect_conflicts_empty_input_is_a_no_op(mod):
    df = pd.DataFrame(columns=["subject", "relation", "object"])
    out = mod._do_detect_conflicts(df, {}, _Logger())
    assert list(out.columns) >= ["conflict_group_id", "conflict_status", "competing_objects"]
    assert out.attrs["stats"] == {"conflict_groups": 0, "conflicting_edges": 0, "dropped_minority_rows": 0}


def test_detect_conflicts_carries_forward_resolve_entities_attr(mod):
    df = _conflict_df()
    df.attrs["entities"] = {"Acme Corp": {"type": "ORG", "aliases": ["Acme"], "mention_count": 3}}
    out = mod._do_detect_conflicts(df, {}, _Logger())
    assert out.attrs["entities"] == df.attrs["entities"]


# ─── write_graph: conflict columns persisted onto edges ────────────────────

def test_write_graph_persists_conflict_columns_onto_networkx_edges(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    triples = mod._do_detect_conflicts(_conflict_df(), {}, _Logger())
    mod._do_write_graph(triples, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    seattle_edge = list(g.get_edge_data("Acme Corp", "Seattle").values())[0]
    austin_edge = list(g.get_edge_data("Acme Corp", "Austin").values())[0]
    assert seattle_edge["conflict_status"] == "majority"
    assert austin_edge["conflict_status"] == "minority"
    assert {c["object"] for c in austin_edge["competing_objects"]} == {"Seattle"}
    assert seattle_edge["conflict_group_id"] == austin_edge["conflict_group_id"]

    bob_edge = list(g.get_edge_data("Bob", "Engineer").values())[0]
    assert bob_edge["conflict_status"] == "sole"


def test_write_graph_reports_conflict_counts_in_stats(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    triples = mod._do_detect_conflicts(_conflict_df(), {}, _Logger())
    out = mod._do_write_graph(triples, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert out.attrs["stats"]["conflict_groups_count"] == 1
    assert out.attrs["stats"]["conflicting_edges_count"] == 1


def test_write_graph_without_detect_conflicts_step_has_no_conflict_fields(mod, tmp_path):
    """Backward compatibility: a pipeline with no detect_conflicts step still writes a graph with
    zero conflict counts and null conflict fields on every edge, not a crash."""
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    out = mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert out.attrs["stats"]["conflict_groups_count"] == 0
    assert out.attrs["stats"]["conflicting_edges_count"] == 0
    g = mod._build_networkx_graph(path)
    edge_data = list(g.get_edge_data("Alice", "Acme").values())[0]
    assert edge_data["conflict_status"] is None


# ─── write_graph: entity_schema fields persisted onto nodes ────────────────

def test_write_graph_without_fields_columns_defaults_to_empty_dict(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    out = mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert out.attrs["stats"]["entities_with_fields_count"] == 0
    g = mod._build_networkx_graph(path)
    assert g.nodes["Alice"]["fields"] == {}


def test_write_graph_persists_entity_schema_fields_onto_networkx_nodes(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Hyp1", "subject_type": "Hypothesis",
         "relation": "supported_by", "object": "Evi1", "object_type": "Evidence", "confidence": 0.9, "evidence": "ev1",
         "subject_fields": {"domain": "biology"}, "object_fields": {"strength": 7.5}},
    ])
    out = mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert out.attrs["stats"]["entities_with_fields_count"] == 2
    g = mod._build_networkx_graph(path)
    assert g.nodes["Hyp1"]["fields"] == {"domain": "biology"}
    assert g.nodes["Evi1"]["fields"] == {"strength": 7.5}


def test_write_graph_fields_merge_never_clobbers_an_existing_value(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df1 = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Hyp1", "subject_type": "Hypothesis",
         "relation": "r", "object": "Evi1", "object_type": "Evidence", "confidence": 0.9, "evidence": "ev1",
         "subject_fields": {"domain": "biology"}},
    ])
    mod._do_write_graph(df1, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    df2 = pd.DataFrame([
        {"doc_id": "d2", "chunk_id": "c2", "content_hash": "h2", "subject": "Hyp1", "subject_type": "Hypothesis",
         "relation": "r", "object": "Evi1", "object_type": "Evidence", "confidence": 0.9, "evidence": "ev2",
         # different value for an already-persisted key, plus one genuinely new key
         "subject_fields": {"domain": "chemistry", "confidence_level": "high"}},
    ])
    mod._do_write_graph(df2, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    assert g.nodes["Hyp1"]["fields"] == {"domain": "biology", "confidence_level": "high"}  # domain NOT clobbered


# ─── write_graph (networkx) ────────────────────────────────────────────────

def test_write_graph_networkx_upsert_creates_file_with_expected_shape(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    out = mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert os.path.exists(path)
    stats = out.attrs["stats"]
    assert stats["node_count"] == 2
    assert stats["edge_count"] == 1
    import networkx as nx
    g = mod._build_networkx_graph(path)
    assert g.has_edge("Alice", "Acme")
    edge_data = list(g.get_edge_data("Alice", "Acme").values())[0]
    assert edge_data["chunk_ids"] == ["c1"]
    assert edge_data["source_ids"] == ["d1"]


def test_write_graph_networkx_path_accepts_a_real_fsspec_url(mod, tmp_path):
    """Real reported bug (Hooli feedback item 11): networkx's path used to go straight through
    builtin open(), which can't address S3/GCS/etc on Dagster+ Hybrid. `path` is now routed
    through fsspec.core.url_to_fs -- proven here with a real 'file://' URL (not just a bare
    local path, which every other test in this file already exercises and wouldn't by itself
    prove the fsspec code path is actually being used)."""
    path = f"file://{tmp_path}/kg.json"
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert os.path.exists(tmp_path / "kg.json")  # fsspec's LocalFileSystem resolved to the real plain path

    g = mod._build_networkx_graph(path)
    assert g.has_edge("Alice", "Acme")
    edge_data = list(g.get_edge_data("Alice", "Acme").values())[0]
    assert edge_data["chunk_ids"] == ["c1"]
    assert edge_data["source_ids"] == ["d1"]

    # A second write (upsert) must read back through the same fsspec path, not silently start
    # a fresh graph -- proves _build_networkx_graph's fs.exists()/fs.open() round-trip, not just write.
    df2 = pd.DataFrame([
        {"doc_id": "d2", "chunk_id": "c2", "content_hash": "h2", "subject": "Bob", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.8, "evidence": "ev2"},
    ])
    mod._do_write_graph(df2, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    g2 = mod._build_networkx_graph(path)
    assert g2.has_edge("Alice", "Acme")  # survived from the first write
    assert g2.has_edge("Bob", "Acme")


def test_write_graph_seeds_node_aliases_from_resolves_computed_aliases(mod, tmp_path):
    """Real bug: write_graph used to seed every node's aliases with just {name} (the FINAL
    canonical name only) regardless of what resolve had already merged -- resolve's own alias
    computation (case variants, lemma-merged surface forms) was silently dropped before it ever
    reached the graph store, so a merge could never be inspected after the fact."""
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "asset", "subject_type": "concept",
         "relation": "manage", "object": "Dagster", "object_type": "product", "confidence": None, "evidence": "ev1"},
    ])
    df.attrs["entities"] = {"asset": {"type": "concept", "aliases": ["asset", "assets", "Assets"], "mention_count": 3}}
    mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    assert set(g.nodes["asset"]["aliases"]) == {"asset", "assets", "Assets"}


def test_write_graph_falls_back_to_bare_name_when_no_resolve_step_ran(mod, tmp_path):
    """write_graph directly after extract (no resolve step in between): df.attrs has no
    'entities' key at all -- falls back to today's {name}-only aliasing, not a crash."""
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    assert g.nodes["Alice"]["aliases"] == ["Alice"]


def test_write_graph_networkx_replace_sources_removes_stale_triples(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    first = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    mod._do_write_graph(first, {"provider": "networkx", "path": path, "sync_mode": "replace_sources"}, "doc_id", _Logger(), partitioned=False)
    # Second run: same source doc_id d1, but the triple changed (Alice no longer at Acme) -> old edge must be removed.
    second = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c2", "content_hash": "h2", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Beta", "object_type": "ORG", "confidence": 0.9, "evidence": "ev2"},
    ])
    mod._do_write_graph(second, {"provider": "networkx", "path": path, "sync_mode": "replace_sources"}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    assert not g.has_edge("Alice", "Acme")
    assert g.has_edge("Alice", "Beta")


def test_write_graph_networkx_upsert_does_not_remove_stale_triples(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    first = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    mod._do_write_graph(first, {"provider": "networkx", "path": path, "sync_mode": "upsert"}, "doc_id", _Logger(), partitioned=False)
    second = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c2", "content_hash": "h2", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Beta", "object_type": "ORG", "confidence": 0.9, "evidence": "ev2"},
    ])
    mod._do_write_graph(second, {"provider": "networkx", "path": path, "sync_mode": "upsert"}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    assert g.has_edge("Alice", "Acme")  # upsert never deletes
    assert g.has_edge("Alice", "Beta")


def test_write_graph_replace_all_refused_when_partitioned(mod, tmp_path):
    df = pd.DataFrame([{"doc_id": "d1", "subject": "A", "relation": "r", "object": "B"}])
    with pytest.raises(ValueError, match="replace_all"):
        mod._do_write_graph(df, {"provider": "networkx", "path": str(tmp_path / "kg.json"), "sync_mode": "replace_all"}, "doc_id", _Logger(), partitioned=True)


def test_write_graph_unsupported_provider_raises(mod):
    df = pd.DataFrame([{"doc_id": "d1", "subject": "A", "relation": "r", "object": "B"}])
    with pytest.raises(ValueError, match="unsupported provider"):
        mod._do_write_graph(df, {"provider": "bogus"}, "doc_id", _Logger(), partitioned=False)


# ─── memgraph / arcadedb: same Bolt+Cypher dispatch as neo4j, confirmed live this session ──

def test_run_graph_query_memgraph_requires_uri(mod):
    with pytest.raises(ValueError, match="provider='memgraph' requires `uri`"):
        mod._run_graph_query("memgraph", {}, "RETURN 1", {})


def test_run_graph_query_arcadedb_requires_uri(mod):
    with pytest.raises(ValueError, match="provider='arcadedb' requires `uri`"):
        mod._run_graph_query("arcadedb", {}, "RETURN 1", {})


def test_run_graph_query_arcadedb_requires_database(mod):
    with pytest.raises(ValueError, match="provider='arcadedb' requires `database`"):
        mod._run_graph_query("arcadedb", {"uri": "bolt://localhost:7687"}, "RETURN 1", {})


def test_run_graph_query_memgraph_rejects_a_named_database(mod):
    with pytest.raises(ValueError, match="does not support a named `database`"):
        mod._run_graph_query("memgraph", {"uri": "bolt://localhost:7687", "database": "mydatabase"}, "RETURN 1", {})


def test_run_graph_query_memgraph_and_arcadedb_dispatch_through_the_neo4j_driver(mod, monkeypatch):
    """Confirms the alias actually reaches _build_neo4j_driver (the shared Bolt driver), not a
    separate/missing code path -- without needing a live server."""
    calls = []

    class _FakeSession:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def run(self, query, params): return [{"x": 1}]

    class _FakeDriver:
        def session(self, database=None):
            calls.append(database)
            return _FakeSession()
        def close(self): pass

    monkeypatch.setattr(mod, "_build_neo4j_driver", lambda uri, u, p: _FakeDriver())
    mod._run_graph_query("memgraph", {"uri": "bolt://localhost:7687"}, "RETURN 1", {})
    mod._run_graph_query("arcadedb", {"uri": "bolt://localhost:7687", "database": "mydatabase"}, "RETURN 1", {})
    assert calls == [None, "mydatabase"]


def test_write_graph_unsupported_provider_message_lists_memgraph_and_arcadedb(mod):
    df = pd.DataFrame([{"doc_id": "d1", "subject": "A", "relation": "r", "object": "B"}])
    with pytest.raises(ValueError, match="memgraph, arcadedb"):
        mod._do_write_graph(df, {"provider": "bogus"}, "doc_id", _Logger(), partitioned=False)


def _bolt_reachable(uri, auth):
    try:
        from neo4j import GraphDatabase
        d = GraphDatabase.driver(uri, auth=auth)
        d.verify_connectivity()
        d.close()
        return True
    except Exception:
        return False


requires_live_memgraph = pytest.mark.skipif(
    not _bolt_reachable("bolt://localhost:7688", ("", "")),
    reason="requires a live Memgraph instance on bolt://localhost:7688 (docker run -d -p 7688:7687 memgraph/memgraph)",
)
requires_live_arcadedb = pytest.mark.skipif(
    not _bolt_reachable("bolt://localhost:7689", ("root", "playwithdata")),
    reason="requires a live ArcadeDB instance on bolt://localhost:7689 with a 'mydatabase' database and root/playwithdata auth",
)


@requires_live_memgraph
def test_write_graph_memgraph_live_round_trip(mod):
    """Real, live Memgraph -- not mocked. Confirms write_graph's full edge shape (conflict/
    entity-schema/timestamp fields included) round-trips through a real Bolt connection."""
    df = pd.DataFrame([{
        "doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "LiveA", "subject_type": "PERSON",
        "relation": "works_at", "object": "LiveB", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1",
        "conflict_group_id": "g1", "conflict_status": "sole", "competing_objects": [],
        "timestamps": ["2026-01-01T00:00:00+00:00"],
    }])
    out = mod._do_write_graph(df, {"provider": "memgraph", "uri": "bolt://localhost:7688", "graph_name": "live_test"}, "doc_id", _Logger(), partitioned=False)
    assert out.attrs["stats"]["node_count"] >= 2
    rows = mod._run_graph_query("memgraph", {"uri": "bolt://localhost:7688"},
                                 "MATCH (a {name:'LiveA'})-[r]->(b {name:'LiveB'}) RETURN r.conflict_status AS cs, r.timestamps AS ts", {})
    # timestamp_column wasn't set in this config, so write_graph correctly falls back to a
    # wall-clock stamp rather than echoing the input row's own "timestamps" value -- this test
    # only needs to prove the live round-trip (connection, node/edge creation, JSON/array
    # properties) works, not re-verify that feature's own column-selection semantics.
    assert rows and rows[0]["cs"] == "sole" and rows[0]["ts"]


@requires_live_arcadedb
def test_write_graph_arcadedb_live_round_trip(mod):
    """Real, live ArcadeDB -- not mocked."""
    df = pd.DataFrame([{
        "doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "LiveC", "subject_type": "PERSON",
        "relation": "works_at", "object": "LiveD", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1",
        "conflict_group_id": "g2", "conflict_status": "sole", "competing_objects": [],
        "timestamps": ["2026-01-01T00:00:00+00:00"],
    }])
    cfg = {"provider": "arcadedb", "uri": "bolt://localhost:7689", "database": "mydatabase",
           "username_env_var": "ARCADEDB_VERIFY_USER", "password_env_var": "ARCADEDB_VERIFY_PASS", "graph_name": "live_test2"}
    import os
    os.environ["ARCADEDB_VERIFY_USER"] = "root"
    os.environ["ARCADEDB_VERIFY_PASS"] = "playwithdata"
    out = mod._do_write_graph(df, cfg, "doc_id", _Logger(), partitioned=False)
    assert out.attrs["stats"]["node_count"] >= 2
    rows = mod._run_graph_query("arcadedb", {"uri": "bolt://localhost:7689", "database": "mydatabase", "username_env_var": "ARCADEDB_VERIFY_USER", "password_env_var": "ARCADEDB_VERIFY_PASS"},
                                 "MATCH (a {name:'LiveC'})-[r]->(b {name:'LiveD'}) RETURN r.conflict_status AS cs, r.timestamps AS ts", {})
    assert rows and rows[0]["cs"] == "sole" and rows[0]["ts"]


def test_write_graph_sync_mode_must_be_valid(mod, tmp_path):
    df = pd.DataFrame([{"doc_id": "d1", "subject": "A", "relation": "r", "object": "B"}])
    with pytest.raises(ValueError, match="sync_mode"):
        mod._do_write_graph(df, {"provider": "networkx", "path": str(tmp_path / "kg.json"), "sync_mode": "bogus"}, "doc_id", _Logger(), partitioned=False)


def test_write_graph_prune_missing_sources_deletes_edges_from_a_vanished_source(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    first = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
        {"doc_id": "d2", "chunk_id": "c2", "content_hash": "h2", "subject": "Bob", "subject_type": "PERSON",
         "relation": "works_at", "object": "Beta", "object_type": "ORG", "confidence": 0.9, "evidence": "ev2"},
    ])
    mod._do_write_graph(first, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    # d2 is gone upstream -- a second run's full snapshot only contains d1.
    second = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    mod._do_write_graph(second, {"provider": "networkx", "path": path, "prune_missing_sources": True}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    assert g.has_edge("Alice", "Acme")
    assert not g.has_edge("Bob", "Beta")
    assert "Bob" not in g.nodes and "Beta" not in g.nodes


def test_write_graph_prune_missing_sources_leaves_mixed_source_edges_alone(mod, tmp_path):
    """An edge whose sources are a MIX of still-valid and vanished ids is left alone -- only pruned
    once every one of its sources is confirmed gone."""
    path = str(tmp_path / "kg.json")
    first = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
        {"doc_id": "d2", "chunk_id": "c2", "content_hash": "h2", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev2"},
    ])
    mod._do_write_graph(first, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    second = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    mod._do_write_graph(second, {"provider": "networkx", "path": path, "prune_missing_sources": True}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    assert g.has_edge("Alice", "Acme")


def test_write_graph_prune_missing_sources_refused_when_partitioned(mod, tmp_path):
    df = pd.DataFrame([{"doc_id": "d1", "subject": "A", "relation": "r", "object": "B"}])
    with pytest.raises(ValueError, match="prune_missing_sources"):
        mod._do_write_graph(df, {"provider": "networkx", "path": str(tmp_path / "kg.json"), "prune_missing_sources": True}, "doc_id", _Logger(), partitioned=True)


def test_write_graph_prune_missing_sources_off_by_default(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    first = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Bob", "subject_type": "PERSON",
         "relation": "works_at", "object": "Beta", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    mod._do_write_graph(first, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    second = pd.DataFrame([{"doc_id": "d2", "chunk_id": "c2", "content_hash": "h2", "subject": "Alice", "subject_type": "PERSON",
                            "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev2"}])
    mod._do_write_graph(second, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    assert g.has_edge("Bob", "Beta")  # d1 never showed up in the second run, but pruning wasn't requested


# ─── graph_preview (run-metadata preview) ──────────────────────────────────

def test_graph_preview_defaults_to_top_60_nodes_untruncated_for_small_graph(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG"},
    ])
    out = mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    preview = out.attrs["stats"]["graph_preview"]
    assert {n["name"] for n in preview["nodes"]} == {"Alice", "Acme"}
    assert preview["edges"] == [{"source": "Alice", "target": "Acme", "relation": "works_at", "weight": 1}]
    assert out.attrs["stats"]["preview_truncated"] is False


def test_graph_preview_truncates_and_only_includes_edges_among_shown_nodes(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    # A has degree 2 (A-B, A-C); D-E is a separate, lower-degree edge. With preview_max_nodes=2,
    # only {A, B} make the cut -- the A-C and D-E edges must be dropped since C/D/E aren't shown.
    df = pd.DataFrame([
        {"doc_id": "d1", "subject": "A", "subject_type": "X", "relation": "r1", "object": "B", "object_type": "X"},
        {"doc_id": "d1", "subject": "A", "subject_type": "X", "relation": "r2", "object": "C", "object_type": "X"},
        {"doc_id": "d1", "subject": "D", "subject_type": "X", "relation": "r3", "object": "E", "object_type": "X"},
    ])
    out = mod._do_write_graph(df, {"provider": "networkx", "path": path, "preview_max_nodes": 2}, "doc_id", _Logger(), partitioned=False)
    stats = out.attrs["stats"]
    assert stats["node_count"] == 5
    preview = stats["graph_preview"]
    shown = {n["name"] for n in preview["nodes"]}
    assert shown == {"A", "B"}
    assert preview["edges"] == [{"source": "A", "target": "B", "relation": "r1", "weight": 1}]
    assert stats["preview_truncated"] is True


def test_graph_preview_respects_preview_max_nodes_override(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([{"doc_id": "d1", "subject": "A", "relation": "r", "object": "B"}])
    out = mod._do_write_graph(df, {"provider": "networkx", "path": path, "preview_max_nodes": 1}, "doc_id", _Logger(), partitioned=False)
    stats = out.attrs["stats"]
    assert len(stats["graph_preview"]["nodes"]) == 1
    assert stats["preview_truncated"] is True


# ─── extract reuse_from (incremental) ──────────────────────────────────────

def test_extract_reuse_from_networkx_skips_unchanged_chunks(mod, tmp_path, monkeypatch):
    path = str(tmp_path / "kg.json")
    written = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "hashA", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme Corp", "object_type": "ORG", "confidence": 0.9, "evidence": "Alice works at Acme Corp."},
    ])
    mod._do_write_graph(written, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)

    calls = []

    def fake_completion(model, messages, api_key, temperature, **_):
        calls.append(messages[0]["content"])
        return _FakeResponse(json.dumps([{"subject": "Bob", "relation": "founded", "object": "Beta Inc"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)

    chunks = _chunk_df()  # chunk_id d1_0 content_hash "hashA" (unchanged vs above is a DIFFERENT chunk_id -- adjust to match)
    chunks = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "hashA", "chunk_text": "Alice works at Acme Corp."},
        {"doc_id": "d1", "chunk_id": "c2", "content_hash": "hashNEW", "chunk_text": "Bob founded Beta Inc."},
    ])
    out = mod._do_extract(chunks, {"method": "llm", "model": "gpt-4o-mini", "reuse_from": {"provider": "networkx", "path": path}}, "doc_id", _Logger())
    assert len(calls) == 1  # only the changed/new chunk (c2) was actually sent to the LLM
    assert set(out["subject"]) == {"Alice", "Bob"}
    assert "Acme Corp" in set(out["object"])  # reused triple for c1 came back from the store, not re-extracted


# ─── full pipeline, real dg.materialize ────────────────────────────────────

def test_full_pipeline_end_to_end(mod, tmp_path, monkeypatch):
    path = str(tmp_path / "kg.json")

    def fake_completion(model, messages, api_key, temperature, **_):
        return _FakeResponse(json.dumps([
            {"subject": "Alice", "subject_type": "PERSON", "relation": "works_at", "object": "Acme Corp",
             "object_type": "ORG", "confidence": 0.9, "evidence": "ev"},
        ]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)

    @dg.asset(name="raw_docs")
    def raw_docs():
        return pd.DataFrame({"doc_id": ["d1", "d2"], "body": ["Alice works at Acme Corp.", "Alice works at Acme Corp too."]})

    cls = getattr(mod, CLS)
    comp = cls(
        asset_name="kg_out", upstream_asset_key="raw_docs", id_column="doc_id", text_column="body",
        steps=[
            {"id": "chunks", "op": "chunk", "chunk_size": 50, "chunk_overlap": 5},
            {"id": "triples", "op": "extract", "method": "llm", "model": "gpt-4o-mini"},
            {"id": "resolved", "op": "resolve", "min_mentions": 1},
            {"id": "graph", "op": "write_graph", "provider": "networkx", "path": path},
        ],
    )
    comp_assets = comp.build_defs(None).assets
    result = dg.materialize([raw_docs] + list(comp_assets), resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    mats = result.asset_materializations_for_node("kg_out")
    md = mats[0].metadata
    assert md["node_count"].value == 2
    assert md["edge_count"].value == 1
    assert md["chunk_count"].value == 2
    assert md["entities_linked_to_chunks"].value == 2
    assert os.path.exists(path)
    preview = md["graph_preview"].value
    assert {n["name"] for n in preview["nodes"]} == {"Alice", "Acme Corp"}
    assert preview["edges"] == [{"source": "Alice", "target": "Acme Corp", "relation": "works_at", "weight": 2}]
    assert md["preview_truncated"].value is False


# ─── shared chunk-id contract: starting from a pre-chunked upstream ───────

def test_first_step_can_be_extract_when_upstream_is_already_chunked(mod, tmp_path, monkeypatch):
    """Simulates pointing upstream_asset_key at context_engineering_pipeline's own chunk-step
    output: already has chunk_id/content_hash/chunk_text, no raw `body` column at all."""
    path = str(tmp_path / "kg.json")

    def fake_completion(model, messages, api_key, temperature, **_):
        return _FakeResponse(json.dumps([{"subject": "Alice", "relation": "works_at", "object": "Acme"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)

    @dg.asset(name="pre_chunked")
    def pre_chunked():
        return pd.DataFrame([
            {"doc_id": "d1", "chunk_id": "d1_0", "chunk_index": 0, "total_chunks": 1,
             "chunk_text": "Alice works at Acme.", "content_hash": "h1"},
        ])

    cls = getattr(mod, CLS)
    comp = cls(
        asset_name="kg_out2", upstream_asset_key="pre_chunked", id_column="doc_id", text_column="body",
        steps=[
            {"id": "triples", "op": "extract", "method": "llm", "model": "gpt-4o-mini"},
            {"id": "resolved", "op": "resolve"},
            {"id": "graph", "op": "write_graph", "provider": "networkx", "path": path},
        ],
    )
    comp_assets = comp.build_defs(None).assets
    result = dg.materialize([pre_chunked] + list(comp_assets), resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success


def test_pre_chunked_upstream_without_chunk_id_raises_clear_error(mod, tmp_path):
    @dg.asset(name="not_chunked")
    def not_chunked():
        return pd.DataFrame({"doc_id": ["d1"], "body": ["text"]})

    cls = getattr(mod, CLS)
    comp = cls(
        asset_name="kg_out3", upstream_asset_key="not_chunked", id_column="doc_id", text_column="body",
        steps=[
            {"id": "triples", "op": "extract", "method": "llm", "model": "gpt-4o-mini"},
            {"id": "graph", "op": "write_graph", "provider": "networkx", "path": str(tmp_path / "kg.json")},
        ],
    )
    comp_assets = comp.build_defs(None).assets
    with pytest.raises(Exception, match="no 'chunk_id' column"):
        dg.materialize([not_chunked] + list(comp_assets), resources={"io_manager": dg.InMemoryIOManager()})


# ─── quarantine_source ──────────────────────────────────────────────────────

def _build_chroma_with_quarantine_flags(path: str, collection_name: str, flags: dict) -> None:
    """flags: {chunk_id: bool}. Real chromadb, no embeddings needed -- the quarantine check
    only reads metadata by id, never queries by vector."""
    import chromadb
    client = chromadb.PersistentClient(path=path)
    collection = client.get_or_create_collection(name=collection_name)
    ids = list(flags)
    collection.upsert(
        ids=ids, embeddings=[[0.0, 0.0]] * len(ids),
        metadatas=[{"feedback_quarantined": bool(v)} for v in flags.values()],
    )


def test_quarantine_source_drops_a_pre_chunked_quarantined_chunk_before_extraction(mod, tmp_path, monkeypatch):
    chroma_path = str(tmp_path / "chroma")
    _build_chroma_with_quarantine_flags(chroma_path, "kb_collection", {"d1_0": True, "d2_0": False})

    calls = []

    def fake_completion(model, messages, api_key, temperature, **_):
        calls.append(messages)
        return _FakeResponse(json.dumps([{"subject": "Alice", "relation": "works_at", "object": "Acme"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)

    @dg.asset(name="pre_chunked")
    def pre_chunked():
        return pd.DataFrame([
            {"doc_id": "d1", "chunk_id": "d1_0", "chunk_text": "Alice works at Acme.", "content_hash": "h1"},
            {"doc_id": "d2", "chunk_id": "d2_0", "chunk_text": "Bob founded Beta.", "content_hash": "h2"},
        ])

    cls = getattr(mod, CLS)
    comp = cls(
        asset_name="kg_q1", upstream_asset_key="pre_chunked", id_column="doc_id", text_column="body",
        quarantine_source={"connection_string": chroma_path, "collection_name": "kb_collection"},
        steps=[
            {"id": "triples", "op": "extract", "method": "llm", "model": "gpt-4o-mini"},
            {"id": "resolved", "op": "resolve"},
            {"id": "graph", "op": "write_graph", "provider": "networkx", "path": str(tmp_path / "kg.json")},
        ],
    )
    comp_assets = comp.build_defs(None).assets
    result = dg.materialize([pre_chunked] + list(comp_assets), resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    # Only the non-quarantined chunk (d2_0) should ever have reached extraction -- if d1_0
    # (quarantined) were still in the frame, this would be 2.
    assert len(calls) == 1


def test_quarantine_source_drops_a_freshly_chunked_quarantined_chunk(mod, tmp_path, monkeypatch):
    """Same check, but the chunk ids are produced by this component's own 'chunk' step
    rather than arriving pre-chunked -- the filter must also run right after that step.
    d1's single chunk is quarantined; d2's is not."""
    calls = []

    def fake_completion(model, messages, api_key, temperature, **_):
        calls.append(messages)
        return _FakeResponse(json.dumps([{"subject": "Alice", "relation": "works_at", "object": "Acme"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)

    @dg.asset(name="raw_docs")
    def raw_docs():
        return pd.DataFrame([
            {"doc_id": "d1", "body": "Alice works at Acme."},
            {"doc_id": "d2", "body": "Bob founded Beta."},
        ])

    cls = getattr(mod, CLS)
    # _do_chunk assigns chunk_id = f"{id_prefix}{source_id}_{i}" (no prefix by default, i=0
    # for a single-sentence chunk of this short text) -- see test_chunk_produces_expected_
    # columns_and_stable_hash above for the same convention.
    chroma_path = str(tmp_path / "chroma")
    _build_chroma_with_quarantine_flags(chroma_path, "kb_collection", {"d1_0": True, "d2_0": False})

    comp = cls(
        asset_name="kg_q2", upstream_asset_key="raw_docs", id_column="doc_id", text_column="body",
        quarantine_source={"connection_string": chroma_path, "collection_name": "kb_collection"},
        steps=[
            {"id": "chunk", "op": "chunk"},
            {"id": "triples", "op": "extract", "method": "llm", "model": "gpt-4o-mini"},
            {"id": "resolved", "op": "resolve"},
            {"id": "graph", "op": "write_graph", "provider": "networkx", "path": str(tmp_path / "kg.json")},
        ],
    )
    comp_assets = comp.build_defs(None).assets
    result = dg.materialize([raw_docs] + list(comp_assets), resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    # Only d2's chunk should ever have reached extraction -- if d1's (quarantined) were
    # still in the frame, this would be 2.
    assert len(calls) == 1


def test_quarantine_source_defaults_to_no_check(mod, tmp_path, monkeypatch):
    """Control: leaving quarantine_source unset changes nothing (the pre-existing behavior)."""
    calls = []

    def fake_completion(model, messages, api_key, temperature, **_):
        calls.append(messages)
        return _FakeResponse(json.dumps([{"subject": "Alice", "relation": "works_at", "object": "Acme"}]))

    import litellm
    monkeypatch.setattr(litellm, "completion", fake_completion)

    @dg.asset(name="pre_chunked")
    def pre_chunked():
        return pd.DataFrame([{"doc_id": "d1", "chunk_id": "d1_0", "chunk_text": "hello", "content_hash": "h1"}])

    cls = getattr(mod, CLS)
    comp = cls(
        asset_name="kg_q3", upstream_asset_key="pre_chunked", id_column="doc_id", text_column="body",
        steps=[
            {"id": "triples", "op": "extract", "method": "llm", "model": "gpt-4o-mini"},
            {"id": "resolved", "op": "resolve"},
            {"id": "graph", "op": "write_graph", "provider": "networkx", "path": str(tmp_path / "kg.json")},
        ],
    )
    comp_assets = comp.build_defs(None).assets
    result = dg.materialize([pre_chunked] + list(comp_assets), resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert len(calls) == 1  # unaffected: no quarantine_source configured


def test_first_step_must_be_chunk_or_extract(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="x", upstream_asset_key="y", id_column="id", text_column="t",
               steps=[{"id": "r", "op": "resolve"}])
    with pytest.raises(ValueError, match="the first step must be"):
        comp.build_defs(None)


# ─── execution_mode='sql': in-warehouse extraction + write_graph(provider='sql_tables') ────────
# Snowflake/Databricks extract SQL is checked for real syntactic validity with
# sqlglot.parse(sql, read=dialect); BigQuery's ML.GENERATE_TEXT table-function call has no sqlglot
# support as of sqlglot 28.0.0 (confirmed directly, same as context_engineering_pipeline's own
# ai_stubs.py note) so that one fragment is checked structurally instead, and the rest of the
# BigQuery query (JSON flattening, filtering, ROW_NUMBER) IS sqlglot-parsed. write_graph's
# MERGE/aggregation logic is executed for real against DuckDB (not one of the 3 supported
# warehouses, but DuckDB's own MERGE INTO + ARRAY_AGG are close enough to exercise the real control
# flow -- same stand-in technique assets/analytics/anomaly_detection's own tests use).

SOURCE_SQL = "SELECT doc_id, chunk_id, content_hash, chunk_text FROM support_kb_chunks"


@requires_sqlglot
@pytest.mark.parametrize("dialect,read,model", [
    ("snowflake_cortex", "snowflake", "llama3.1-70b"),
    ("databricks", "databricks", "databricks-meta-llama-3-1-70b-instruct"),
])
def test_sql_extract_query_is_valid_sql_for_dialect(mod, dialect, read, model):
    import sqlglot
    sql = mod._build_sql_extract_query(dialect, SOURCE_SQL, "doc_id", "chunk_text", model,
                                       ["PERSON", "ORG"], ["works_at"], 0.5, 5)
    parsed = sqlglot.parse(sql, read=read)
    assert len(parsed) == 1


@requires_sqlglot
def test_sql_extract_query_bigquery_structure_and_json_flattening_parses(mod):
    import sqlglot
    sql = mod._build_sql_extract_query("bigquery", SOURCE_SQL, "doc_id", "chunk_text",
                                       "my-project.my_dataset.my_model", None, None, 0.0, None)
    # ML.GENERATE_TEXT's MODEL/STRUCT table-function syntax has no sqlglot support as of 28.0.0 --
    # checked structurally against the real documented shape instead.
    assert "ML.GENERATE_TEXT(MODEL `my-project.my_dataset.my_model`," in sql
    assert "STRUCT(TRUE AS flatten_json_output)" in sql
    assert "ml_generate_text_llm_result AS raw_json" in sql
    # The rest (JSON_EXTRACT_SCALAR/SAFE.JSON_EXTRACT_ARRAY flattening, filtering) IS real BigQuery SQL.
    flatten_only = sql.split("joined AS (", 1)[1]
    flatten_only = "WITH joined AS (" + flatten_only
    sqlglot.parse(flatten_only, read="bigquery")


def test_sql_extract_query_unsupported_dialect_raises(mod):
    with pytest.raises(ValueError, match="unsupported sql_dialect"):
        mod._build_sql_extract_query("postgres", SOURCE_SQL, "doc_id", "chunk_text", "m", None, None)


@requires_sqlglot
@pytest.mark.parametrize("dialect,read", [
    ("snowflake_cortex", "snowflake"), ("databricks", "databricks"), ("bigquery", "bigquery"),
])
def test_sql_write_graph_ddl_and_merge_statements_are_valid_sql(mod, dialect, read):
    import sqlglot
    nodes_tbl, edges_tbl = mod._sql_nodes_edges_table_names("support_kg", dialect)
    for sql in (
        mod._build_sql_create_nodes_table(dialect, nodes_tbl),
        mod._build_sql_create_edges_table(dialect, edges_tbl),
        mod._build_sql_nodes_merge(nodes_tbl, mod._build_sql_nodes_agg_query("staging")),
        mod._build_sql_edges_merge(edges_tbl, mod._build_sql_edges_agg_query(dialect, "staging")),
    ):
        sqlglot.parse(sql, read=read)


class _Ctx:
    log = _Logger.log


@requires_duckdb
def test_do_write_graph_sql_upsert_merges_and_computes_stats(mod, monkeypatch):
    import duckdb
    # DuckDB stand-in: its parser doesn't accept Snowflake's untyped ARRAY/NUMBER column types, so
    # swap in DuckDB-native spellings for this one real-execution test only (production code still
    # emits the real Snowflake types -- checked separately by test_sql_write_graph_ddl_and_merge_statements_are_valid_sql).
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "array_string", "STRING[]")
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "int", "BIGINT")

    con = duckdb.connect()
    con.execute(
        "CREATE TABLE staging (doc_id STRING, chunk_id STRING, content_hash STRING, subject STRING, "
        "subject_type STRING, relation STRING, object STRING, object_type STRING, confidence DOUBLE, evidence STRING, "
        "subject_fields STRING, object_fields STRING)"
    )
    con.execute("""INSERT INTO staging VALUES
        ('d1','c1','h1','Alice','PERSON','works_at','Acme','ORG',0.9,'ev1',NULL,NULL),
        ('d2','c2','h2','Bob','PERSON','works_at','Acme','ORG',0.7,'ev2',NULL,NULL)
    """)
    session = mod._SqlSession(lambda s: con.execute(s), lambda s: con.execute(s).fetchall())

    stats = mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg", "upsert", False, 60, _Ctx())
    assert stats["node_count"] == 3
    assert stats["edge_count"] == 2
    assert stats["chunk_count"] == 2
    assert stats["entities_linked_to_chunks"] == 3
    assert stats["preview_truncated"] is False
    assert stats["conflict_groups_count"] == 0
    assert stats["conflicting_edges_count"] == 0
    assert {n["name"] for n in stats["graph_preview"]["nodes"]} == {"Alice", "Bob", "Acme"}
    nodes = dict((r[0], r[3]) for r in con.execute("SELECT * FROM kg_nodes").fetchall())
    assert nodes == {"Alice": 1, "Bob": 1, "Acme": 2}

    # Second run: only Alice-Acme triple present. Upsert REPLACES that edge's own provenance
    # (not accumulated with history, same as python mode's own upsert) but leaves Bob-Acme alone.
    con.execute("DELETE FROM staging")
    con.execute("INSERT INTO staging VALUES ('d1','c1','h1','Alice','PERSON','works_at','Acme','ORG',0.95,'ev1-updated',NULL,NULL)")
    mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg", "upsert", False, 60, _Ctx())
    edges = {(r[0], r[1]): (r[3], r[4]) for r in con.execute("SELECT * FROM kg_edges").fetchall()}
    assert edges[("Alice", "Acme")] == (["c1"], "ev1-updated")
    assert ("Bob", "Acme") in edges  # untouched by upsert


@requires_duckdb
def test_do_write_graph_sql_replace_all_clears_other_rows(mod, monkeypatch):
    import duckdb
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "array_string", "STRING[]")
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "int", "BIGINT")
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE staging (doc_id STRING, chunk_id STRING, content_hash STRING, subject STRING, "
        "subject_type STRING, relation STRING, object STRING, object_type STRING, confidence DOUBLE, evidence STRING, "
        "subject_fields STRING, object_fields STRING)"
    )
    con.execute("INSERT INTO staging VALUES ('d1','c1','h1','Alice','PERSON','works_at','Acme','ORG',0.9,'ev1',NULL,NULL)")
    session = mod._SqlSession(lambda s: con.execute(s), lambda s: con.execute(s).fetchall())
    mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg2", "upsert", False, 60, _Ctx())

    con.execute("DELETE FROM staging")
    con.execute("INSERT INTO staging VALUES ('d2','c2','h2','Zed','PERSON','works_at','Beta','ORG',0.9,'ev2',NULL,NULL)")
    mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg2", "replace_all", False, 60, _Ctx())
    names = {r[0] for r in con.execute("SELECT * FROM kg2_nodes").fetchall()}
    assert names == {"Zed", "Beta"}  # Alice/Acme gone


@requires_duckdb
def test_do_write_graph_sql_graph_preview_truncates(mod, monkeypatch):
    import duckdb
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "array_string", "STRING[]")
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "int", "BIGINT")
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE staging (doc_id STRING, chunk_id STRING, content_hash STRING, subject STRING, "
        "subject_type STRING, relation STRING, object STRING, object_type STRING, confidence DOUBLE, evidence STRING, "
        "subject_fields STRING, object_fields STRING)"
    )
    con.execute("""INSERT INTO staging VALUES
        ('d1','c1','h1','A','X','r1','B','X',0.9,'e1',NULL,NULL),
        ('d1','c1','h1','A','X','r2','C','X',0.9,'e2',NULL,NULL),
        ('d2','c2','h2','D','X','r3','E','X',0.9,'e3',NULL,NULL)
    """)
    session = mod._SqlSession(lambda s: con.execute(s), lambda s: con.execute(s).fetchall())
    stats = mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg3", "upsert", False, 2, _Ctx())
    assert stats["node_count"] == 5
    assert len(stats["graph_preview"]["nodes"]) == 2
    assert {n["name"] for n in stats["graph_preview"]["nodes"]} == {"A", "B"}
    assert stats["graph_preview"]["edges"] == [{"source": "A", "target": "B", "relation": "r1", "weight": 1}]
    assert stats["preview_truncated"] is True


@requires_duckdb
def test_do_write_graph_sql_replace_sources_not_supported(mod):
    session = mod._SqlSession(lambda s: None, lambda s: [])
    with pytest.raises(ValueError, match="replace_sources"):
        mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg", "replace_sources", False, 60, _Ctx())


@requires_duckdb
def test_do_write_graph_sql_prune_missing_sources_not_supported(mod):
    session = mod._SqlSession(lambda s: None, lambda s: [])
    with pytest.raises(ValueError, match="prune_missing_sources"):
        mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg", "upsert", False, 60, _Ctx(), prune_missing_sources=True)


@requires_duckdb
def test_do_write_graph_sql_replace_all_refused_when_partitioned(mod):
    session = mod._SqlSession(lambda s: None, lambda s: [])
    with pytest.raises(ValueError, match="replace_all"):
        mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg", "replace_all", True, 60, _Ctx())


def test_do_write_graph_sql_bad_sync_mode_raises(mod):
    session = mod._SqlSession(lambda s: None, lambda s: [])
    with pytest.raises(ValueError, match="sync_mode"):
        mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg", "bogus", False, 60, _Ctx())


# ─── execution_mode='sql': build_defs-level validation ─────────────────────────────────────────

def test_sql_mode_requires_valid_sql_dialect(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="sql",
               source={"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL},
               steps=[{"id": "t", "op": "extract", "model": "m"}, {"id": "g", "op": "write_graph", "output_table": "kg"}])
    with pytest.raises(ValueError, match="sql_dialect"):
        comp.build_defs(None)


def test_sql_mode_requires_exactly_extract_then_write_graph_steps(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="sql", sql_dialect="snowflake_cortex",
               source={"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL},
               steps=[{"id": "c", "op": "chunk"}, {"id": "t", "op": "extract", "model": "m"}, {"id": "g", "op": "write_graph", "output_table": "kg"}])
    with pytest.raises(ValueError, match="requires either two steps"):
        comp.build_defs(None)


def test_sql_mode_accepts_three_step_detect_conflicts_shape(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="sql", sql_dialect="snowflake_cortex",
               source={"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL},
               steps=[{"id": "t", "op": "extract", "model": "m"}, {"id": "dc", "op": "detect_conflicts"},
                      {"id": "g", "op": "write_graph", "output_table": "kg"}])
    defs = comp.build_defs(None)
    assert len(defs.assets) == 1


def test_sql_mode_rejects_bad_detect_conflicts_position(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="sql", sql_dialect="snowflake_cortex",
               source={"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL},
               steps=[{"id": "dc", "op": "detect_conflicts"}, {"id": "t", "op": "extract", "model": "m"},
                      {"id": "g", "op": "write_graph", "output_table": "kg"}])
    with pytest.raises(ValueError, match="requires either two steps"):
        comp.build_defs(None)


def test_sql_mode_rejects_spacy_method(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="sql", sql_dialect="snowflake_cortex",
               source={"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL},
               steps=[{"id": "t", "op": "extract", "method": "spacy"}, {"id": "g", "op": "write_graph", "output_table": "kg"}])
    with pytest.raises(ValueError, match="method='llm'"):
        comp.build_defs(None)


def test_sql_mode_rejects_non_sql_tables_provider(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="sql", sql_dialect="snowflake_cortex",
               source={"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL},
               steps=[{"id": "t", "op": "extract", "model": "m"}, {"id": "g", "op": "write_graph", "provider": "networkx", "output_table": "kg"}])
    with pytest.raises(ValueError, match="sql_tables"):
        comp.build_defs(None)


def test_sql_mode_rejects_upstream_asset_key(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="sql", sql_dialect="snowflake_cortex",
               upstream_asset_key="chunks",
               steps=[{"id": "t", "op": "extract", "model": "m"}, {"id": "g", "op": "write_graph", "output_table": "kg"}])
    with pytest.raises(ValueError, match="upstream_asset_key"):
        comp.build_defs(None)


def test_sql_mode_requires_warehouse_query_source(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="sql", sql_dialect="snowflake_cortex",
               steps=[{"id": "t", "op": "extract", "model": "m"}, {"id": "g", "op": "write_graph", "output_table": "kg"}])
    with pytest.raises(ValueError, match="source"):
        comp.build_defs(None)


def test_bad_execution_mode_raises(mod):
    cls = getattr(mod, CLS)
    comp = cls(asset_name="kg", id_column="doc_id", text_column="chunk_text", execution_mode="rust",  # type: ignore[arg-type]
               upstream_asset_key="x", steps=[{"id": "c", "op": "chunk"}])
    with pytest.raises(ValueError, match="execution_mode"):
        comp.build_defs(None)


# ─── execution_mode='sql': full orchestration (_run_knowledge_graph_sql_mode) ──────────────────

@requires_duckdb
def test_run_knowledge_graph_sql_mode_end_to_end(mod, monkeypatch):
    """Full orchestration against a real DuckDB-backed resource: partition-placeholder-free path,
    staging table created then dropped, final Output/metadata shape. The extract step's own SQL
    generation (_build_sql_extract_query) is swapped for a trivial literal-values SELECT so this
    doesn't need a real warehouse LLM function -- that generation is covered separately by the
    sqlglot-parse tests above; this test is about the surrounding control flow."""
    import duckdb

    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "array_string", "STRING[]")
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "int", "BIGINT")

    def _fake_extract_query(dialect, source_sql, id_column, text_column, model, entity_types, relation_types, min_confidence=0.0,
                             max_triples_per_chunk=None, timestamp_column=None, entity_schema=None, closed_vocabulary=False,
                             on_invalid_field="drop_field"):
        return (
            "SELECT * FROM (VALUES ('d1','c1','h1','Alice','PERSON','works_at','Acme','ORG',0.9,'ev1',CAST(NULL AS VARCHAR),CAST(NULL AS VARCHAR))) "
            "AS t(doc_id, chunk_id, content_hash, subject, subject_type, relation, object, object_type, confidence, evidence, "
            "subject_fields, object_fields)"
        )
    monkeypatch.setattr(mod, "_build_sql_extract_query", _fake_extract_query)

    con = duckdb.connect()

    class _FakeResource:
        def get_connection(self):
            import contextlib as _cl
            @_cl.contextmanager
            def _cm():
                yield con
            return _cm()

    class _FakeResources:
        wh = _FakeResource()

    class _FakeCtx:
        log = _Logger.log
        resources = _FakeResources()
        has_partition_key = False
        has_partition_key_range = False

    out = mod._run_knowledge_graph_sql_mode(
        _FakeCtx(), [{"id": "t", "op": "extract", "model": "gpt-oss"}, {"id": "g", "op": "write_graph", "output_table": "e2e_kg"}],
        {"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL}, "snowflake_cortex", "doc_id", "chunk_text", False,
    )
    assert out.value is None
    assert out.metadata["node_count"].value == 2
    assert out.metadata["edge_count"].value == 1
    assert out.metadata["sql_dialect"].value == "snowflake_cortex"
    assert out.metadata["execution_mode"].value == "sql"
    # staging table was cleaned up
    staging_tables = [r[0] for r in con.execute("SHOW TABLES").fetchall() if "staging" in r[0]]
    assert staging_tables == []


@requires_duckdb
def test_run_knowledge_graph_sql_mode_requires_extract_model(mod):
    class _FakeCtx:
        log = _Logger.log
        has_partition_key = False
        has_partition_key_range = False

    with pytest.raises(ValueError, match="requires `model`"):
        mod._run_knowledge_graph_sql_mode(
            _FakeCtx(), [{"id": "t", "op": "extract"}, {"id": "g", "op": "write_graph", "output_table": "kg"}],
            {"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL}, "snowflake_cortex", "doc_id", "chunk_text", False,
        )


# ─── write_graph (rdflib, write-only) ───────────────────────────────────────

def _rdflib_triples_df():
    return pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme Corp", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
        {"doc_id": "d2", "chunk_id": "c2", "content_hash": "h2", "subject": "Bob", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme Corp", "object_type": "ORG", "confidence": 0.8, "evidence": "ev2"},
    ])


@requires_rdflib
def test_write_graph_rdflib_round_trips_subject_predicate_object_and_label(mod, tmp_path):
    import rdflib
    from rdflib import RDF, RDFS
    path = str(tmp_path / "kg.ttl")
    out = mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert out.attrs["stats"]["node_count"] == 3
    assert out.attrs["stats"]["edge_count"] == 2

    g = rdflib.Graph()
    g.parse(path, format="turtle")
    labels = {str(o) for o in g.objects(None, RDFS.label)}
    assert {"Alice", "Bob", "Acme Corp"} <= labels
    alice = next(s for s, o in g.subject_objects(RDFS.label) if str(o) == "Alice")
    acme = next(s for s, o in g.subject_objects(RDFS.label) if str(o) == "Acme Corp")
    works_at = next(p for s, p, o in g if s == alice and o == acme)
    assert str(g.value(works_at, RDFS.label)) == "works_at"

    # the reified statement for Alice -> works_at -> Acme carries confidence/evidence
    stmts = [s for s in g.subjects(RDF.type, RDF.Statement)
             if g.value(s, RDF.subject) == alice and g.value(s, RDF.object) == acme]
    assert len(stmts) == 1
    stmt = stmts[0]
    assert str(g.value(stmt, RDF.predicate)) == str(works_at)


@requires_rdflib
def test_write_graph_rdflib_confidence_and_evidence_on_statement(mod, tmp_path):
    import rdflib
    from rdflib import Namespace, RDF, RDFS
    path = str(tmp_path / "kg.ttl")
    mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path}, "doc_id", _Logger(), partitioned=False)
    g = rdflib.Graph()
    g.parse(path, format="turtle")
    NS = Namespace(mod._RDFLIB_DEFAULT_NAMESPACE)
    alice = next(s for s, o in g.subject_objects(RDFS.label) if str(o) == "Alice")
    stmt = next(s for s in g.subjects(RDF.type, RDF.Statement) if g.value(s, RDF.subject) == alice)
    assert float(g.value(stmt, NS["confidence"])) == pytest.approx(0.9)
    assert str(g.value(stmt, NS["evidence"])) == "ev1"
    assert int(g.value(stmt, NS["mentionCount"])) == 1


@requires_rdflib
def test_write_graph_rdflib_upsert_does_not_duplicate_statements(mod, tmp_path):
    import rdflib
    from rdflib import RDF
    path = str(tmp_path / "kg.ttl")
    mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path}, "doc_id", _Logger(), partitioned=False)
    out2 = mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert out2.attrs["stats"]["edge_count"] == 2
    g = rdflib.Graph()
    g.parse(path, format="turtle")
    assert len(list(g.subjects(RDF.type, RDF.Statement))) == 2


@requires_rdflib
def test_write_graph_rdflib_replace_all_clears_prior_content(mod, tmp_path):
    import rdflib
    from rdflib import RDF
    path = str(tmp_path / "kg.ttl")
    mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path}, "doc_id", _Logger(), partitioned=False)
    df2 = pd.DataFrame([
        {"doc_id": "d3", "chunk_id": "c3", "content_hash": "h3", "subject": "Carol", "subject_type": "PERSON",
         "relation": "works_at", "object": "Beta Inc", "object_type": "ORG", "confidence": 0.7, "evidence": "ev3"},
    ])
    out = mod._do_write_graph(df2, {"provider": "rdflib", "path": path, "sync_mode": "replace_all"}, "doc_id", _Logger(), partitioned=False)
    assert out.attrs["stats"]["node_count"] == 2
    assert out.attrs["stats"]["edge_count"] == 1
    g = rdflib.Graph()
    g.parse(path, format="turtle")
    labels = {str(o) for _, o in g.subject_objects(rdflib.RDFS.label)}
    assert "Alice" not in labels
    assert "Carol" in labels


@requires_rdflib
def test_write_graph_rdflib_replace_sources_not_supported(mod, tmp_path):
    path = str(tmp_path / "kg.ttl")
    with pytest.raises(ValueError, match="replace_sources"):
        mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path, "sync_mode": "replace_sources"}, "doc_id", _Logger(), partitioned=False)


@requires_rdflib
def test_write_graph_rdflib_prune_missing_sources_not_supported(mod, tmp_path):
    path = str(tmp_path / "kg.ttl")
    with pytest.raises(ValueError, match="prune_missing_sources"):
        mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path, "prune_missing_sources": True}, "doc_id", _Logger(), partitioned=False)


@requires_rdflib
def test_write_graph_rdflib_path_accepts_a_real_fsspec_url(mod, tmp_path):
    import rdflib
    path = f"file://{tmp_path}/kg.ttl"
    mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path}, "doc_id", _Logger(), partitioned=False)
    assert os.path.exists(tmp_path / "kg.ttl")
    g = rdflib.Graph()
    g.parse(path, format="turtle")
    assert len(g) > 0


@requires_rdflib
def test_write_graph_rdflib_persists_conflict_status_from_detect_conflicts(mod, tmp_path):
    import rdflib
    from rdflib import Namespace, RDF, RDFS
    conflict_df = pd.DataFrame([
        {"subject": "Acme Corp", "relation": "headquarters", "object": "Seattle", "chunk_id": "c1", "doc_id": "d1"},
        {"subject": "Acme Corp", "relation": "headquarters", "object": "Seattle", "chunk_id": "c2", "doc_id": "d2"},
        {"subject": "Acme Corp", "relation": "headquarters", "object": "Austin", "chunk_id": "c3", "doc_id": "d3"},
    ])
    flagged = mod._do_detect_conflicts(conflict_df, {}, _Logger())
    path = str(tmp_path / "kg.ttl")
    mod._do_write_graph(flagged, {"provider": "rdflib", "path": path}, "doc_id", _Logger(), partitioned=False)
    g = rdflib.Graph()
    g.parse(path, format="turtle")
    NS = Namespace(mod._RDFLIB_DEFAULT_NAMESPACE)
    acme = next(s for s, o in g.subject_objects(RDFS.label) if str(o) == "Acme Corp")
    seattle = next(s for s, o in g.subject_objects(RDFS.label) if str(o) == "Seattle")
    austin = next(s for s, o in g.subject_objects(RDFS.label) if str(o) == "Austin")
    seattle_stmt = next(s for s in g.subjects(RDF.type, RDF.Statement)
                        if g.value(s, RDF.subject) == acme and g.value(s, RDF.object) == seattle)
    austin_stmt = next(s for s in g.subjects(RDF.type, RDF.Statement)
                       if g.value(s, RDF.subject) == acme and g.value(s, RDF.object) == austin)
    assert str(g.value(seattle_stmt, NS["conflictStatus"])) == "majority"
    assert str(g.value(austin_stmt, NS["conflictStatus"])) == "minority"


@requires_rdflib
def test_write_graph_rdflib_invalid_sync_mode_raises(mod, tmp_path):
    path = str(tmp_path / "kg.ttl")
    with pytest.raises(ValueError, match="sync_mode"):
        mod._do_write_graph(_rdflib_triples_df(), {"provider": "rdflib", "path": path, "sync_mode": "bogus"}, "doc_id", _Logger(), partitioned=False)


# ─── execution_mode='sql': detect_conflicts + entity_schema (warehouse-native port) ────────────
# Real logic (ranking, JSON-field validation) is checked for real against DuckDB (snowflake_cortex
# dialect, the same stand-in technique the rest of this file's SQL-mode tests already use); full
# cross-dialect syntax validity is checked with sqlglot the same way _build_sql_extract_query's own
# dialect branches already are.

@requires_sqlglot
@pytest.mark.parametrize("dialect,read", [("snowflake_cortex", "snowflake"), ("databricks", "databricks")])
def test_sql_detect_conflicts_query_is_valid_sql_for_dialect(mod, dialect, read):
    import sqlglot
    edges_agg = mod._build_sql_edges_agg_query(dialect, "staging", timestamp_column="updated_at")
    q = mod._build_sql_detect_conflicts_query(dialect, edges_agg, "updated_at", 1)
    sqlglot.parse(q, read=read)


@requires_sqlglot
def test_sql_detect_conflicts_query_bigquery_parses(mod):
    import sqlglot
    edges_agg = mod._build_sql_edges_agg_query("bigquery", "staging")
    q = mod._build_sql_detect_conflicts_query("bigquery", edges_agg, None, 1)
    sqlglot.parse(q, read="bigquery")


@requires_sqlglot
@pytest.mark.parametrize("dialect,read", [("snowflake_cortex", "snowflake"), ("databricks", "databricks")])
def test_sql_extract_query_with_entity_schema_is_valid_sql_for_dialect(mod, dialect, read):
    import sqlglot
    schema = {"PERSON": {"fields": {"role": {"type": "string", "required": True}, "seniority": {"type": "enum", "values": ["junior", "senior"]}, "age": {"type": "number"}}}}
    model = {"snowflake_cortex": "llama3.1-70b", "databricks": "db-model"}[dialect]
    sql = mod._build_sql_extract_query(dialect, SOURCE_SQL, "doc_id", "chunk_text", model, None, None, 0.0, None,
                                       None, schema, True, "drop_entity")
    sqlglot.parse(sql, read=read)


@requires_sqlglot
def test_sql_extract_query_with_entity_schema_bigquery_structure_and_flattening_parses(mod):
    import sqlglot
    # Same ML.GENERATE_TEXT-isn't-sqlglot-parseable limitation as the base extract test (sqlglot
    # 28.0.0) -- check that call structurally, and sqlglot-parse the rest (JSON flattening,
    # entity_schema field validation, closed_vocabulary filtering) as real BigQuery SQL.
    schema = {"PERSON": {"fields": {"role": {"type": "string", "required": True}, "seniority": {"type": "enum", "values": ["junior", "senior"]}, "age": {"type": "number"}}}}
    sql = mod._build_sql_extract_query("bigquery", SOURCE_SQL, "doc_id", "chunk_text", "proj.ds.model", None, None, 0.0, None,
                                       None, schema, True, "drop_entity")
    assert "ML.GENERATE_TEXT(MODEL `proj.ds.model`," in sql
    flatten_only = sql.split("joined AS (", 1)[1]
    flatten_only = "WITH joined AS (" + flatten_only
    sqlglot.parse(flatten_only, read="bigquery")


@requires_duckdb
def test_do_write_graph_sql_detect_conflicts_majority_minority(mod, monkeypatch):
    import duckdb
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "array_string", "STRING[]")
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "int", "BIGINT")
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE staging (doc_id STRING, chunk_id STRING, content_hash STRING, subject STRING, "
        "subject_type STRING, relation STRING, object STRING, object_type STRING, confidence DOUBLE, evidence STRING, "
        "subject_fields STRING, object_fields STRING)"
    )
    con.execute("""INSERT INTO staging VALUES
        ('d1','c1','h1','Acme',NULL,'hq','Seattle',NULL,0.9,'ev1',NULL,NULL),
        ('d2','c2','h2','Acme',NULL,'hq','Seattle',NULL,0.9,'ev2',NULL,NULL),
        ('d3','c3','h3','Acme',NULL,'hq','Austin',NULL,0.9,'ev3',NULL,NULL),
        ('d4','c4','h4','Bob',NULL,'title','Engineer',NULL,0.9,'ev4',NULL,NULL)
    """)
    # DuckDB stand-in: Snowflake's OBJECT_CONSTRUCT/TO_JSON aren't DuckDB builtins -- swap for
    # DuckDB's own JSON builders for this one real-execution test only (production code still emits
    # the real Snowflake functions, checked separately by the sqlglot-parse tests above).
    orig_build = mod._build_sql_detect_conflicts_query
    def _patched(dialect, edges_agg_sql, timestamp_column, min_support):
        q = orig_build(dialect, edges_agg_sql, timestamp_column, min_support)
        return (q.replace("OBJECT_CONSTRUCT('object', ws2.target, 'mention_count', ws2.mention_count, 'status', ws2.conflict_status)",
                           "json_object('object', ws2.target, 'mention_count', ws2.mention_count, 'status', ws2.conflict_status)")
                 .replace("TO_JSON(ARRAY_AGG(", "to_json(list("))
    monkeypatch.setattr(mod, "_build_sql_detect_conflicts_query", _patched)

    session = mod._SqlSession(lambda s: con.execute(s), lambda s: con.execute(s).fetchall())
    stats = mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg", "upsert", False, 60, _Ctx(),
                                    detect_conflicts_cfg={})
    assert stats["conflict_groups_count"] == 1
    assert stats["conflicting_edges_count"] == 1
    edges = {(r[0], r[1]): (r[8], r[9]) for r in con.execute("SELECT * FROM kg_edges").fetchall()}  # (status, competing_objects)
    assert edges[("Acme", "Seattle")][0] == "majority"
    assert edges[("Acme", "Austin")][0] == "minority"
    assert edges[("Bob", "Engineer")][0] == "sole"
    assert edges[("Bob", "Engineer")][1] is None
    import json
    seattle_competitors = json.loads(edges[("Acme", "Seattle")][1])
    assert seattle_competitors == [{"object": "Austin", "mention_count": 1, "status": "minority"}]


@requires_duckdb
def test_do_write_graph_sql_detect_conflicts_timestamp_current_superseded(mod, monkeypatch):
    import duckdb
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "array_string", "STRING[]")
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "int", "BIGINT")
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE staging (doc_id STRING, chunk_id STRING, content_hash STRING, subject STRING, "
        "subject_type STRING, relation STRING, object STRING, object_type STRING, confidence DOUBLE, evidence STRING, "
        "subject_fields STRING, object_fields STRING, updated_at TIMESTAMP)"
    )
    con.execute("""INSERT INTO staging VALUES
        ('d1','c1','h1','Acme',NULL,'hq','Seattle',NULL,0.9,'ev1',NULL,NULL,'2024-01-01'),
        ('d2','c2','h2','Acme',NULL,'hq','Seattle',NULL,0.9,'ev2',NULL,NULL,'2024-02-01'),
        ('d3','c3','h3','Acme',NULL,'hq','Austin',NULL,0.9,'ev3',NULL,NULL,'2024-06-01')
    """)
    orig_build = mod._build_sql_detect_conflicts_query
    def _patched(dialect, edges_agg_sql, timestamp_column, min_support):
        q = orig_build(dialect, edges_agg_sql, timestamp_column, min_support)
        return (q.replace("OBJECT_CONSTRUCT('object', ws2.target, 'mention_count', ws2.mention_count, 'status', ws2.conflict_status)",
                           "json_object('object', ws2.target, 'mention_count', ws2.mention_count, 'status', ws2.conflict_status)")
                 .replace("TO_JSON(ARRAY_AGG(", "to_json(list("))
    monkeypatch.setattr(mod, "_build_sql_detect_conflicts_query", _patched)

    session = mod._SqlSession(lambda s: con.execute(s), lambda s: con.execute(s).fetchall())
    mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "kg_ts", "upsert", False, 60, _Ctx(),
                            detect_conflicts_cfg={"timestamp_column": "updated_at"})
    edges = {(r[0], r[1]): r[8] for r in con.execute("SELECT * FROM kg_ts_edges").fetchall()}
    assert edges[("Acme", "Austin")] == "current"  # newest, despite fewer mentions
    assert edges[("Acme", "Seattle")] == "superseded"


@requires_duckdb
def test_do_write_graph_sql_migrates_an_older_table_missing_new_columns(mod, monkeypatch):
    """A table created by a pre-detect_conflicts/entity_schema version of this component (just the
    original 7 edge columns / 4 node columns) must gain the new columns via ALTER TABLE, not crash."""
    import duckdb
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "array_string", "STRING[]")
    monkeypatch.setitem(mod._SQL_TYPES["snowflake_cortex"], "int", "BIGINT")
    con = duckdb.connect()
    con.execute("CREATE TABLE old_nodes (id STRING, name STRING, type STRING, mentions BIGINT)")
    con.execute("CREATE TABLE old_edges (source STRING, target STRING, relation STRING, chunk_ids STRING[], evidence STRING, confidence DOUBLE, mention_count BIGINT)")
    con.execute(
        "CREATE TABLE staging (doc_id STRING, chunk_id STRING, content_hash STRING, subject STRING, "
        "subject_type STRING, relation STRING, object STRING, object_type STRING, confidence DOUBLE, evidence STRING, "
        "subject_fields STRING, object_fields STRING)"
    )
    con.execute("INSERT INTO staging VALUES ('d1','c1','h1','Alice','PERSON','works_at','Acme','ORG',0.9,'ev1',NULL,NULL)")
    session = mod._SqlSession(lambda s: con.execute(s), lambda s: con.execute(s).fetchall())
    stats = mod._do_write_graph_sql(session, "snowflake_cortex", "staging", "old", "upsert", False, 60, _Ctx())
    assert stats["node_count"] == 2
    assert "fields" in mod._sql_table_columns(session, "snowflake_cortex", "old_nodes")
    assert {"conflict_group_id", "conflict_status", "competing_objects"} <= set(mod._sql_table_columns(session, "snowflake_cortex", "old_edges"))


def test_sql_extract_query_entity_schema_closed_vocabulary_filters_undeclared_type(mod):
    schema = {"PERSON": {"fields": {}}}
    sql = mod._build_sql_extract_query("snowflake_cortex", SOURCE_SQL, "doc_id", "chunk_text", "m", None, None, 0.0, None,
                                       None, schema, True, "drop_field")
    assert "subject_type IN ('PERSON')" in sql
    assert "object_type IN ('PERSON')" in sql


def test_sql_extract_query_entity_schema_drop_entity_adds_required_field_filter(mod):
    schema = {"PERSON": {"fields": {"role": {"type": "string", "required": True}}}}
    sql = mod._build_sql_extract_query("snowflake_cortex", SOURCE_SQL, "doc_id", "chunk_text", "m", None, None, 0.0, None,
                                       None, schema, False, "drop_entity")
    assert "subject_required_ok" in sql and "object_required_ok" in sql
    assert "WHERE subject IS NOT NULL AND relation IS NOT NULL AND object IS NOT NULL AND subject_required_ok AND object_required_ok" in sql


def test_sql_extract_query_entity_schema_unset_is_byte_identical_to_prior_shape(mod):
    """No entity_schema, no timestamp_column: the FINAL output is the original 8 columns plus
    subject_fields/object_fields (always NULL, harmless), same WHERE, no closed_vocabulary/
    required-field filters added -- confirming zero behavior change for anyone not using the new
    feature. subject_required_ok/object_required_ok are always computed in the intermediate `flat`
    CTE (literal TRUE when entity_schema is unset) but never reach the final SELECT or its WHERE
    unless on_invalid_field='drop_entity' is actually configured."""
    sql = mod._build_sql_extract_query("snowflake_cortex", SOURCE_SQL, "doc_id", "chunk_text", "m", None, None, 0.0, None)
    final = sql.rsplit(")\n", 1)[-1]  # the SELECT after the last CTE's closing paren
    assert "subject_fields" in final and "object_fields" in final  # always-present, always-NULL columns
    assert "required_ok" not in final
    assert "subject_type IN (" not in sql
    assert "WHERE subject IS NOT NULL AND relation IS NOT NULL AND object IS NOT NULL" in sql


class _CtxWithResources:
    """on_invalid_field is validated at RUN time (read from the raw step dict, not a Pydantic field),
    not at build_defs time -- this fake context lets _run_knowledge_graph_sql_mode get far enough
    (past the resource_key/bound_sql setup) to reach that check without needing a real warehouse
    connection, since the ValueError raises before _sql_session is ever entered."""
    log = _Logger.log
    class resources:
        wh = None
    has_partition_key = False
    has_partition_key_range = False


def test_sql_mode_rejects_bad_on_invalid_field(mod):
    with pytest.raises(ValueError, match="on_invalid_field"):
        mod._run_knowledge_graph_sql_mode(
            _CtxWithResources(), [{"id": "t", "op": "extract", "model": "m", "on_invalid_field": "bogus"},
                                  {"id": "g", "op": "write_graph", "output_table": "kg"}],
            {"kind": "warehouse_query", "resource_key": "wh", "sql": SOURCE_SQL}, "snowflake_cortex", "doc_id", "chunk_text", False,
        )


# ─── write_graph: timestamp_column / per-mention timestamps ────────────────────────────────

def test_write_graph_timestamp_column_persists_per_mention_timestamps(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Acme Corp", "subject_type": "ORG",
         "relation": "headquarters", "object": "Seattle", "object_type": None, "confidence": 0.9, "evidence": "ev1",
         "observed_at": "2024-01-01"},
        {"doc_id": "d2", "chunk_id": "c2", "content_hash": "h2", "subject": "Acme Corp", "subject_type": "ORG",
         "relation": "headquarters", "object": "Austin", "object_type": None, "confidence": 0.9, "evidence": "ev2",
         "observed_at": "2024-06-01"},
    ])
    mod._do_write_graph(df, {"provider": "networkx", "path": path, "timestamp_column": "observed_at"}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    seattle_edge = list(g.get_edge_data("Acme Corp", "Seattle").values())[0]
    austin_edge = list(g.get_edge_data("Acme Corp", "Austin").values())[0]
    assert seattle_edge["timestamps"] == ["2024-01-01T00:00:00+00:00"]
    assert austin_edge["timestamps"] == ["2024-06-01T00:00:00+00:00"]


def test_write_graph_without_timestamp_column_still_stamps_wall_clock_time(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    mod._do_write_graph(df, {"provider": "networkx", "path": path}, "doc_id", _Logger(), partitioned=False)
    g = mod._build_networkx_graph(path)
    edge_data = list(g.get_edge_data("Alice", "Acme").values())[0]
    assert len(edge_data["timestamps"]) == 1
    from datetime import datetime
    datetime.fromisoformat(edge_data["timestamps"][0])  # must parse as a real ISO timestamp


def test_write_graph_unknown_timestamp_column_raises(mod, tmp_path):
    path = str(tmp_path / "kg.json")
    df = pd.DataFrame([
        {"doc_id": "d1", "chunk_id": "c1", "content_hash": "h1", "subject": "Alice", "subject_type": "PERSON",
         "relation": "works_at", "object": "Acme", "object_type": "ORG", "confidence": 0.9, "evidence": "ev1"},
    ])
    with pytest.raises(ValueError, match="timestamp_column"):
        mod._do_write_graph(df, {"provider": "networkx", "path": path, "timestamp_column": "nope"}, "doc_id", _Logger(), partitioned=False)
