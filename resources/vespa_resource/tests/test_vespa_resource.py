"""VespaResource tests. Mocks pyvespa's `Vespa` application client only -- the resource's
own feed/get/delete/query logic and request shapes run for real against the fake."""
from .conftest import FakeVespaApp


def _resource(mod, monkeypatch, docs=None):
    comp = mod.VespaResourceComponent(
        endpoint_url="http://localhost", port=8080, schema_name="dcctest",
    )
    defs = comp.build_defs(context=None)
    resource = defs.resources["vespa_resource"]
    fake = FakeVespaApp(docs=docs if docs is not None else {})
    # Patch the real `vespa.application.Vespa` constructor that `_app()` calls, not an
    # attribute on `resource` itself: `resource` is a frozen pydantic ConfigurableResource
    # (confirmed: dg.ConfigurableResource.model_config has frozen=True), and setting an
    # arbitrary instance attribute on a frozen model -- even an undeclared one like `_app`,
    # which is a plain method, not a field -- raised a real pydantic ValidationError
    # ("Instance is frozen") in CI (both Python 3.10 and 3.12), even though the exact same
    # pydantic/pydantic-core/dagster versions never reproduced this locally. Patching the
    # dependency `_app()` constructs, instead of `_app` itself, sidesteps the whole class of
    # frozen-instance setattr behavior regardless of why it differed.
    monkeypatch.setattr("vespa.application.Vespa", lambda *a, **k: fake)
    return resource, fake


def test_build_defs_registers_under_resource_key(mod):
    comp = mod.VespaResourceComponent(endpoint_url="http://localhost", schema_name="s")
    defs = comp.build_defs(context=None)
    assert "vespa_resource" in defs.resources
    assert isinstance(defs.resources["vespa_resource"], mod.VespaResource)


def test_custom_resource_key_is_honored(mod):
    comp = mod.VespaResourceComponent(resource_key="my_vespa", endpoint_url="http://localhost", schema_name="s")
    defs = comp.build_defs(context=None)
    assert "my_vespa" in defs.resources
    assert "vespa_resource" not in defs.resources


def test_feed_document_calls_feed_data_point_with_schema_and_fields(mod, monkeypatch):
    resource, fake = _resource(mod, monkeypatch)
    result = resource.feed_document("doc1", {"doc_id": "doc1", "text": "hello world"})
    assert result["status_code"] == 200
    assert fake.calls[0] == ("feed", "dcctest", "doc1", {"doc_id": "doc1", "text": "hello world"})
    assert fake.docs["doc1"] == {"doc_id": "doc1", "text": "hello world"}


def test_get_document_returns_fields_dict(mod, monkeypatch):
    resource, fake = _resource(mod, monkeypatch, docs={"doc1": {"doc_id": "doc1", "text": "hi"}})
    result = resource.get_document("doc1")
    assert result == {"fields": {"doc_id": "doc1", "text": "hi"}, "id": "id:dcctest:dcctest::doc1"}


def test_get_document_returns_none_on_404(mod, monkeypatch):
    resource, fake = _resource(mod, monkeypatch)
    assert resource.get_document("missing") is None


def test_delete_document_removes_it(mod, monkeypatch):
    resource, fake = _resource(mod, monkeypatch, docs={"doc1": {"doc_id": "doc1", "text": "hi"}})
    result = resource.delete_document("doc1")
    assert result["status_code"] == 200
    assert resource.get_document("doc1") is None


def test_query_with_query_text_builds_userquery_yql(mod, monkeypatch):
    resource, fake = _resource(mod, monkeypatch, docs={
        "doc1": {"doc_id": "doc1", "text": "Dagster orchestrates pipelines"},
        "doc2": {"doc_id": "doc2", "text": "Airflow is a scheduler"},
    })
    results = resource.query(query_text="orchestrates")
    assert results == [{"doc_id": "doc1", "text": "Dagster orchestrates pipelines"}]
    sent_body = fake.calls[-1][1]
    assert sent_body["yql"] == "select * from sources dcctest where userQuery()"
    assert sent_body["query"] == "orchestrates"
    assert sent_body["type"] == "any"


def test_query_with_explicit_yql_overrides_default(mod, monkeypatch):
    resource, fake = _resource(mod, monkeypatch, docs={"doc1": {"doc_id": "doc1", "text": "hi"}})
    resource.query(yql="select * from sources dcctest where true")
    sent_body = fake.calls[-1][1]
    assert sent_body["yql"] == "select * from sources dcctest where true"
    assert "query" not in sent_body


def test_get_form_config_label(mod):
    config = mod.VespaResourceComponent.get_form_config()
    assert config.label == "Vespa Resource"
