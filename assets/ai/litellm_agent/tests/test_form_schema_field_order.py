"""Regression test for a real Dagster-core form bug: ``get_form_config()``'s auto-generated
uiSchema ``ui:order`` list is built from the component's raw pydantic field names
(``dagster.components.resolved.base.derive_model_type``: ``"ui:order": list(model_fields.keys())``),
while the JSON Schema's ``properties`` dict is keyed by each field's pydantic *alias* when one is
set (``model_json_schema()``'s default ``by_alias=True``). A field declared with
``Field(alias=...)`` whose Python attribute name differs from its alias -- as ``model_id: str =
Field(alias="model", ...)`` used to be here -- produces a ``properties`` entry under the alias
but a ``ui:order`` entry under the raw field name, so the alias is missing from ``ui:order``.
That is exactly the reported failure: the native Dagster "add a component" form for
LiteLLMAgentComponent errored with "uiSchema order list does not contain property 'model'" and
only the YAML tab worked.

This was fixed by declaring the field directly as ``model: str = Field(...)`` (no alias, no
``model_id`` indirection, matching how every other ``model: str`` field in this registry's other
LLM-agent components is already declared on a ``Resolvable``/``Model`` subclass) rather than by
touching anything in Pydantic's ``protected_namespaces`` machinery -- a live check confirmed
Pydantic v2 does not warn or error on a field literally named ``model`` or ``model_id`` here
(no actual attribute collision on ``BaseModel``); the only real warning is pydantic's generic
shadow-check for a field literally named ``model`` versus ``Resolvable.model()`` classmethod,
which is cosmetic (``cls.model()`` is still reachable and ``resolve_from_yaml`` still works, both
confirmed live) and already an accepted pattern elsewhere in this registry
(``iterative_supervisor_agent``, ``vanta_evidence_response_agent``, ``data_enricher``, etc.).
"""
from .conftest import load_component_module


def test_derived_form_schema_ui_order_matches_properties():
    """Every property in the auto-derived form's data schema must also appear in the uiSchema's
    ``ui:order`` list, or Dagster's native component-add form refuses to render at all (this is
    the real root cause of the reported bug, reproduced here directly against dagster-core's own
    ``derive_model_type`` / ``split_form_schema``, not re-implemented or guessed)."""
    from dagster.components.resolved.base import derive_model_type
    from dagster.components.resolved.form_schema import split_form_schema

    mod = load_component_module()
    derived = derive_model_type(mod.LiteLLMAgentComponent)
    schema = derived.model_json_schema()
    data_schema, ui_schema = split_form_schema(schema)

    properties = set(data_schema.get("properties", {}).keys())
    order = set(ui_schema.get("ui:order", []))

    assert properties, "expected at least one form field"
    missing = properties - order
    assert not missing, f"properties missing from uiSchema ui:order (triggers the form-render bug): {missing}"

    # The specific field the real bug report named.
    assert "model" in properties
    assert "model" in order
    assert "model_id" not in properties and "model_id" not in order


def test_model_field_has_no_alias_indirection():
    """`model` is declared directly (no `model_id` + `alias="model"` indirection) so the
    component's own field name and its derived form-schema property name can never diverge."""
    mod = load_component_module()
    field_info = mod.LiteLLMAgentComponent.model_fields["model"]
    assert field_info.alias is None


def test_component_constructs_and_serializes_with_model_field():
    mod = load_component_module()
    component = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="hi", model="gpt-4o")
    assert component.model == "gpt-4o"
    assert component.model_dump()["model"] == "gpt-4o"
    assert component.model_dump(by_alias=True)["model"] == "gpt-4o"

    # The default still resolves correctly with no `model:` set at all.
    default_component = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="hi")
    assert default_component.model == "gpt-5.4-mini"


def test_resolve_from_yaml_accepts_model_key():
    """End-to-end: the real YAML-resolution path (`Resolvable.resolve_from_yaml`, which the
    non-form YAML tab -- and any `dg` YAML-based load -- both use) still accepts `model:`."""
    mod = load_component_module()
    component = mod.LiteLLMAgentComponent.resolve_from_yaml(
        "asset_name: agent_out\nprompt: hi\nmodel: gpt-4o\n"
    )
    assert component.model == "gpt-4o"
