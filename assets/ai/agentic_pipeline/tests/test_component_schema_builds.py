"""Dagster builds this model when it loads a defs.yaml. It refuses some field types that pydantic accepts, such as
`Optional[int] = Field(ge=1)` on a step model, and then no pipeline loads at all. The per-step tests don't notice."""


def test_dagster_can_build_the_component_schema(mod):
    schema = mod.AgenticPipelineComponent.get_model_cls().model_json_schema()
    assert "steps" in schema["properties"]
