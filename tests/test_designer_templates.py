"""designer_templates/agents.json: every ready-made agent has to load as an agentic_pipeline once a model is picked."""
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TEMPLATES = json.loads((ROOT / "designer_templates" / "agents.json").read_text(encoding="utf-8"))["templates"]


@pytest.fixture(scope="module")
def pipeline():
    spec = importlib.util.spec_from_file_location("agentic_pipeline_for_templates", ROOT / "assets/ai/agentic_pipeline/component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def with_model(value):
    if isinstance(value, dict):
        return {k: "openai/gpt-4o-mini" if k == "model" and v == "" else with_model(v) for k, v in value.items()}
    return [with_model(v) for v in value] if isinstance(value, list) else value


def test_ids_are_unique():
    assert len({t["id"] for t in TEMPLATES}) == len(TEMPLATES)


@pytest.mark.parametrize("template", TEMPLATES, ids=lambda t: t["id"])
def test_loads(pipeline, template):
    for field in ("title", "description", "category", "needs", "name"):
        assert template.get(field), field
    settings = with_model(template["settings"])
    # Designer makes a second step out of this one: the reply in Slack.
    reply = settings.pop("slack_reply", None)
    assert reply is None or reply["step"] in {s["id"] for s in settings["steps"]}
    component = pipeline.AgenticPipelineComponent(
        asset_name_prefix=template["name"],
        outputs={"assets": [s["id"] for s in settings["steps"]]}, **settings)
    assert all(s["op"] in pipeline._OPS for s in settings["steps"])
    made = {k.path[-1] for a in component.build_defs(None).assets or [] for k in a.keys}
    assert {f"{template['name']}_{s['id']}" for s in settings["steps"]} <= made


def test_every_pipeline_gives_its_first_ai_step_what_it_is_about():
    """`{input}` is what is typed when a run is started. A step that reads the source gets it as `{text}`."""
    pipelines = json.loads((ROOT / "designer_templates" / "pipelines.json").read_text(encoding="utf-8"))["templates"]
    agents = [(t["id"], s["settings"]) for t in pipelines for s in t["steps"] if s["component"] == "agentic_pipeline"]
    assert agents
    for name, settings in agents:
        assert "{input}" not in json.dumps(settings), name
