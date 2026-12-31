"""fallback_models: another model answers when an account can't, and the asset says so.

The block is copied into each component that has it. A stand-in takes the place of LiteLLM's calls."""
import importlib.util
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
MARK = re.compile(r"# BEGIN backup models.*?# END backup models\n", re.S)
HAVE_IT = ["agentic_pipeline", "data_enricher", "image_captioner", "image_llm_extractor"]
BACKUP = "gpt-5.4-mini"


def test_the_copies_are_identical():
    assert len({MARK.search((ROOT / "assets/ai" / i / "component.py").read_text(encoding="utf-8"))[0] for i in HAVE_IT}) == 1


def load(path):
    name = "backup_" + path.replace("/", "_")
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, ROOT / path / "component.py")
        sys.modules[name] = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(sys.modules[name])
    module = sys.modules[name]
    if hasattr(module, "_NOT_NOW"):
        module._NOT_NOW.clear()
    return module


class Refused(Exception):
    def __init__(self, code, said):
        super().__init__(said)
        self.status_code = code


@pytest.fixture
def models(monkeypatch):
    """`down` says which model can't answer, and why. Each call is in `asked`."""
    litellm = pytest.importorskip("litellm")
    seen = SimpleNamespace(asked=[], down={}, says='{"kind": "good", "name": "a mug"}')

    def completion(**call):
        seen.asked.append(call)
        if call["model"] in seen.down:
            raise seen.down[call["model"]]
        return SimpleNamespace(model=call["model"], usage={"total_tokens": 5}, choices=[SimpleNamespace(
            finish_reason="stop", message=SimpleNamespace(role="assistant", content=seen.says, tool_calls=None))])
    monkeypatch.setattr(litellm, "completion", completion)
    monkeypatch.setenv("FIRST_KEY", "first")
    return seen


@pytest.mark.parametrize("error, why", [
    (Refused(402, "RESOURCE_EXHAUSTED: Your prepayment credits are depleted"), "is out of credits"),
    (Refused(400, "Your credit balance is too low to access the Anthropic API"), "is out of credits"),
    (Refused(429, "insufficient_quota: You exceeded your current quota"), "is out of credits"),
    (Refused(429, "Too many requests"), "is at its limit"),
    (Refused(401, "invalid x-api-key"), "doesn't accept the key"),
    (Refused(529, "Overloaded"), "can't be reached"),
    (TimeoutError("read timed out"), "can't be reached"),
    (Refused(400, "messages: text content blocks must be non-empty"), None),
    (Refused(404, "model not found"), None),
    (ValueError("a mistake in the step"), None),
])
def test_only_an_account_that_cant_answer_counts(error, why):
    assert load("assets/ai/data_enricher")._cant_answer("claude-haiku-5-5", error) == why


def enrich(**more):
    step = load("assets/ai/data_enricher").DataEnricherComponent(
        asset_name="sorted", upstream_asset_key="src", enrichment_fields={"kind": "good or bad"}, model="claude-haiku-5-5",
        api_key_env_var="FIRST_KEY", max_workers=1, **more)

    @dg.asset
    def src():
        return pd.DataFrame({"text": ["one", "two", "three"]})
    checks = load("asset_checks/agent_health_checks").AgentHealthChecksComponent(asset_key="sorted", check_cost=False, check_ratings=False, check_backup=True)
    instance = dg.DagsterInstance.ephemeral()
    done = dg.materialize([src, *step.build_defs(None).assets, *checks.build_defs(None).asset_checks], instance=instance,
                          resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    check = next((c for c in done.get_asset_check_evaluations() if c.check_name == "backup_not_needed"), None)
    return done, check


def test_the_backup_does_the_work_and_the_check_says_so(models):
    models.down["claude-haiku-5-5"] = Refused(402, "Your prepayment credits are depleted")
    done, check = enrich(fallback_models=[BACKUP])
    assert done.success and done.output_for_node("sorted")["kind"].tolist() == ["good"] * 3
    # The empty account is asked once, not for each row, and its key never goes to another provider.
    assert [c["model"] for c in models.asked] == ["claude-haiku-5-5", BACKUP, BACKUP, BACKUP]
    assert all("api_key" not in c for c in models.asked[1:])
    said = done.asset_materializations_for_node("sorted")[0].metadata
    assert said["backup_model/answers"].value == 3
    assert said["backup_model/why"].value == f"claude-haiku-5-5 is out of credits; so {BACKUP} answered (3x)."
    assert not check.passed and "out of credits" in check.description


def test_nothing_is_said_when_the_model_answers(models):
    done, check = enrich(fallback_models=[BACKUP])
    assert done.asset_materializations_for_node("sorted")[0].metadata["backup_model/answers"].value == 0
    assert check.passed and "by itself" in check.description


def test_without_a_backup_it_fails_as_before(models):
    models.down["claude-haiku-5-5"] = Refused(402, "Your prepayment credits are depleted")
    done, _ = enrich()
    assert not done.success and {c["model"] for c in models.asked} == {"claude-haiku-5-5"}


def test_a_mistake_in_the_request_is_not_hidden(models):
    models.down["claude-haiku-5-5"] = Refused(400, "messages: must be non-empty")
    done, _ = enrich(fallback_models=[BACKUP])
    assert not done.success and BACKUP not in {c["model"] for c in models.asked}


def test_when_no_model_can_answer_it_says_all_of_them(models):
    m = load("assets/ai/data_enricher")
    errors = {"claude-haiku-5-5": Refused(402, "credits are depleted"), BACKUP: Refused(401, "no key")}

    def ask(call):
        raise errors[call["model"]]
    with pytest.raises(RuntimeError, match=f"No model could answer: claude-haiku-5-5 is out of credits; {BACKUP} doesn't accept the key"):
        m._ask_or_backup(ask, {"model": "claude-haiku-5-5"}, [BACKUP], [])


def test_the_same_provider_keeps_its_sign_in(models):
    got = {}

    def ask(call):
        if call["model"] == "claude-haiku-5-5":
            raise Refused(529, "Overloaded")
        got.update(call)
    load("assets/ai/data_enricher")._ask_or_backup(ask, {"model": "claude-haiku-5-5", "api_key": "k", "thinking": {}}, ["claude-sonnet-5-6"], [])
    assert got["api_key"] == "k" and "thinking" not in got


@pytest.mark.parametrize("component, settings", [
    ("image_captioner", {"class": "ImageCaptionerComponent", "image_path_column": "img", "output_column": "said"}),
    ("image_llm_extractor", {"class": "ImageLlmExtractorComponent", "image_column": "img", "extraction_fields": {"name": "its name"}}),
])
def test_the_photo_steps(models, tmp_path, component, settings):
    models.down["claude-haiku-5-5"] = Refused(429, "Too many requests")
    (tmp_path / "a.jpg").write_bytes(b"x")
    cls = getattr(load(f"assets/ai/{component}"), settings.pop("class"))
    step = cls(asset_name="out", upstream_asset_key="src", model="claude-haiku-5-5", api_key_env_var="FIRST_KEY", fallback_models=BACKUP, **settings)

    @dg.asset
    def src():
        return pd.DataFrame({"img": [str(tmp_path / "a.jpg")]})
    done = dg.materialize([src, *step.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert "a mug" in str(done.output_for_node("out").iloc[0].tolist())
    assert done.asset_materializations_for_node("out")[0].metadata["backup_model/answers"].value == 1


@pytest.mark.parametrize("each_step", [False, True])
def test_an_agent(models, each_step):
    models.says = "Fine."
    models.down["anthropic/claude-haiku-5-5"] = Refused(402, "Your credit balance is too low")
    m = load("assets/ai/agentic_pipeline")
    agent = m.AgenticPipelineComponent.model_validate(dict(
        asset_name_prefix="day", per_step_ops=each_step, fallback_models=[BACKUP], source={"kind": "literal", "text": "hello"},
        outputs={"assets": ["short", "nested"]},
        steps=[{"id": "short", "op": "llm_call", "model": "claude-haiku-5-5", "api_key_env_var": "FIRST_KEY"},
               {"id": "nested", "op": "sub_pipeline", "steps": [
                   {"id": "inner", "op": "llm_call", "model": "claude-haiku-5-5", "api_key_env_var": "FIRST_KEY"}]}]))
    done = dg.materialize(list(agent.build_defs(None).assets), resources={"io_manager": dg.InMemoryIOManager()})
    said = [e.materialization.metadata for e in done.get_asset_materialization_events()]
    assert max(s["backup_model/answers"].value for s in said if "backup_model/answers" in s) == 2
    assert [c["model"] for c in models.asked].count("anthropic/claude-haiku-5-5") == 1
