"""The shipped external_brief example, end to end through a real materialization (only the model call is faked).

What it pins: the brief is read from its own file (not the YAML), every step sees it, a later step gets the
original brief back via `inputs: {brief: {from: source}}`, and editing the file changes the next run's
prompts with no change to the pipeline definition."""
import pathlib
import shutil

import dagster as dg
import yaml

EXAMPLE_DIR = pathlib.Path(__file__).resolve().parent.parent / "examples" / "external_brief"


def run(mod, workdir, monkeypatch):
    monkeypatch.chdir(workdir)  # relative `path:` resolves against the code location's working dir
    cfg = yaml.safe_load((workdir / "pipeline.yaml").read_text(encoding="utf-8"))["attributes"]
    result = dg.materialize(mod.AgenticPipelineComponent(**cfg).build_defs(None).assets, raise_on_error=False)
    assert result.success, [e.event_specific_data.error.message for e in result.get_step_failure_events()]
    return result


def prompts(fake_litellm):
    return [c["messages"][-1]["content"] for c in fake_litellm.calls]


def test_brief_comes_from_its_file_and_reaches_every_step(mod, fake_litellm, tmp_path, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "k")
    work = tmp_path / "ex"
    shutil.copytree(EXAMPLE_DIR, work)
    fake_litellm.reply("STRATEGY-TEXT")
    fake_litellm.reply("POSTS-TEXT")

    run(mod, work, monkeypatch)

    strategy_prompt, posts_prompt = prompts(fake_litellm)
    assert "Acme Data Platform" in strategy_prompt                 # {text} = the brief file
    assert "STRATEGY-TEXT" in posts_prompt                         # {strategy} = prior step
    assert "Comparisons that name a competitor" in posts_prompt    # {brief} = {from: source}, the original brief
    assert (work / "out" / "campaign" / "linkedin_posts.md").read_text(encoding="utf-8") == "POSTS-TEXT"


def test_editing_the_brief_changes_the_run_without_touching_the_yaml(mod, fake_litellm, tmp_path, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "k")
    work = tmp_path / "ex"
    shutil.copytree(EXAMPLE_DIR, work)
    yaml_before = (work / "pipeline.yaml").read_bytes()
    (work / "briefs" / "campaign_brief.md").write_text("# Brief\nProduct: Zephyr Notebooks. Segment: mid-market.\n",
                                                       encoding="utf-8")

    run(mod, work, monkeypatch)

    assert "Zephyr Notebooks" in prompts(fake_litellm)[0]
    assert not any("Acme Data Platform" in p for p in prompts(fake_litellm))
    assert (work / "pipeline.yaml").read_bytes() == yaml_before
