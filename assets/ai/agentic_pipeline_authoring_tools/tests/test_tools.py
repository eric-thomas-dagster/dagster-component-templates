"""Unit tests for each of the 6 authoring tools, driven directly against the real agentic_pipeline component.py
(loaded by path -- no mocking of agentic_pipeline itself)."""
import json
from pathlib import Path

import pytest

from .conftest import GOOD_PIPELINE_YAML

BAD_FIELD_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: draft
    op: llm_call
    max_tokens: not_a_number
outputs: {assets: [draft]}
"""

UNKNOWN_OP_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: draft
    op: not_a_real_op
outputs: {assets: [draft]}
"""

BUILD_TIME_ERROR_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: 'hello {partition_key}'}
steps:
  - id: draft
    op: llm_call
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: 'Draft: {text}'
  - id: gate
    op: approve
    source: draft
    approval_dir: /tmp/x
    mode: park
    key: fixed-key-not-partitioned
outputs: {assets: [draft, gate]}
partition_type: daily
partition_start: '2026-01-01'
"""

SYNTHESIZE_BAD_SOURCE_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: ingest
    op: llm_call
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: '{text}'
  - id: digest
    op: synthesize
    source: ingest
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
outputs: {assets: [ingest, digest]}
"""

MISSING_PLACEHOLDER_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: digest
    op: extract
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: 'Create a digest summarizing the number of tickets per topic.'
    output_schema: {type: object, properties: {summary: {type: string}}, required: [summary]}
outputs: {assets: [digest]}
"""

STRICT_BOOLEAN_REQUIRED_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: extracted
    op: map
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: '{item}'
    output_schema: {type: object, properties: {urgent: {type: boolean}}, required: [urgent]}
outputs: {assets: [extracted]}
"""

LIST_SOURCE_AS_ONE_DOC_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: items
    op: map
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: '{item}'
    output_join: jsonl
  - id: topic
    op: classify
    source: items
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    labels: [a, b]
outputs: {assets: [items, topic]}
"""

MAP_WRONG_PLACEHOLDER_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: filter_step
    op: map
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: '{item}'
    output_schema: {type: object, properties: {keep: {type: boolean}}, required: [keep]}
    output_join: records
    on_missing_field: default
  - id: write_replies
    op: map
    source: filter_step
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: 'Write a reply to: {text}'
outputs: {assets: [filter_step, write_replies]}
"""

ROUTE_ON_LIST_SOURCE_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: items
    op: map
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: '{item}'
    output_join: jsonl
  - id: triage
    op: route
    source: items
    router: {model: gpt-4o-mini, api_key_env_var: OPENAI_API_KEY}
    specialists:
      - {name: billing, description: billing issues, model: gpt-4o-mini, api_key_env_var: OPENAI_API_KEY}
      - {name: shipping, description: shipping issues, model: gpt-4o-mini, api_key_env_var: OPENAI_API_KEY}
outputs: {assets: [items, triage]}
"""

MULTI_STEP_YAML = """
asset_name_prefix: demo
source: {kind: literal, text: hello}
steps:
  - id: draft
    op: llm_call
    model: gpt-4o-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: 'Draft: {text}'
  - id: tools
    op: tool_use_loop
    source: draft
    model: gpt-4o-mini
    api_key_env_var: ANTHROPIC_API_KEY
    mcp_servers:
      - name: dagster
        type: stdio
        command: [python, server.py]
      - server_resource_key: shared_mcp
    skill_keys: [some_skill]
    system_prompt: go
outputs: {assets: [draft, tools]}
"""


def test_list_ops_covers_every_op_with_real_summaries(tools):
    result = tools.call("list_ops")
    ops = result["ops"]
    assert {o["op"] for o in ops} == set(json.loads((Path(__file__).resolve().parents[2] / "agentic_pipeline" / "ops_schema.json").read_text(encoding="utf-8")))
    assert {o["op"] for o in ops} >= {"llm_call", "approve", "delegate", "tool_use_loop", "verify"}
    assert all(o["summary"] for o in ops), "every op must have a non-empty one-line summary (from its model's docstring)"


def test_describe_op_returns_the_real_pydantic_schema(tools):
    result = tools.call("describe_op", {"op": "llm_call"})
    assert result["op"] == "llm_call"
    props = result["schema"]["properties"]
    assert "model" in props and "prompt_template" in props and "temperature" in props


def test_describe_op_unknown_op_lists_valid_ones(tools):
    result = tools.call("describe_op", {"op": "nope"})
    assert "error" in result and "nope" in result["error"] and "llm_call" in result["error"]


def test_list_examples_and_get_example_round_trip(tools):
    listing = tools.call("list_examples")
    assert len(listing["examples"]) >= 5
    first = listing["examples"][0]
    assert first["title"] and first["summary"]

    example = tools.call("get_example", {"name": first["name"]})
    assert example["name"] == first["name"]
    assert "op:" in example["pipeline_yaml"]["text"]
    assert example["pipeline_yaml"]["truncated"] is False
    assert "readme" in example


def test_get_example_unknown_name_lists_valid_ones(tools):
    result = tools.call("get_example", {"name": "not_a_real_example"})
    assert "error" in result and "not_a_real_example" in result["error"]


def test_validate_pipeline_accepts_a_real_valid_pipeline(tools):
    assert tools.call("validate_pipeline", {"yaml": GOOD_PIPELINE_YAML}) == {"valid": True, "errors": []}


def test_validate_pipeline_reports_step_index_id_op_and_field_for_a_bad_field(tools):
    result = tools.call("validate_pipeline", {"yaml": BAD_FIELD_YAML})
    assert result["valid"] is False
    err = result["errors"][0]
    assert err["step_index"] == 0
    assert err["step_id"] == "draft"
    assert err["op"] == "llm_call"
    assert err["field"] == "max_tokens"
    assert "integer" in err["message"]


def test_validate_pipeline_reports_an_unknown_op(tools):
    result = tools.call("validate_pipeline", {"yaml": UNKNOWN_OP_YAML})
    assert result["valid"] is False
    assert result["errors"]


def test_validate_pipeline_reports_a_build_time_error_too(tools):
    """Pydantic construction succeeds (every field is individually well-typed); the real error is a semantic
    load-time guard inside build_defs (single_run is rejected for a pipeline with an approve/park step)."""
    result = tools.call("validate_pipeline", {"yaml": BUILD_TIME_ERROR_YAML})
    assert result["valid"] is False
    assert result["errors"][0]["source"] == "build_defs"


def test_validate_pipeline_catches_synthesize_with_bare_source_instead_of_sources(tools):
    result = tools.call("validate_pipeline", {"yaml": SYNTHESIZE_BAD_SOURCE_YAML})
    assert result["valid"] is False
    msg = result["errors"][0]["message"]
    assert "digest" in msg and "synthesize" in msg and "sources:" in msg


def test_validate_pipeline_catches_prompt_template_with_no_placeholder(tools):
    result = tools.call("validate_pipeline", {"yaml": MISSING_PLACEHOLDER_YAML})
    assert result["valid"] is False
    msg = result["errors"][0]["message"]
    assert "digest" in msg and "no {...} placeholder" in msg


def test_validate_pipeline_catches_strict_map_with_boolean_required_field(tools):
    result = tools.call("validate_pipeline", {"yaml": STRICT_BOOLEAN_REQUIRED_YAML})
    assert result["valid"] is False
    msg = result["errors"][0]["message"]
    assert "extracted" in msg and "urgent" in msg and "boolean" in msg


def test_validate_pipeline_catches_classify_reading_a_map_jsonl_list_as_one_doc(tools):
    result = tools.call("validate_pipeline", {"yaml": LIST_SOURCE_AS_ONE_DOC_YAML})
    assert result["valid"] is False
    msg = result["errors"][0]["message"]
    assert "topic" in msg and "classify" in msg and "JSON list" in msg


def test_validate_pipeline_catches_route_reading_a_map_jsonl_list_as_one_batch(tools):
    result = tools.call("validate_pipeline", {"yaml": ROUTE_ON_LIST_SOURCE_YAML})
    assert result["valid"] is False
    msg = result["errors"][0]["message"]
    assert "triage" in msg and "route" in msg and "batch-level" in msg


def test_validate_pipeline_catches_a_map_step_reading_text_instead_of_item(tools):
    result = tools.call("validate_pipeline", {"yaml": MAP_WRONG_PLACEHOLDER_YAML})
    assert result["valid"] is False
    msg = result["errors"][0]["message"]
    assert "write_replies" in msg and "{text}" in msg and "{item}" in msg


def test_preview_pipeline_reports_assets_edges_and_needs(tools):
    result = tools.call("preview_pipeline", {"yaml": MULTI_STEP_YAML})
    names = {a["asset"] for a in result["assets"]}
    assert names == {"demo_draft", "demo_tools"}
    tools_asset = next(a for a in result["assets"] if a["asset"] == "demo_tools")
    assert tools_asset["depends_on"] == ["demo_draft"]
    assert {"from": "demo_draft", "to": "demo_tools"} in result["edges"]

    needs = result["needs"]
    assert set(needs["env_vars"]) == {"OPENAI_API_KEY", "ANTHROPIC_API_KEY"}
    assert {"step": "tools", "name": "dagster", "type": "stdio", "server_resource_key": None} in needs["mcp_servers"]
    assert {"step": "tools", "name": None, "type": None, "server_resource_key": "shared_mcp"} in needs["mcp_servers"]
    assert needs["skill_resource_keys"] == ["some_skill"]


def test_preview_pipeline_reports_partitioning(tools):
    y = GOOD_PIPELINE_YAML.replace("text: hello", "text: 'hello {partition_key}'") + "\npartition_type: daily\npartition_start: '2026-01-01'\n"
    result = tools.call("preview_pipeline", {"yaml": y})
    assert result["partition"]["partitioned"] is True
    assert result["partition"]["partition_type"] == "daily"


def test_preview_pipeline_on_an_invalid_pipeline_returns_an_error_not_a_crash(tools):
    result = tools.call("preview_pipeline", {"yaml": BAD_FIELD_YAML})
    assert "error" in result


def test_allow_restricts_which_tools_are_callable(mod):
    tools = mod.AgenticPipelineAuthoringTools(allow=["list_ops"])
    assert tools.call("list_ops")["ops"]
    result = tools.call("describe_op", {"op": "llm_call"})
    assert "error" in result and "not enabled" in result["error"]


def test_bad_yaml_is_reported_as_an_error_not_an_exception(tools):
    result = tools.call("validate_pipeline", {"yaml": "not: valid: yaml: : :"})
    assert "error" in result
