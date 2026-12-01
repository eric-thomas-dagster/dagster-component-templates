"""Committed regression tests for DurableOpenAIAgentComponent.

The journal/fingerprint/dotted-path-resolution logic needs no `openai-agents`
import at all (it's plain stdlib + pydantic) and is tested directly. Only the
`_build_journaled_model` tests -- which construct a real `agents.ModelResponse`
to prove the retry-replay mechanism against the SDK's own serialization --
require the real `openai-agents` package (`requires_agents_sdk`); the one
unavoidable "paid call" they stand in for (the inner model's `get_response`)
is a plain async fake, never a real network call.
"""
import asyncio
import os

import pytest

from .conftest import load_component_module, requires_agents_sdk


@pytest.fixture()
def mod():
    return load_component_module()


# --- fingerprint determinism --------------------------------------------

def test_fingerprint_deterministic(mod):
    a = mod._fingerprint("x", {"a": 1}, [1, 2, 3])
    b = mod._fingerprint("x", {"a": 1}, [1, 2, 3])
    assert a == b


def test_fingerprint_differs_on_different_input(mod):
    a = mod._fingerprint("x", {"a": 1})
    b = mod._fingerprint("x", {"a": 2})
    assert a != b


def test_fingerprint_handles_non_json_serializable_via_str_fallback(mod):
    class Weird:
        def __str__(self):
            return "weird-repr"

    # Must not raise -- json.dumps(..., default=str) is the fallback.
    fp = mod._fingerprint("x", Weird())
    assert isinstance(fp, str) and len(fp) == 64


# --- journal: put/get/persistence/clear ---------------------------------

def test_journal_roundtrip_and_clear(mod, tmp_path):
    journal = mod._Journal(str(tmp_path), "run-1", "my_asset")
    assert journal.get("k1") is None
    journal.put("k1", '{"v": 1}')
    assert journal.get("k1") == '{"v": 1}'
    journal.clear()
    # Cleared file means a fresh _Journal pointed at the same path sees nothing.
    journal2 = mod._Journal(str(tmp_path), "run-1", "my_asset")
    assert journal2.get("k1") is None


def test_journal_persists_across_instances_same_run_id(mod, tmp_path):
    """Simulates a Dagster retry: a new _Journal instance (same run_id, same asset,
    same journal_dir) sees entries written by the attempt before it, without clear()
    having been called."""
    j1 = mod._Journal(str(tmp_path), "run-1", "my_asset")
    j1.put("k1", '{"v": 42}')

    j2 = mod._Journal(str(tmp_path), "run-1", "my_asset")
    assert j2.get("k1") == '{"v": 42}'


def test_journal_scoped_by_run_id_and_asset_name(mod, tmp_path):
    j1 = mod._Journal(str(tmp_path), "run-1", "asset-a")
    j1.put("k1", "v1")
    j_other_run = mod._Journal(str(tmp_path), "run-2", "asset-a")
    j_other_asset = mod._Journal(str(tmp_path), "run-1", "asset-b")
    assert j_other_run.get("k1") is None
    assert j_other_asset.get("k1") is None


# --- local function-tool journaling -------------------------------------

def test_wrap_tool_callable_replays_on_matching_args(mod, tmp_path):
    calls = []

    def real_lookup(account_id: str) -> dict:
        calls.append(account_id)
        return {"id": account_id, "status": "active"}

    journal = mod._Journal(str(tmp_path), "run-1", "my_asset")
    wrapped = mod._wrap_tool_callable(real_lookup, "lookup_account", journal)

    first = wrapped("4821")
    second = wrapped("4821")
    assert first == second == {"id": "4821", "status": "active"}
    assert calls == ["4821"], "second call with identical args must replay from the journal, not re-invoke"
    assert journal.tool_calls == 2
    assert journal.tool_replays == 1


def test_wrap_tool_callable_different_args_both_invoke(mod, tmp_path):
    calls = []

    def real_lookup(account_id: str) -> dict:
        calls.append(account_id)
        return {"id": account_id}

    journal = mod._Journal(str(tmp_path), "run-1", "my_asset")
    wrapped = mod._wrap_tool_callable(real_lookup, "lookup_account", journal)
    wrapped("4821")
    wrapped("9999")
    assert calls == ["4821", "9999"]
    assert journal.tool_replays == 0


def test_wrap_tool_callable_preserves_signature_for_function_tool_introspection(mod):
    import inspect

    def real_lookup(account_id: str, verbose: bool = False) -> dict:
        """Look up an account."""
        return {}

    journal_stub = mod._Journal.__new__(mod._Journal)  # not used, just needs .get/.put/.tool_calls/.tool_replays
    journal_stub._entries = {}
    journal_stub._path = "/dev/null"
    journal_stub._logger = lambda msg: None
    journal_stub.tool_calls = 0
    journal_stub.tool_replays = 0

    wrapped = mod._wrap_tool_callable(real_lookup, "lookup_account", journal_stub)
    sig = inspect.signature(wrapped)
    assert list(sig.parameters) == ["account_id", "verbose"]
    assert wrapped.__name__ == "real_lookup"
    assert wrapped.__doc__ == "Look up an account."


# --- dotted-path tool resolution -----------------------------------------

def test_resolve_valid_path(mod):
    fn = mod._resolve("os.path:join", "tools")
    assert fn is os.path.join


def test_resolve_missing_colon_raises_value_error(mod):
    with pytest.raises(ValueError, match="module.path:function_name"):
        mod._resolve("os.path.join", "tools")


def test_resolve_bad_module_raises_import_error(mod):
    with pytest.raises(ImportError):
        mod._resolve("nonexistent.module.path:fn", "tools")


def test_resolve_bad_attribute_raises_attribute_error(mod):
    with pytest.raises(AttributeError):
        mod._resolve("os.path:not_a_real_function", "tools")


# --- retry_policy_backoff: 'fixed' must not crash (regression class fixed --
# elsewhere in this repo -- Backoff has no FIXED member) ------------------

def test_retry_policy_backoff_fixed_builds_without_crash(mod):
    component = mod.DurableOpenAIAgentComponent(
        asset_name="x", prompt="hi",
        retry_policy_max_retries=3, retry_policy_delay_seconds=5,
        retry_policy_backoff="fixed",
    )
    defs = component.build_defs(context=None)
    asset_def = list(defs.assets)[0]
    assert asset_def.op.retry_policy.backoff is None


def test_retry_policy_backoff_exponential_builds(mod):
    from dagster import Backoff

    component = mod.DurableOpenAIAgentComponent(
        asset_name="x", prompt="hi",
        retry_policy_max_retries=2, retry_policy_backoff="exponential",
    )
    defs = component.build_defs(context=None)
    asset_def = list(defs.assets)[0]
    assert asset_def.op.retry_policy.backoff == Backoff.EXPONENTIAL


# --- hosted-tool config validation ---------------------------------------

def test_enable_file_search_without_vector_store_ids_raises(mod):
    with pytest.raises(ValueError, match="file_search_vector_store_ids"):
        mod.DurableOpenAIAgentComponent(asset_name="x", prompt="hi", enable_file_search=True)


def test_enable_file_search_with_vector_store_ids_ok(mod):
    component = mod.DurableOpenAIAgentComponent(
        asset_name="x", prompt="hi", enable_file_search=True,
        file_search_vector_store_ids=["vs_1"],
    )
    assert component.file_search_vector_store_ids == ["vs_1"]


# --- journaled model: the retry-replay mechanism itself (requires the real SDK,
# since it round-trips a real agents.ModelResponse via pydantic.TypeAdapter) ----

@requires_agents_sdk
def test_journaled_model_replays_on_retry_without_recalling_inner(mod, tmp_path):
    import agents

    call_count = {"n": 0}

    class FakeInnerModel:
        async def get_response(self, system_instructions, input, model_settings, tools,
                                output_schema, handoffs, tracing, *, previous_response_id,
                                conversation_id, prompt):
            call_count["n"] += 1
            return agents.ModelResponse(
                output=[], usage=agents.Usage(input_tokens=10, output_tokens=20, total_tokens=30),
                response_id="resp_1",
            )

        async def stream_response(self, *a, **k):
            raise NotImplementedError

    kwargs = dict(
        system_instructions="be helpful", input="hello", model_settings=agents.ModelSettings(),
        tools=[], output_schema=None, handoffs=[], tracing=None,
        previous_response_id=None, conversation_id=None, prompt=None,
    )

    # Attempt 1 ("first run before a crash"): the journal is fresh.
    journal_attempt_1 = mod._Journal(str(tmp_path), "run-1", "my_asset")
    journaled_1 = mod._build_journaled_model(FakeInnerModel(), journal_attempt_1)
    result_1 = asyncio.run(journaled_1.get_response(**kwargs))
    assert call_count["n"] == 1
    assert result_1.usage.total_tokens == 30

    # Attempt 2 ("Dagster retried the step"): a brand-new _Journal instance, same
    # run_id/asset_name/journal_dir -- this is exactly what a retried op sees.
    journal_attempt_2 = mod._Journal(str(tmp_path), "run-1", "my_asset")
    journaled_2 = mod._build_journaled_model(FakeInnerModel(), journal_attempt_2)
    result_2 = asyncio.run(journaled_2.get_response(**kwargs))

    assert call_count["n"] == 1, "the inner model must NOT be re-invoked for an already-journaled call"
    assert result_2.usage.total_tokens == 30
    assert journal_attempt_2.model_replays == 1


@requires_agents_sdk
def test_journaled_model_calls_inner_again_for_different_input(mod, tmp_path):
    import agents

    call_count = {"n": 0}

    class FakeInnerModel:
        async def get_response(self, system_instructions, input, model_settings, tools,
                                output_schema, handoffs, tracing, *, previous_response_id,
                                conversation_id, prompt):
            call_count["n"] += 1
            return agents.ModelResponse(
                output=[], usage=agents.Usage(input_tokens=1, output_tokens=1, total_tokens=2),
                response_id=f"resp_{call_count['n']}",
            )

        async def stream_response(self, *a, **k):
            raise NotImplementedError

    journal = mod._Journal(str(tmp_path), "run-1", "my_asset")
    journaled = mod._build_journaled_model(FakeInnerModel(), journal)
    base_kwargs = dict(
        system_instructions="be helpful", model_settings=agents.ModelSettings(),
        tools=[], output_schema=None, handoffs=[], tracing=None,
        previous_response_id=None, conversation_id=None, prompt=None,
    )
    asyncio.run(journaled.get_response(input="hello", **base_kwargs))
    asyncio.run(journaled.get_response(input="a different question", **base_kwargs))
    assert call_count["n"] == 2
    assert journal.model_replays == 0
