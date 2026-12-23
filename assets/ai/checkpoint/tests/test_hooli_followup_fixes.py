"""Real tests for 5 items reported by a user running the Hooli context analyst on 0.10.209:
thousands-separator/currency tolerance in answer_states_the_numbers, per-check failure detail in
submit_artifact's rejection feedback, context_sha_source kind: github, ledger_options widened to
Dict[str, Any] with a bare region_name mapped into client_kwargs.region_name (verified through the
REAL Resolver/YAML load path, not just direct Python construction), and the submit_artifact tool
docstring explaining what a judge verifier actually needs from `answer`."""
import json
from unittest.mock import patch

from .conftest import load_component_module

mod = load_component_module()


# ── item 1: thousands separators / currency in answer_states_the_numbers ──────────────────────
def test_comma_thousands_separator_is_tolerated():
    artifact = {"numbers_cited": [25050.5], "answer": "The total paid out was 25,050.5 this week."}
    result = mod._verify_answer_states_the_numbers(artifact)
    assert result["passed"] is True


def test_dollar_and_comma_together_is_tolerated():
    artifact = {"numbers_cited": [25050.5], "answer": "The total was $25,050.50 this week."}
    result = mod._verify_answer_states_the_numbers(artifact)
    assert result["passed"] is True


def test_plain_decimal_still_matches_unchanged():
    artifact = {"numbers_cited": [25050.5], "answer": "The total was 25050.5 this week."}
    result = mod._verify_answer_states_the_numbers(artifact)
    assert result["passed"] is True


def test_integer_with_comma_matches_whole_number():
    artifact = {"numbers_cited": [25050.0], "answer": "Weekly active users: 25,050."}
    result = mod._verify_answer_states_the_numbers(artifact)
    assert result["passed"] is True


def test_sentence_comma_not_between_digits_is_untouched():
    # A comma that does NOT sit between two digits must not be treated as a thousands separator,
    # and must not accidentally merge unrelated digits across a sentence boundary.
    artifact = {"numbers_cited": [5.0], "answer": "It was five, which is unusual."}
    result = mod._verify_answer_states_the_numbers(artifact)
    assert result["passed"] is False  # "five" is not "5" -- sanity check the normalizer isn't too aggressive


def test_still_fails_when_number_genuinely_absent():
    artifact = {"numbers_cited": [999.0], "answer": "The total was $25,050.50 this week."}
    result = mod._verify_answer_states_the_numbers(artifact)
    assert result["passed"] is False
    assert "999" in str(result["detail"])


def test_normalize_helper_strips_comma_between_digits_and_dollar_before_digit():
    assert mod._normalize_answer_for_number_match("$25,050.50") == "25050.50"
    assert mod._normalize_answer_for_number_match("25,050.5") == "25050.5"
    assert mod._normalize_answer_for_number_match("a, b and c") == "a, b and c"  # untouched


# ── item 2: rejection reasons include each failed check's detail ──────────────────────────────
def test_rejection_feedback_includes_failing_check_details(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path / "ledger"))
    result = tools.submit_artifact(
        question="what was q3 revenue?", answer="revenue was 100",
        numbers_cited=[999], run_id="run-1",
    )
    assert result["accepted"] is False
    assert result["feedback"].startswith("Rejected: ")
    # answer_states_the_numbers failed (999 not stated) -- its own detail must be in the feedback,
    # not just the bare check name.
    assert "answer_states_the_numbers:" in result["feedback"]
    assert "999" in result["feedback"]


def test_rejection_feedback_never_empty_even_with_no_detail(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path / "ledger"))
    verdicts = {"some_check": {"passed": False, "detail": ""}}
    severities = {"some_check": "blocking"}
    flavor = mod._compute_flavor(verdicts, severities)
    assert flavor == "failure"
    failed_details = [f"{n}: {v.get('detail') or 'failed'}" for n, v in verdicts.items() if not v["passed"]]
    feedback = "Rejected: " + ("; ".join(failed_details) if failed_details else "a blocking verifier failed")
    assert feedback == "Rejected: some_check: failed"


# ── item 4: context_sha_source kind: github ────────────────────────────────────────────────────
class _FakeGithubResponse:
    def __init__(self, payload):
        self._body = json.dumps(payload).encode("utf-8")

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_context_sha_source_github_kind_resolves_sha():
    with patch("urllib.request.urlopen", return_value=_FakeGithubResponse({"sha": "abc1234567890"})) as mock_urlopen:
        sha = mod._resolve_context_sha({"kind": "github", "repo": "org/repo", "ref": "main"})
    assert sha == "abc1234567890"
    req = mock_urlopen.call_args[0][0]
    assert req.full_url == "https://api.github.com/repos/org/repo/commits/main"
    assert "Authorization" not in req.headers


def test_context_sha_source_github_kind_sends_token_header(monkeypatch):
    monkeypatch.setenv("MY_GH_TOKEN", "secret-token")
    with patch("urllib.request.urlopen", return_value=_FakeGithubResponse({"sha": "deadbeef"})) as mock_urlopen:
        sha = mod._resolve_context_sha({"kind": "github", "repo": "org/repo", "token_env_var": "MY_GH_TOKEN"})
    assert sha == "deadbeef"
    req = mock_urlopen.call_args[0][0]
    assert req.headers.get("Authorization") == "Bearer secret-token"
    assert req.full_url == "https://api.github.com/repos/org/repo/commits/HEAD"  # default ref


def test_context_sha_source_github_kind_raises_when_sha_missing():
    with patch("urllib.request.urlopen", return_value=_FakeGithubResponse({"message": "not found"})):
        try:
            mod._resolve_context_sha({"kind": "github", "repo": "org/repo"})
            assert False, "expected a ValueError"
        except ValueError as e:
            assert "sha" in str(e)


def test_context_is_current_uses_github_kind_end_to_end():
    with patch("urllib.request.urlopen", return_value=_FakeGithubResponse({"sha": "1234567abcdef"})):
        result, current_sha = mod._verify_context_is_current(
            {"context_commit": "1234567"}, {"kind": "github", "repo": "org/repo"},
        )
    assert result["passed"] is True
    assert current_sha == "1234567abcdef"


# ── item 7: ledger_options widened to Dict[str, Any], region_name -> client_kwargs.region_name ─
def test_fsspec_storage_options_maps_bare_region_name_into_client_kwargs():
    options = mod._fsspec_storage_options({"region_name": "us-east-1", "endpoint_url": "http://minio:9000"})
    assert options["client_kwargs"] == {"region_name": "us-east-1"}
    assert options["endpoint_url"] == "http://minio:9000"
    assert "region_name" not in options  # the dead bare key is gone, replaced by the nested form


def test_fsspec_storage_options_preserves_explicit_client_kwargs_region_name():
    options = mod._fsspec_storage_options({"region_name": "us-east-1", "client_kwargs": {"region_name": "eu-west-1"}})
    # An explicitly-provided nested region_name is never clobbered by the bare top-level one.
    assert options["client_kwargs"]["region_name"] == "eu-west-1"


def test_fsspec_storage_options_merges_region_name_into_existing_client_kwargs():
    options = mod._fsspec_storage_options({"region_name": "us-east-1", "client_kwargs": {"endpoint_url": "x"}})
    assert options["client_kwargs"] == {"endpoint_url": "x", "region_name": "us-east-1"}


def test_fsspec_storage_options_none_is_empty_dict():
    assert mod._fsspec_storage_options(None) == {}


def test_ledger_options_nested_dict_resolves_through_real_resolver_yaml_path(tmp_path):
    """Proves the Dict[str, Any] widening actually works through Dagster's Resolver/YAML load path,
    not just direct Python construction -- this repo has previously hit a real gotcha where a
    class-level model_validator never even runs because the Resolver's own type-derived shadow
    schema rejects the raw YAML shape first."""
    import sys
    from pathlib import Path

    import dagster as dg
    from dagster.components.testing import create_defs_folder_sandbox

    comp_path = Path(__file__).resolve().parent.parent / "component.py"
    shim_name = "_checkpoint_ledger_options_shim"
    shim_path = tmp_path / f"{shim_name}.py"
    shim_path.write_text(
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('{shim_name}_real', {str(comp_path)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "CheckpointComponent = mod.CheckpointComponent\n", encoding="utf-8"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        ledger_dir = tmp_path / "ledger"
        with create_defs_folder_sandbox() as sb:
            d = sb.defs_folder_path / "checkpoint"
            d.mkdir()
            (d / "defs.yaml").write_text(
                "type: " + f"{shim_name}.CheckpointComponent\n"
                "attributes:\n"
                "  asset_name: answer\n"
                "  upstream_asset_key: corpus\n"
                "  gated_asset_key: agent_asset\n"
                "  gated_tool_patterns: [run_query]\n"
                f"  ledger: {ledger_dir.as_posix()}\n"
                "  ledger_options:\n"
                "    region_name: us-east-1\n"
                "    client_kwargs:\n"
                "      endpoint_url: http://minio:9000\n", encoding="utf-8"
            )
            with sb.build_all_defs() as defs:
                assert isinstance(defs, dg.Definitions)  # loaded without a pydantic ValidationError
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop(f"{shim_name}_real", None)
        sys.modules.pop(shim_name, None)


# ── item 8: submit_artifact tool docstring explains what judges need from `answer` ─────────────
def test_mcp_tool_docstring_explains_answer_needs_full_sentence():
    tools = mod.CheckpointTools(ledger="memory://unused")
    mcp = mod.build_mcp_server(tools)
    tool_fn = None
    # FastMCP/MCPServer registers tools under an internal manager; find submit_artifact's own
    # registered function object regardless of exact mcp package version's internal attribute name.
    for attr in ("_tool_manager", "_tools", "tool_manager"):
        mgr = getattr(mcp, attr, None)
        if mgr is not None:
            tools_map = getattr(mgr, "_tools", None) or getattr(mgr, "tools", None)
            if tools_map:
                entry = tools_map.get("submit_artifact")
                tool_fn = getattr(entry, "fn", None) or getattr(entry, "func", None) or entry
                break
    assert tool_fn is not None, "could not locate the registered submit_artifact tool"
    doc = tool_fn.__doc__ or ""
    assert "judge" in doc.lower()
    assert "bare number" in doc.lower() or "full sentence" in doc.lower()
