"""metric_definitions_source (new-feedback item 5): derive {metric_name: source_path} straight
from a real context-repo local directory's metrics/*.yaml files, falling back to the static
metric_definitions map for anything the derived source doesn't cover."""
import base64
import json
from unittest.mock import patch

from .conftest import load_component_module

mod = load_component_module()


def _write_metric(context_dir, filename, name, sql="select 1"):
    metrics_dir = context_dir / "metrics"
    metrics_dir.mkdir(parents=True, exist_ok=True)
    (metrics_dir / filename).write_text(f"name: {name}\nsql: \"{sql}\"\n", encoding="utf-8")


def test_fetch_from_local_dir_returns_name_to_source_path(tmp_path):
    context_dir = tmp_path / "context"
    _write_metric(context_dir, "wau.yaml", "weekly_active_users")
    _write_metric(context_dir, "mau.yaml", "monthly_active_users")

    out = mod._fetch_context_repo_metric_definitions({"context_local_dir": str(context_dir)})
    assert out == {"weekly_active_users": "metrics/wau.yaml", "monthly_active_users": "metrics/mau.yaml"}


def test_context_path_is_not_applied_for_local_dir_mode(tmp_path):
    """Confirmed against ContextSqlToolServerComponent's own _load_local, which ignores
    context_path entirely for local-dir mode (it's documented as already being AT the context
    root) -- metrics live directly under {context_local_dir}/metrics/, never under
    {context_local_dir}/{context_path}/metrics/."""
    context_dir = tmp_path / "context"
    _write_metric(context_dir, "wau.yaml", "weekly_active_users")

    out = mod._fetch_context_repo_metric_definitions({
        "context_local_dir": str(context_dir), "context_path": "some/other/prefix",
    })
    assert out == {"weekly_active_users": "metrics/wau.yaml"}


def test_missing_metrics_dir_returns_empty_not_an_error(tmp_path):
    out = mod._fetch_context_repo_metric_definitions({"context_local_dir": str(tmp_path / "nope")})
    assert out == {}


def test_malformed_metric_yaml_is_skipped_not_raised(tmp_path):
    context_dir = tmp_path / "context"
    metrics_dir = context_dir / "metrics"
    metrics_dir.mkdir(parents=True)
    (metrics_dir / "bad.yaml").write_text("name: [unterminated\n", encoding="utf-8")
    (metrics_dir / "good.yaml").write_text("name: ok_metric\nsql: \"select 1\"\n", encoding="utf-8")

    out = mod._fetch_context_repo_metric_definitions({"context_local_dir": str(context_dir)})
    assert out == {"ok_metric": "metrics/good.yaml"}


def test_no_config_at_all_returns_empty():
    assert mod._fetch_context_repo_metric_definitions({}) == {}


def test_verify_all_merges_static_over_derived_and_fills_in_for_uncovered_metric(tmp_path):
    """static map wins when both define the same metric (so it works as a real override for a
    metric the context-repo derivation gets wrong); the derived entry only fills in a metric the
    static map doesn't cover at all."""
    context_dir = tmp_path / "context"
    _write_metric(context_dir, "wau.yaml", "weekly_active_users")
    _write_metric(context_dir, "dau.yaml", "daily_active_users")

    static_map = {
        "weekly_active_users": "override/static/path.sql",  # should OVERRIDE the derived entry
        "monthly_active_users": "static/mau.sql",  # only in the static map -- should still apply
    }
    source_cfg = {"context_local_dir": str(context_dir)}

    # static entry wins for a metric both define
    artifact_wau_derived = {"metric": "weekly_active_users", "definition_from": "metrics/wau.yaml"}
    verdicts, _ = mod._verify_all(artifact_wau_derived, metric_definitions=static_map, metric_definitions_source=source_cfg)
    assert verdicts["definition_file_matches"]["passed"] is False  # the derived path no longer matches

    artifact_wau_static = {"metric": "weekly_active_users", "definition_from": "override/static/path.sql"}
    verdicts, _ = mod._verify_all(artifact_wau_static, metric_definitions=static_map, metric_definitions_source=source_cfg)
    assert verdicts["definition_file_matches"]["passed"] is True

    # static map is consulted for a metric the derived source doesn't cover at all
    artifact_mau = {"metric": "monthly_active_users", "definition_from": "static/mau.sql"}
    verdicts, _ = mod._verify_all(artifact_mau, metric_definitions=static_map, metric_definitions_source=source_cfg)
    assert verdicts["definition_file_matches"]["passed"] is True

    # derived entry fills in a metric the static map doesn't cover at all
    artifact_dau = {"metric": "daily_active_users", "definition_from": "metrics/dau.yaml"}
    verdicts, _ = mod._verify_all(artifact_dau, metric_definitions=static_map, metric_definitions_source=source_cfg)
    assert verdicts["definition_file_matches"]["passed"] is True


def test_verify_all_falls_back_to_static_map_entirely_when_source_fetch_fails(tmp_path):
    static_map = {"weekly_active_users": "static/wau.sql"}
    bad_source_cfg = {"context_local_dir": str(tmp_path / "does_not_exist")}

    artifact = {"metric": "weekly_active_users", "definition_from": "static/wau.sql"}
    verdicts, _ = mod._verify_all(artifact, metric_definitions=static_map, metric_definitions_source=bad_source_cfg)
    assert verdicts["definition_file_matches"]["passed"] is True


def test_verify_all_with_no_metric_definitions_source_behaves_exactly_as_before():
    """Back-compat: omitting metric_definitions_source entirely must not change any existing
    behavior -- only the static map applies."""
    static_map = {"weekly_active_users": "metrics/wau.sql"}
    artifact_good = {"metric": "weekly_active_users", "definition_from": "metrics/wau.sql"}
    artifact_bad = {"metric": "weekly_active_users", "definition_from": "wrong.sql"}

    verdicts, _ = mod._verify_all(artifact_good, metric_definitions=static_map)
    assert verdicts["definition_file_matches"]["passed"] is True
    verdicts, _ = mod._verify_all(artifact_bad, metric_definitions=static_map)
    assert verdicts["definition_file_matches"]["passed"] is False


# ── GitHub-mode: paths must be relative to context_path, matching what ContextSqlToolServerComponent
# itself reports as definition_from (the real bug reported against Hooli's own 0.10.210 usage) ──────

class _FakeGithubResponse:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


def _fake_github_get(url, headers=None, params=None, timeout=None):
    if url.endswith("/commits/hooli-warehouse"):
        return _FakeGithubResponse({"sha": "deadbeef"})
    if url.endswith("/git/trees/deadbeef"):
        return _FakeGithubResponse({"tree": [
            {"type": "blob", "path": "context/metrics/enterprise_revenue.yaml"},
            {"type": "blob", "path": "context/README.md"},  # not under metrics/ -- must be excluded
        ]})
    if url.endswith("/contents/context/metrics/enterprise_revenue.yaml"):
        content = base64.b64encode(b"name: enterprise_revenue\nsql: \"select 1\"\n").decode("ascii")
        return _FakeGithubResponse({"content": content})
    raise AssertionError(f"unexpected URL in test: {url}")


def test_github_mode_derives_path_relative_to_context_path_not_the_raw_repo_tree_path():
    """The real reported bug: a derived path like 'context/metrics/enterprise_revenue.yaml' (the
    raw repo-tree path) never matches ContextSqlToolServerComponent's own definition_from, which is
    ALREADY relative to context_path ('metrics/enterprise_revenue.yaml') -- so a correct submission
    always failed definition_file_matches. Must strip the context_path prefix the same way."""
    cfg = {
        "context_repo": "eric-thomas-dagster/context-repo-demo", "context_ref": "hooli-warehouse",
        "context_path": "context",
    }
    with patch("requests.get", side_effect=_fake_github_get):
        out = mod._fetch_context_repo_metric_definitions(cfg)
    assert out == {"enterprise_revenue": "metrics/enterprise_revenue.yaml"}


def test_github_mode_end_to_end_with_run_metrics_own_definition_from_shape():
    """A run_metric-reported definition_from (no context_path prefix) must match the derived map
    end-to-end through _verify_all -- proving the fix, not just the raw dict shape above."""
    cfg = {
        "context_repo": "eric-thomas-dagster/context-repo-demo", "context_ref": "hooli-warehouse",
        "context_path": "context",
    }
    artifact = {"metric": "enterprise_revenue", "definition_from": "metrics/enterprise_revenue.yaml"}
    with patch("requests.get", side_effect=_fake_github_get):
        verdicts, _ = mod._verify_all(artifact, metric_definitions_source=cfg)
    assert verdicts["definition_file_matches"]["passed"] is True
