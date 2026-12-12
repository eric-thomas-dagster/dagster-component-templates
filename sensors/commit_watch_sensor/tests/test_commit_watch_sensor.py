import dagster as dg
import pytest

from .conftest import load_component_module

_mod = load_component_module()
CommitWatchSensorComponent = _mod.CommitWatchSensorComponent


def _build_component(**overrides):
    defaults = dict(
        sensor_name="commit_watch_sensor",
        asset_keys=["my_corpus"],
        github_repo="my-org/my-repo",
        github_ref="main",
    )
    defaults.update(overrides)
    return CommitWatchSensorComponent(**defaults)


@dg.asset
def my_corpus():
    return 1


def _get_sensor_fn(component):
    sensor_def = component.build_defs(None).sensors[0]
    defs = dg.Definitions(assets=[my_corpus], sensors=[sensor_def])
    return defs.resolve_sensor_def(sensor_def.name)


def _fake_commit_response(sha):
    class _Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"sha": sha}

    return _Resp()


def _fake_compare_response(files):
    class _Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"files": [{"filename": f} for f in files]}

    return _Resp()


def test_changed_sha_triggers_run_request_with_tags(monkeypatch):
    import requests

    component = _build_component()
    sensor_fn = _get_sensor_fn(component)

    captured = {}

    def fake_get(url, headers=None, timeout=None):
        captured["url"] = url
        captured["headers"] = headers
        captured["timeout"] = timeout
        return _fake_commit_response("abc123def456")

    monkeypatch.setattr(requests, "get", fake_get)

    ctx = dg.build_sensor_context()
    result = sensor_fn(ctx)

    assert isinstance(result, dg.RunRequest)
    assert result.run_key == "abc123def456"
    assert result.tags["github_repo"] == "my-org/my-repo"
    assert result.tags["github_ref"] == "main"
    assert result.tags["github_sha"] == "abc123def456"
    assert captured["url"] == "https://api.github.com/repos/my-org/my-repo/commits/main"
    assert captured["timeout"] == 30
    assert ctx.cursor == "abc123def456"


def test_unchanged_sha_returns_skip_reason(monkeypatch):
    import requests

    component = _build_component()
    sensor_fn = _get_sensor_fn(component)

    monkeypatch.setattr(requests, "get", lambda *a, **k: _fake_commit_response("samesha123"))

    ctx = dg.build_sensor_context(cursor="samesha123")
    result = sensor_fn(ctx)

    assert isinstance(result, dg.SkipReason)


def test_cursor_persists_across_ticks(monkeypatch):
    import requests

    component = _build_component()
    sensor_fn = _get_sensor_fn(component)

    monkeypatch.setattr(requests, "get", lambda *a, **k: _fake_commit_response("sha-one"))
    first_ctx = dg.build_sensor_context()
    first_result = sensor_fn(first_ctx)
    assert isinstance(first_result, dg.RunRequest)
    assert first_ctx.cursor == "sha-one"

    second_ctx = dg.build_sensor_context(cursor=first_ctx.cursor)
    second_result = sensor_fn(second_ctx)
    assert isinstance(second_result, dg.SkipReason)


def test_path_filter_fires_on_matching_commit(monkeypatch):
    import requests

    component = _build_component(path_filter="docs/**,*.md")
    sensor_fn = _get_sensor_fn(component)

    urls_called = []

    def fake_get(url, headers=None, timeout=None):
        urls_called.append(url)
        if "/compare/" in url:
            assert url == "https://api.github.com/repos/my-org/my-repo/compare/old-sha...new-sha"
            return _fake_compare_response(["docs/guide.md", "src/other.py"])
        return _fake_commit_response("new-sha")

    monkeypatch.setattr(requests, "get", fake_get)

    ctx = dg.build_sensor_context(cursor="old-sha")
    result = sensor_fn(ctx)

    assert isinstance(result, dg.RunRequest)
    assert any("/compare/" in u for u in urls_called)
    assert ctx.cursor == "new-sha"


def test_path_filter_skips_non_matching_commit(monkeypatch):
    import requests

    component = _build_component(path_filter="docs/**,*.md")
    sensor_fn = _get_sensor_fn(component)

    def fake_get(url, headers=None, timeout=None):
        if "/compare/" in url:
            return _fake_compare_response(["src/unrelated.py", "tests/test_foo.py"])
        return _fake_commit_response("new-sha")

    monkeypatch.setattr(requests, "get", fake_get)

    ctx = dg.build_sensor_context(cursor="old-sha")
    result = sensor_fn(ctx)

    assert isinstance(result, dg.SkipReason)
    # cursor still advances so the filtered-out range isn't re-compared forever
    assert ctx.cursor == "new-sha"


def test_path_filter_skipped_entirely_on_first_tick(monkeypatch):
    """No prior cursor means nothing to compare against -- the filter can't suppress the very first
    observed SHA, same as every other cursor-based sensor in this repo."""
    import requests

    component = _build_component(path_filter="docs/**")
    sensor_fn = _get_sensor_fn(component)

    calls = {"compare": 0}

    def fake_get(url, headers=None, timeout=None):
        if "/compare/" in url:
            calls["compare"] += 1
            return _fake_compare_response([])
        return _fake_commit_response("first-sha")

    monkeypatch.setattr(requests, "get", fake_get)

    ctx = dg.build_sensor_context()
    result = sensor_fn(ctx)

    assert isinstance(result, dg.RunRequest)
    assert calls["compare"] == 0


def test_path_filter_fails_open_on_compare_api_error(monkeypatch):
    """A broken Compare API call must never silently suppress a real rebuild."""
    import requests

    component = _build_component(path_filter="docs/**")
    sensor_fn = _get_sensor_fn(component)

    def fake_get(url, headers=None, timeout=None):
        if "/compare/" in url:
            raise RuntimeError("network error")
        return _fake_commit_response("new-sha")

    monkeypatch.setattr(requests, "get", fake_get)

    ctx = dg.build_sensor_context(cursor="old-sha")
    result = sensor_fn(ctx)

    assert isinstance(result, dg.RunRequest)


def test_token_env_var_sets_authorization_header(monkeypatch):
    import requests

    component = _build_component(github_token_env_var="MY_GH_TOKEN")
    sensor_fn = _get_sensor_fn(component)
    monkeypatch.setenv("MY_GH_TOKEN", "sekret")

    captured = {}

    def fake_get(url, headers=None, timeout=None):
        captured["headers"] = headers
        return _fake_commit_response("sha-x")

    monkeypatch.setattr(requests, "get", fake_get)

    sensor_fn(dg.build_sensor_context())

    assert captured["headers"]["Authorization"] == "Bearer sekret"


def test_no_token_means_no_authorization_header(monkeypatch):
    import requests

    component = _build_component(github_token_env_var="UNSET_TOKEN_VAR_XYZ")
    sensor_fn = _get_sensor_fn(component)
    monkeypatch.delenv("UNSET_TOKEN_VAR_XYZ", raising=False)

    captured = {}

    def fake_get(url, headers=None, timeout=None):
        captured["headers"] = headers
        return _fake_commit_response("sha-y")

    monkeypatch.setattr(requests, "get", fake_get)

    sensor_fn(dg.build_sensor_context())

    assert "Authorization" not in captured["headers"]


def test_default_status_defaults_to_stopped():
    component = _build_component()
    sensor_def = component.build_defs(None).sensors[0]
    assert sensor_def.default_status == dg.DefaultSensorStatus.STOPPED


def test_default_status_running_is_honored():
    component = _build_component(default_status="RUNNING")
    sensor_def = component.build_defs(None).sensors[0]
    assert sensor_def.default_status == dg.DefaultSensorStatus.RUNNING


def _fake_json(data):
    class _Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return data

    return _Resp()


@pytest.mark.parametrize("checks,fires,cursor", [
    ([], False, "old"),                                                           # deploy not started yet: wait
    ([{"name": "Deploy", "status": "in_progress", "started_at": "1"}], False, "old"),  # still deploying: wait
    ([{"name": "Deploy", "status": "completed", "conclusion": "failure", "started_at": "1"}], False, "new"),  # failed: skip it
    ([{"name": "Deploy", "status": "completed", "conclusion": "failure", "started_at": "1"},
      {"name": "Deploy", "status": "completed", "conclusion": "success", "started_at": "2"}], True, "new"),  # re-run passed
])
def test_wait_for_check_fires_only_after_the_deploy_succeeds(monkeypatch, checks, fires, cursor):
    import requests

    sensor_fn = _get_sensor_fn(_build_component(wait_for_check="Deploy"))
    seen = []

    def fake_get(url, headers=None, timeout=None, params=None):
        seen.append((url, params))
        if url.endswith("/check-runs"):
            return _fake_json({"check_runs": checks})
        return _fake_commit_response("new")

    monkeypatch.setattr(requests, "get", fake_get)
    ctx = dg.build_sensor_context(cursor="old")
    result = sensor_fn(ctx)
    assert isinstance(result, dg.RunRequest) == fires
    assert ctx.cursor == cursor
    assert seen[-1] == ("https://api.github.com/repos/my-org/my-repo/commits/new/check-runs", {"check_name": "Deploy", "filter": "latest"})


def test_wait_for_check_waits_on_github_errors(monkeypatch):
    import requests

    sensor_fn = _get_sensor_fn(_build_component(wait_for_check="Deploy"))

    def fake_get(url, headers=None, timeout=None, params=None):
        if url.endswith("/check-runs"):
            raise requests.ConnectionError("boom")
        return _fake_commit_response("new")

    monkeypatch.setattr(requests, "get", fake_get)
    ctx = dg.build_sensor_context(cursor="old")
    assert isinstance(sensor_fn(ctx), dg.SkipReason) and ctx.cursor == "old"


@pytest.mark.parametrize("job,fires", [
    ({"name": "Deploy", "status": "completed", "conclusion": "success", "started_at": "1"}, True),
    ({"name": "Deploy", "status": "in_progress", "started_at": "1"}, False),
    ({"name": "Other", "status": "completed", "conclusion": "success", "started_at": "1"}, False),
])
def test_wait_for_check_falls_back_to_the_actions_api_when_checks_are_forbidden(monkeypatch, job, fires):
    import requests

    sensor_fn = _get_sensor_fn(_build_component(wait_for_check="Deploy"))
    seen = []

    class _Forbidden:
        status_code = 403

        def raise_for_status(self):
            raise requests.HTTPError("403")

    def fake_get(url, headers=None, timeout=None, params=None):
        seen.append((url, params))
        if url.endswith("/check-runs"):
            return _Forbidden()
        if url.endswith("/actions/runs"):
            return _fake_json({"workflow_runs": [{"id": 42}]})
        if url.endswith("/actions/runs/42/jobs"):
            return _fake_json({"jobs": [job]})
        return _fake_commit_response("new")

    monkeypatch.setattr(requests, "get", fake_get)
    ctx = dg.build_sensor_context(cursor="old")
    assert isinstance(sensor_fn(ctx), dg.RunRequest) == fires
    assert ("https://api.github.com/repos/my-org/my-repo/actions/runs", {"head_sha": "new", "per_page": 20}) in seen
