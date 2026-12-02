from .conftest import FakeResponse


def _resource(mod, **overrides):
    kwargs = dict(base_url="http://localhost:5678", api_key="fake-key")
    kwargs.update(overrides)
    return mod.N8nResource(**kwargs)


def test_trigger_webhook_returns_status_and_body(mod, fake_requests):
    fake_requests.register("POST", "/webhook/my-hook", FakeResponse(json_body={"message": "Workflow was started"}, status_code=200))

    result = _resource(mod).trigger_webhook("my-hook", payload={"a": 1})

    assert result == {"status_code": 200, "body": {"message": "Workflow was started"}}
    call = fake_requests.calls[0]
    assert call["url"] == "http://localhost:5678/webhook/my-hook"
    assert call["json"] == {"a": 1}


def test_trigger_webhook_test_mode_uses_webhook_test_path(mod, fake_requests):
    fake_requests.register("POST", "/webhook-test/my-hook", FakeResponse(json_body={"ok": True}))

    _resource(mod).trigger_webhook("my-hook", test_mode=True)

    assert fake_requests.calls[0]["url"] == "http://localhost:5678/webhook-test/my-hook"


def test_trigger_webhook_does_not_raise_on_non_2xx(mod, fake_requests):
    fake_requests.register("POST", "/webhook/bad-hook", FakeResponse(json_body={"code": 404, "message": "not registered"}, status_code=404))

    result = _resource(mod).trigger_webhook("bad-hook")

    assert result["status_code"] == 404
    assert result["body"]["message"] == "not registered"


def test_trigger_webhook_falls_back_to_text_on_non_json_body(mod, fake_requests):
    fake_requests.register("POST", "/webhook/plain", FakeResponse(text_body="plain text reply", status_code=200))

    result = _resource(mod).trigger_webhook("plain")

    assert result == {"status_code": 200, "body": "plain text reply"}


def test_get_execution_returns_real_fields(mod, fake_requests):
    fake_requests.register("GET", "/api/v1/executions/2", FakeResponse(json_body={"id": "2", "status": "success", "finished": True, "workflowId": "abc"}))

    result = _resource(mod).get_execution("2")

    assert result["status"] == "success"
    assert fake_requests.calls[0]["params"] == {"includeData": "false"}


def test_get_execution_include_data_passes_query_param(mod, fake_requests):
    fake_requests.register("GET", "/api/v1/executions/2", FakeResponse(json_body={"id": "2", "status": "running"}))

    _resource(mod).get_execution("2", include_data=True)

    assert fake_requests.calls[0]["params"] == {"includeData": "true"}


def test_list_executions_filters_by_workflow_and_status(mod, fake_requests):
    fake_requests.register("GET", "/api/v1/executions", FakeResponse(json_body={"data": [{"id": "1"}], "nextCursor": None}))

    result = _resource(mod).list_executions(workflow_id="wf1", status="success", limit=5)

    assert result == [{"id": "1"}]
    params = fake_requests.calls[0]["params"]
    assert params == {"limit": 5, "workflowId": "wf1", "status": "success"}


def test_activate_workflow_returns_active_true(mod, fake_requests):
    fake_requests.register("POST", "/api/v1/workflows/wf1/activate", FakeResponse(json_body={"id": "wf1", "active": True}))

    result = _resource(mod).activate_workflow("wf1")

    assert result["active"] is True


def test_deactivate_workflow_raises_on_403_forbidden(mod, fake_requests):
    fake_requests.register("POST", "/api/v1/workflows/wf1/deactivate", FakeResponse(json_body={"message": "Forbidden"}, status_code=403))

    try:
        _resource(mod).deactivate_workflow("wf1")
        assert False, "expected an exception"
    except Exception as e:
        assert "403" in str(e)


def test_api_key_sent_as_header_when_set(mod, fake_requests):
    fake_requests.register("GET", "/api/v1/executions", FakeResponse(json_body={"data": []}))

    _resource(mod, api_key="secret-key").list_executions()

    assert fake_requests.calls[0]["headers"]["X-N8N-API-KEY"] == "secret-key"


def test_no_api_key_header_when_unset(mod, fake_requests):
    fake_requests.register("GET", "/api/v1/executions", FakeResponse(json_body={"data": []}))

    _resource(mod, api_key="").list_executions()

    assert "X-N8N-API-KEY" not in fake_requests.calls[0]["headers"]


def test_component_build_defs_registers_resource(mod):
    component = mod.N8nResourceComponent(base_url="http://localhost:5678", api_key_env_var=None)
    defs = component.build_defs(context=None)
    assert "n8n_resource" in defs.resources
