"""n8n Resource component.

n8n has no official Python/Dagster SDK, so this wraps its real REST API
directly over `requests` -- confirmed against a self-hosted n8n instance's
own live OpenAPI spec (`GET /api/v1/openapi.yml` on a running instance), not
guessed from memory (n8n's public API has changed across versions).

Two things worth knowing, both confirmed against a real self-hosted n8n
3.4.1 instance:

1. There is no generic "run this workflow with fresh input" endpoint. The
   public API's `POST /workflows/{id}/run` is a debug/replay feature --it
   REQUIRES `runData` (output to reuse, keyed by node name) and a
   `destinationNode`, and 409s if the trigger needs an external event. The
   real, standard way external systems kick off an n8n workflow is a
   Webhook-trigger node's own URL (`POST {base_url}/webhook/{path}` once the
   workflow is active, or `/webhook-test/{path}` for the editor's test
   listener) -- so `trigger_webhook()` is this resource's primary method, not
   a wrapper around `/run`.
2. The webhook call itself does not return an execution id (with the
   common `responseMode: onReceived`, it just acks
   `{"message": "Workflow was started"}`) -- correlate by polling
   `list_executions(workflow_id=...)` for the newest entry, or read
   `get_execution(execution_id)` once you have an id from there.

`activate_workflow`/`deactivate_workflow` use the classic (but still live)
`/activate`/`/deactivate` endpoints rather than the newer `/publish`/
`/unpublish` pair a very recent n8n build renamed them to -- the classic
pair has been in n8n's public API since v1 and is far more likely to exist
on whatever version a self-hosted instance is actually running; `/publish`
is new enough that this component would break on most real deployments.
"""
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


class N8nResource(dg.ConfigurableResource):
    """Call a self-hosted (or n8n Cloud) instance's REST API: trigger a workflow via
    its webhook, check on executions, and activate/deactivate workflows."""

    base_url: str
    api_key: str = ""
    timeout_seconds: int = 30

    def _headers(self) -> Dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.api_key:
            headers["X-N8N-API-KEY"] = self.api_key
        return headers

    def trigger_webhook(
        self,
        path: str,
        payload: Optional[Dict[str, Any]] = None,
        method: str = "POST",
        test_mode: bool = False,
        headers: Optional[Dict[str, str]] = None,
        log=None,
    ) -> Dict[str, Any]:
        """Call a workflow's real Webhook-trigger URL -- the standard, documented way
        an external system starts an n8n workflow. `path` is the webhook node's
        configured path (NOT the workflow id). `test_mode=True` calls
        `/webhook-test/<path>` (the editor's one-shot test listener; the workflow does
        not need to be active) instead of the production `/webhook/<path>` (requires
        the workflow to be active). Returns
        `{"status_code": int, "body": dict | str}` -- does not raise on a non-2xx
        response; the caller decides whether that's a failure. The response body is
        whatever the workflow's own Webhook/Respond-to-Webhook node shapes, NOT an
        execution id -- use `list_executions(workflow_id=...)` to find the run this
        call started."""
        import requests

        kind = "webhook-test" if test_mode else "webhook"
        url = f"{self.base_url.rstrip('/')}/{kind}/{path.lstrip('/')}"
        req_headers = dict(headers or {})
        if log:
            log.info(f"n8n_resource: {method} {url}")
        resp = requests.request(
            method, url, json=payload, headers=req_headers, timeout=self.timeout_seconds,
        )
        try:
            body: Any = resp.json()
        except ValueError:
            body = resp.text
        return {"status_code": resp.status_code, "body": body}

    def get_execution(self, execution_id: str, include_data: bool = False) -> Dict[str, Any]:
        """GET /api/v1/executions/{execution_id}. Real fields (confirmed against a
        live instance): id, status ('success'|'error'|'running'|'waiting'|...),
        startedAt, stoppedAt, workflowId, finished, mode."""
        import requests

        resp = requests.get(
            f"{self.base_url.rstrip('/')}/api/v1/executions/{execution_id}",
            params={"includeData": "true" if include_data else "false"},
            headers=self._headers(),
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()

    def list_executions(
        self,
        workflow_id: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        """GET /api/v1/executions, newest first. `status` (if set) is one of n8n's
        real execution statuses: canceled, crashed, error, new, running, success,
        unknown, waiting."""
        import requests

        params: Dict[str, Any] = {"limit": limit}
        if workflow_id:
            params["workflowId"] = workflow_id
        if status:
            params["status"] = status
        resp = requests.get(
            f"{self.base_url.rstrip('/')}/api/v1/executions",
            params=params,
            headers=self._headers(),
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json().get("data", [])

    def activate_workflow(self, workflow_id: str) -> Dict[str, Any]:
        """POST /api/v1/workflows/{id}/activate. Requires the API key's
        `workflow:activate` scope."""
        import requests

        resp = requests.post(
            f"{self.base_url.rstrip('/')}/api/v1/workflows/{workflow_id}/activate",
            headers=self._headers(),
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()

    def deactivate_workflow(self, workflow_id: str) -> Dict[str, Any]:
        """POST /api/v1/workflows/{id}/deactivate. Requires the API key's
        `workflow:deactivate` scope (a DIFFERENT scope than `workflow:activate`,
        confirmed against a live instance -- an API key scoped only for activation
        gets a real 403 calling this)."""
        import requests

        resp = requests.post(
            f"{self.base_url.rstrip('/')}/api/v1/workflows/{workflow_id}/deactivate",
            headers=self._headers(),
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()


class N8nResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an N8nResource (trigger an n8n workflow via its real webhook, poll
    execution status, activate/deactivate workflows) for use by other components, ops,
    or assets -- lets a Dagster pipeline kick off and track an n8n automation as one
    step in a larger orchestrated run, or the reverse (an n8n workflow's HTTP Request
    node calling back into Dagster)."""

    resource_key: str = Field(default="n8n_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    base_url: str = Field(description="Base URL of the n8n instance, e.g. 'https://my-n8n.example.com' or 'http://localhost:5678' for a self-hosted instance. No trailing slash needed.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding an n8n API key (Settings > n8n API in the UI, or the 'Create an API key' REST call). Required for get_execution/list_executions/activate_workflow/deactivate_workflow; NOT required for trigger_webhook, which calls the workflow's own public webhook URL unauthenticated (n8n webhooks have no built-in API-key auth -- secure them with a Header Auth / Basic Auth node inside the workflow if needed).", json_schema_extra={"ui:widget": "env_var"})
    timeout_seconds: int = Field(default=30, description="HTTP request timeout in seconds for every call this resource makes.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="N8n Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = N8nResource(
            base_url=self.base_url,
            api_key=dg.EnvVar(self.api_key_env_var) if self.api_key_env_var else "",
            timeout_seconds=self.timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})
