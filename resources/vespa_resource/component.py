"""Vespa Resource component -- open-source big-data serving/search/vector engine.

Alternative to pinecone_reader/qdrant_resource/weaviate_resource for vector and text
search. Unlike those, Vespa has no single "create a collection and go" call -- a real
Vespa application (one or more schemas: document types, fields, ranking profiles) must
already be deployed via Vespa's own config-server mechanism (the `vespa` CLI, pyvespa's
`ApplicationPackage`/`VespaDocker`/`VespaCloud` deploy helpers, or Vespa Cloud's own
console) before this resource's methods do anything useful. This resource only talks to
an ALREADY-DEPLOYED instance's document/query API -- it does not deploy schemas itself,
the same posture pgvector/qdrant/weaviate resources take toward their own servers.

Confirmed live (2026-12-02) against a real local `vespaengine/vespa` container deployed
via pyvespa's own `VespaDocker` helper with a minimal one-field schema: `userQuery()` in a
YQL query matches nothing unless the schema declares a `fieldset` naming which fields it
searches over (Vespa's own "rank/match" model, not a guess) -- real feed/query/get/delete
round-tripped correctly once that fieldset was added. `schema_name` below is therefore a
REQUIRED field, not optional: every pyvespa document-API call (`feed_data_point`/`query`/
`delete_data`/`get_data`) takes a schema name, and there is no sensible single default.
"""
from typing import Any, Dict, Optional

import dagster as dg
from pydantic import Field


class VespaResource(dg.ConfigurableResource):
    """Thin wrapper around pyvespa's `vespa.application.Vespa` document/query client."""

    endpoint_url: str
    port: Optional[int] = 8080
    schema_name: str
    namespace: Optional[str] = None
    timeout_seconds: int = 30

    def _app(self):
        from vespa.application import Vespa
        return Vespa(url=self.endpoint_url, port=self.port)

    def feed_document(self, doc_id: str, fields: Dict[str, Any]) -> Dict[str, Any]:
        """Feed (insert/replace) one document. Returns the real VespaResponse as a dict."""
        resp = self._app().feed_data_point(
            schema=self.schema_name, data_id=doc_id, fields=fields, namespace=self.namespace,
            timeout=self.timeout_seconds,
        )
        return {"status_code": resp.status_code, "json": resp.json}

    def get_document(self, doc_id: str) -> Optional[Dict[str, Any]]:
        """Fetch one document by id. Returns None if not found (404), the real document
        dict otherwise."""
        resp = self._app().get_data(
            schema=self.schema_name, data_id=doc_id, namespace=self.namespace,
            raise_on_not_found=False, timeout=self.timeout_seconds,
        )
        if resp.status_code == 404:
            return None
        return resp.json

    def delete_document(self, doc_id: str) -> Dict[str, Any]:
        resp = self._app().delete_data(
            schema=self.schema_name, data_id=doc_id, namespace=self.namespace,
            timeout=self.timeout_seconds,
        )
        return {"status_code": resp.status_code, "json": resp.json}

    def query(self, query_text: Optional[str] = None, yql: Optional[str] = None, **kwargs) -> list:
        """Run a real Vespa query. Pass `query_text` for a simple `userQuery()` search over
        the schema's declared `fieldset` (requires the schema to declare one -- see module
        docstring), or a full `yql` string for anything more specific. Returns the matching
        documents' `fields` dicts (not the raw response envelope)."""
        body: Dict[str, Any] = dict(kwargs)
        if yql is not None:
            body["yql"] = yql
        else:
            body["yql"] = f"select * from sources {self.schema_name} where userQuery()"
        if query_text is not None:
            body["query"] = query_text
            body.setdefault("type", "any")
        resp = self._app().query(body=body, timeout=self.timeout_seconds)
        return [hit["fields"] for hit in resp.hits]


class VespaResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Vespa resource (feed/query/get/delete against an already-deployed Vespa
    application) for use by other components."""

    resource_key: str = Field(default="vespa_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    endpoint_url: str = Field(description="Base URL of the already-deployed Vespa instance, e.g. 'http://localhost' or 'https://my-app.vespa-external.aws-us-east-1c.z.vespa-app.cloud'.")
    port: Optional[int] = Field(default=8080, description="Port -- defaults to 8080, the standard Vespa container query/feed port. Confirmed live: pyvespa does NOT default to 8080 itself when this is left as None against a plain host URL, it tries port 80 and fails -- set this to None only when endpoint_url already encodes the right port/scheme (e.g. a Vespa Cloud HTTPS endpoint on 443).")
    schema_name: str = Field(description="The Vespa schema (document type) name every feed/query/get/delete call targets. Must already exist in the deployed application package -- this resource does not deploy schemas.")
    namespace: Optional[str] = Field(default=None, description="Vespa document namespace. Leave unset to use schema_name as the namespace (pyvespa's own default).")
    timeout_seconds: int = Field(default=30, description="Per-request timeout in seconds for every call this resource makes.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Vespa Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = VespaResource(
            endpoint_url=self.endpoint_url,
            port=self.port,
            schema_name=self.schema_name,
            namespace=self.namespace,
            timeout_seconds=self.timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})
