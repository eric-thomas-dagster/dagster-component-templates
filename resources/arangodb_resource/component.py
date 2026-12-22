"""ArangoDBResourceComponent.

Register a reusable `ArangoDBResource` exposing `execute_aql(query, bind_vars=None)` --
the Airflow `ArangoDBHook`/`AQLOperator` equivalent for ArangoDB, a multi-model
(document + graph + key-value) database queried via AQL (ArangoDB Query Language).

Uses the real official `python-arango` driver (`arango.ArangoClient`), confirmed
against the installed package's actual API (not guessed): `ArangoClient(hosts=...)`,
`client.db(name, username=..., password=...)`, `db.aql.execute(query, bind_vars=...)`
returning a `Cursor` (iterated here into a plain list, matching this repo's other
query-resource conventions like `trino_resource.execute_query`).
"""
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


class ArangoDBResource(dg.ConfigurableResource):
    hosts: str = "http://localhost:8529"
    database: str = "_system"
    username: str = "root"
    password: Optional[str] = None
    timeout_seconds: int = 60

    def _get_client(self):
        from arango import ArangoClient

        return ArangoClient(hosts=self.hosts, request_timeout=self.timeout_seconds)

    def _get_db(self, client=None):
        client = client if client is not None else self._get_client()
        return client.db(self.database, username=self.username, password=self.password or "")

    def execute_aql(self, query: str, bind_vars: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        # The cursor is fully read into a list BEFORE the client (and its HTTP session) is
        # closed, so nothing returned here depends on the closed connection.
        client = self._get_client()
        try:
            db = self._get_db(client)
            cursor = db.aql.execute(query, bind_vars=bind_vars)
            return list(cursor)
        finally:
            close = getattr(client, "close", None)
            if close is not None:
                try:
                    close()
                except Exception as e:  # never mask the query's own result/error
                    dg.get_dagster_logger().warning(f"arangodb_resource: error closing ArangoClient: {e}")


class ArangoDBResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an ArangoDB resource (AQL queries over a multi-model document/graph
    database) for use by other components."""

    resource_key: str = Field(default="arangodb_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    hosts: str = Field(default="http://localhost:8529", description="ArangoDB coordinator URL(s), e.g. 'http://localhost:8529'. Comma-separate multiple coordinator URLs for a cluster.")
    hosts_env_var: Optional[str] = Field(default=None, description="Env var holding the hosts value instead of a literal. Set this OR hosts.", json_schema_extra={"ui:widget": "env_var"})
    database: str = Field(default="_system", description="Database name to connect to.")
    username: str = Field(default="root", description="ArangoDB username.")
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the ArangoDB password. Leave unset for a no-auth instance (e.g. ARANGO_NO_AUTH=1 dev containers).", json_schema_extra={"ui:widget": "env_var"})
    timeout_seconds: int = Field(default=60, description="HTTP request timeout in seconds for every AQL call this resource makes.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="ArangoDB Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        hosts = dg.EnvVar(self.hosts_env_var) if self.hosts_env_var else self.hosts
        password = dg.EnvVar(self.password_env_var) if self.password_env_var else None
        resource = ArangoDBResource(
            hosts=hosts,
            database=self.database,
            username=self.username,
            password=password,
            timeout_seconds=self.timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})
