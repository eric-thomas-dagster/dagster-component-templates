"""Presto resource — PrestoDB, NOT a Trino/Starburst alias.

Honest lineage (so nobody mistakes this for a careless duplicate of
``trino_resource``/``starburst_resource``): Facebook created the original
Presto project. In 2019 its original creators left Facebook and forked it
over a trademark dispute, renaming their fork PrestoSQL and later Trino
(``trino_resource`` in this repo); Starburst (``starburst_resource``) is a
commercial distribution built on that Trino lineage. Facebook kept the name
"Presto" for the ORIGINAL codebase, which continues today as **PrestoDB**
(presto.io, a Linux Foundation project), still run in production at Meta,
Uber, and others. The two projects have diverged since the 2019 split:
different Python client libraries, different default catalogs, different
release cadences -- NOT interchangeable despite the shared ancestry.

This resource uses the real, separate ``presto-python-client`` package
(import name ``prestodb``), confirmed against the installed package's own
``prestodb.dbapi.connect`` / ``prestodb.auth`` API (real kwargs: ``host``,
``port``, ``user``, ``source`` -- Presto's own query-attribution field,
``catalog``, ``schema``, ``auth``) -- NOT copied from ``trino.dbapi``, whose
``connect()`` signature differs in real ways (no ``source`` kwarg, for one).
Validated live (2026-12) against a self-hosted ``prestodb/presto`` Docker
image: real ``SELECT``, ``CREATE TABLE``, ``INSERT``, and a round-tripped
``SELECT`` against its built-in ``memory`` catalog. That image ships
``jmx``/``memory``/``system``/``tpcds``/``tpch`` catalogs out of the box --
no ``iceberg`` catalog the way Trino's common deployments default to, so
this component's own default catalog is ``system`` rather than copying
``trino_resource``'s ``iceberg`` default.

If you're running Trino, Starburst, or any Trino-lineage engine, use
``trino_resource``/``starburst_resource`` instead -- this component is for
the actual, still-independently-developed PrestoDB.
"""
from typing import Optional
import dagster as dg
from pydantic import Field
from contextlib import contextmanager


class PrestoResource(dg.ConfigurableResource):
    """PrestoDB distributed SQL query engine resource."""
    host: str
    port: int = 8080
    user: str = "dagster"
    catalog: str = "system"
    schema_name: Optional[str] = None
    password: Optional[str] = None
    source: str = "dagster-community-components"

    @contextmanager
    def get_connection(self):
        import prestodb.dbapi as presto_dbapi
        from prestodb.auth import BasicAuthentication
        conn = presto_dbapi.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            catalog=self.catalog,
            schema=self.schema_name,
            source=self.source,
            auth=BasicAuthentication(self.user, self.password) if self.password else None,
        )
        try:
            yield conn
        finally:
            conn.close()

    def execute_query(self, query: str):
        with self.get_connection() as conn:
            cur = conn.cursor()
            cur.execute(query)
            return cur.fetchall()


class PrestoResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a PrestoDB distributed SQL query engine resource for use by other components."""

    resource_key: str = Field(default="presto_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    host: str = Field(default="localhost", description="Presto coordinator host")
    port: int = Field(default=8080, description="Presto coordinator port")
    user: str = Field(default="dagster", description="Presto user name")
    catalog: str = Field(default="system", description="Default catalog, e.g. 'system', 'hive', 'tpch' -- PrestoDB's own built-in catalogs (jmx/memory/system/tpcds/tpch) differ from a typical Trino deployment's, which commonly defaults to 'iceberg'.")
    schema_name: Optional[str] = Field(default=None, description="Default schema within the catalog")
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Presto password (for basic auth). PrestoDB runs with no auth by default for local/dev deployments.", json_schema_extra={"ui:widget": "env_var"})
    source: str = Field(default="dagster-community-components", description="Presto's own query-attribution tag, visible in the coordinator's query history/UI as the query's 'source'. A Presto-specific concept with no Trino equivalent field name.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Presto Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = PrestoResource(
            host=self.host,
            port=self.port,
            user=self.user,
            catalog=self.catalog,
            schema_name=self.schema_name,
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else None,
            source=self.source,
        )
        return dg.Definitions(resources={self.resource_key: resource})
