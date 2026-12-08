"""Vertica Resource component — columnar MPP analytics database.

Airflow equivalent: `apache-airflow-providers-vertica`'s `VerticaOperator` /
`VerticaHook` (and, as of provider 3.3.0, `SQLExecuteQueryOperator` against a
Vertica connection). Uses the real `vertica-python` driver (the official,
actively maintained client -- confirmed on PyPI at 1.4.0 as of this writing).

`vertica_python.connect(**options)` takes a flat options dict (host, port,
user, password, database, autocommit, connection_timeout, ...) -- NOT the
same shape as `trino.dbapi.connect()`'s named kwargs, confirmed by reading
the installed package's `Connection.__init__` directly rather than assuming
driver parity. A `Connection` supports only ONE cursor at a time (the
driver's own documented limitation), so `execute_query` opens a fresh
connection per call rather than caching one, the same one-shot-per-call
shape `trino_resource`/`starburst_resource` already use here.

`autocommit` defaults to `False` in vertica-python itself (confirmed in
`connection.py`'s `DEFAULT_AUTOCOMMIT`), which would silently not persist a
plain `INSERT`/`CREATE TABLE` unless the caller remembers to commit. This
component defaults `autocommit=True` instead so `execute_query` "just works"
for DDL/DML the same way a user would expect from the simpler SQL resources
elsewhere in this repo -- override it to `False` if you need explicit
transaction control.
"""
from typing import Any, List, Optional

import dagster as dg
from pydantic import Field


class VerticaResource(dg.ConfigurableResource):
    """Vertica columnar analytics database resource."""
    host: str
    port: int = 5433
    database: str = "VMart"
    user: str = "dbadmin"
    password: Optional[str] = None
    autocommit: bool = True
    connection_timeout_seconds: Optional[int] = None

    def _connect(self):
        import vertica_python

        options = {
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "user": self.user,
            "autocommit": self.autocommit,
        }
        if self.password:
            options["password"] = self.password
        if self.connection_timeout_seconds is not None:
            options["connection_timeout"] = self.connection_timeout_seconds
        return vertica_python.connect(**options)

    def execute_query(self, query: str) -> List[Any]:
        conn = self._connect()
        try:
            cur = conn.cursor()
            cur.execute(query)
            try:
                return cur.fetchall()
            except Exception:
                # Vertica raises if you fetch after a statement with no result set
                # (DDL/most DML) -- that's expected, not a real error.
                return []
        finally:
            conn.close()


class VerticaResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Vertica columnar analytics database resource for use by other components."""

    resource_key: str = Field(default="vertica_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    host: str = Field(default="localhost", description="Vertica host.")
    host_env_var: Optional[str] = Field(default=None, description="Env var containing the Vertica host, as an alternative to the literal host field.", json_schema_extra={"ui:widget": "env_var"})
    port: int = Field(default=5433, description="Vertica port.")
    database: str = Field(default="VMart", description="Vertica database name.")
    user: str = Field(default="dbadmin", description="Vertica user name. Vertica Community Edition's default superuser is 'dbadmin' with no password unless one was configured.")
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Vertica password. Leave unset for a Community Edition instance with no password configured.", json_schema_extra={"ui:widget": "env_var"})
    autocommit: bool = Field(default=True, description="Auto-commit each statement. vertica-python itself defaults this to False; True here so execute_query's DDL/DML 'just works' without a separate commit call.")
    connection_timeout_seconds: Optional[int] = Field(default=None, description="Socket connection timeout in seconds.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Vertica Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        host = dg.EnvVar(self.host_env_var).get_value() if self.host_env_var else self.host
        resource = VerticaResource(
            host=host,
            port=self.port,
            database=self.database,
            user=self.user,
            password=dg.EnvVar(self.password_env_var).get_value() if self.password_env_var else None,
            autocommit=self.autocommit,
            connection_timeout_seconds=self.connection_timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})
