"""ClickhousePolarsIOManagerComponent.

Polars variant of clickhouse_io_manager. Same backend (ClickHouse) but with the Polars query engine — much faster on wide rows. Wraps the official `dagster-clickhouse-polars` package.
"""
from typing import Dict, List, Optional

import dagster as dg
from pydantic import Field


class ClickhousePolarsIOManagerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Wrap dagster-clickhouse-polars's ClickhousePolarsIOManager so polars.DataFrame assets persist to ClickHouse."""

    resource_key: str = Field(default="io_manager", description="Dagster resource key.")
    host: str = Field(description="ClickHouse host.")
    port: int = Field(default=9440, description="ClickHouse's native port: 9440 with encryption (ClickHouse Cloud), 9000 without. Not the web port (8443 / 8123).")
    username_env_var: str = Field(default="CLICKHOUSE_USER", description="Env var with username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: str = Field(default="CLICKHOUSE_PASSWORD", description="Env var with password.", json_schema_extra={"ui:widget": "env_var"})
    database: str = Field(default="default", description="ClickHouse database.")
    secure: bool = Field(default=True, description="Encrypt the connection. Turn it off for port 9000.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Clickhouse Polars IO Manager', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster_clickhouse_polars import ClickhousePolarsIOManager
        io_manager = ClickhousePolarsIOManager(
            host=self.host,
            port=self.port,
            user=dg.EnvVar(self.username_env_var),
            password=dg.EnvVar(self.password_env_var),
            database=self.database,
            secure=self.secure,
        )
        return dg.Definitions(resources={self.resource_key: io_manager})

