"""MySQL Resource component."""
from typing import Optional

import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field


class MySQLResource(ConfigurableResource):
    host: str
    port: int = 3306
    database: str
    username: str
    password: str = ""
    ssl_disabled: bool = False

    @property
    def connection_string(self) -> str:
        """SQLAlchemy address, for components that write tables."""
        from urllib.parse import quote_plus

        return (
            f"mysql+mysqlconnector://{quote_plus(self.username)}:{quote_plus(self.password)}@{self.host}:{self.port}/{self.database}"
            + ("?ssl_disabled=true" if self.ssl_disabled else "")
        )

    def get_engine(self):
        """A SQLAlchemy engine."""
        from sqlalchemy import create_engine

        return create_engine(self.connection_string)

    def get_connection(self):
        """A mysql-connector-python connection. The driver is imported here, on first use, so a code
        location that declares this resource loads without mysql-connector-python installed."""
        try:
            import mysql.connector
        except ImportError as e:
            raise ImportError(
                "MySQLResourceComponent needs the 'mysql-connector-python' package: pip install mysql-connector-python"
            ) from e
        return mysql.connector.connect(
            host=self.host,
            port=self.port,
            database=self.database,
            user=self.username,
            password=self.password,
            ssl_disabled=self.ssl_disabled,
        )


class MySQLResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a MySQL resource for use by other components."""

    resource_key: str = Field(default="mysql_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    host: str = Field(description="MySQL host")
    port: int = Field(default=3306, description="MySQL port")
    database: str = Field(description="Database name")
    username: str = Field(description="Database username")
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the database password", json_schema_extra={"ui:widget": "env_var"})
    ssl_disabled: bool = Field(default=False, description="Disable TLS. Default False (TLS required); set True only for trusted local networks.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='My SQL Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        password = dg.EnvVar(self.password_env_var) if self.password_env_var else ""
        resource = MySQLResource(
            host=self.host,
            port=self.port,
            database=self.database,
            username=self.username,
            password=password,
            ssl_disabled=self.ssl_disabled,
        )
        return dg.Definitions(resources={self.resource_key: resource})
