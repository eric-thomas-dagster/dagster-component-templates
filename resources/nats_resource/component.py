"""NATS Resource component: one NATS login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


# BEGIN nats connect (inlined per component; keep copies identical, see tests/test_table_write_options.py)
async def _connect_nats(options):
    """nats.connect, but giving up with the server's reason. By itself it goes on trying a wrong password for minutes."""
    import nats

    said = []

    async def note(error):
        said.append(str(error) or type(error).__name__)

    try:
        return await nats.connect(**{"max_reconnect_attempts": 2, "reconnect_time_wait": 1, "connect_timeout": 10, "error_cb": note, **options})
    except Exception as e:
        raise ConnectionError(f"Could not connect to NATS: {said[-1] if said else e}") from e
# END nats connect


class NATSResource(dg.ConfigurableResource):
    """NATS login."""

    servers: str
    credentials: str = ""
    jwt: str = ""
    nkey: str = ""
    username: str = ""
    password: str = ""
    token: str = ""

    def connect_options(self) -> dict:
        """What to pass to nats.connect()."""
        options: dict = {"servers": [s.strip() for s in self.servers.split(",") if s.strip()]}
        credentials = self.credentials
        if not credentials and self.jwt and self.nkey:
            credentials = (
                f"-----BEGIN NATS USER JWT-----\n{self.jwt}\n------END NATS USER JWT------\n\n"
                f"-----BEGIN USER NKEY SEED-----\n{self.nkey}\n------END USER NKEY SEED------\n"
            )
        if credentials.lstrip().startswith("-----BEGIN"):
            from nats.aio.client import RawCredentials

            options["user_credentials"] = RawCredentials(credentials)
        elif credentials:
            options["user_credentials"] = credentials
        elif self.nkey:
            options["nkeys_seed_str"] = self.nkey
        if self.username:
            options.update(user=self.username, password=self.password)
        if self.token:
            options["token"] = self.token
        return options

    async def connect(self, **kwargs):
        """A connected nats-py client."""
        return await _connect_nats({**self.connect_options(), **kwargs})


class NATSResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a NATS connection that other components use through `resource_key`."""

    resource_key: str = Field(default="nats_resource", description="Name of this connection. Other components choose it in their resource_key.")
    servers: str = Field(description="NATS server addresses, separated by commas, e.g. 'nats://localhost:4222'.")
    credentials_env_var: Optional[str] = Field(default=None, description="Environment variable holding the path of a NATS .creds file, or the text of one.", json_schema_extra={"ui:widget": "env_var"})
    jwt_env_var: Optional[str] = Field(default=None, description="Environment variable holding a NATS user JWT. Needs the NKey seed too.", json_schema_extra={"ui:widget": "env_var"})
    nkey_env_var: Optional[str] = Field(default=None, description="Environment variable holding a NATS NKey seed.", json_schema_extra={"ui:widget": "env_var"})
    username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the NATS username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the NATS password.", json_schema_extra={"ui:widget": "env_var"})
    token_env_var: Optional[str] = Field(default=None, description="Environment variable holding a NATS token.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="NATS Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.jwt_env_var and not self.nkey_env_var:
            raise ValueError("nats_resource: jwt_env_var needs nkey_env_var too.")
        resource = NATSResource(
            servers=self.servers,
            credentials=dg.EnvVar(self.credentials_env_var) if self.credentials_env_var else "",
            jwt=dg.EnvVar(self.jwt_env_var) if self.jwt_env_var else "",
            nkey=dg.EnvVar(self.nkey_env_var) if self.nkey_env_var else "",
            username=dg.EnvVar(self.username_env_var) if self.username_env_var else "",
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else "",
            token=dg.EnvVar(self.token_env_var) if self.token_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})
