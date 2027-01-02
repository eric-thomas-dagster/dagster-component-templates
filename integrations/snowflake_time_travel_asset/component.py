"""SnowflakeTimeTravelAssetComponent — query an existing Snowflake table
as-of a past point in time (Time Travel).

Snowflake's Time Travel lets you SELECT against a table at:

  - an `OFFSET` (seconds back from now: `AT(OFFSET => -3600)` = 1 hour ago)
  - a `TIMESTAMP` (specific moment: `AT(TIMESTAMP => '2025-05-19 10:00:00')`)
  - `BEFORE STATEMENT => '<query_id>'` (just before a specific DML statement)

This component runs ONE of those three forms against a target table and
materializes the result as a Dagster asset. Useful for:

  - Auditing what a table looked like before an incident (point-in-time
    snapshot as a first-class Dagster asset, queryable downstream)
  - Reproducing pipeline output from a specific historical state
  - Catalog-side rollback story for analytics: "yesterday's marketing
    rollup, recomputed from yesterday's RAW.ORDERS"

The asset value is a pandas DataFrame.

Reference:
  https://docs.snowflake.com/en/user-guide/data-time-travel
"""
from typing import Annotated, Any, Dict, List, Optional, Union

import dagster as dg
from dagster import (
    AssetExecutionContext, Component, ComponentLoadContext, Definitions,
    MetadataValue, Model, Resolvable, asset,
)
from pydantic import BeforeValidator, Field



# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization

def _str_list_item(v):
    """A column/group name can be a numeric-looking YAML scalar (e.g. a column
    literally named 2024). Dagster's Resolver builds its own validation model
    straight from the field's type annotation and checks the raw YAML/templated
    value against THAT first -- a plain List[str] annotation would reject a bare
    int right there, before this class's own model_validator ever runs (same
    root cause documented on soda_check's `variables` field). Attaching the
    str-ification to the annotation itself (BeforeValidator), instead of a
    class-level model_validator, makes it run as part of that first pass too.
    """
    if isinstance(v, list):
        return [str(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else x for x in v]
    return v


_StrList = Annotated[List[str], BeforeValidator(_str_list_item)]



class SnowflakeTimeTravelAssetComponent(Component, Model, Resolvable):
    """Query a Snowflake table AT a past point in time (Time Travel) and materialize the result as a Dagster asset."""

    asset_name: str = Field(description="Output Dagster asset name")

    # ── Connection ──
    account: str = Field(description="Snowflake account, e.g. xy12345-abc.")
    user: str = Field(description="Snowflake user (NAME for keypair, LOGIN_NAME for password/SSO/PAT).")
    warehouse: Optional[str] = Field(default=None)
    database: str = Field(description="Database containing the source table.")
    schema_name: str = Field(description="Schema containing the source table.")
    role: Optional[str] = Field(default=None)

    # ── Auth ──
    password: Optional[str] = Field(default=None)
    authenticator: Optional[str] = Field(default=None,
        description="Snowflake authenticator: 'SNOWFLAKE_JWT', 'externalbrowser', 'PROGRAMMATIC_ACCESS_TOKEN', 'oauth'.")
    private_key_file: Optional[str] = Field(default=None)
    private_key_file_pwd: Optional[str] = Field(default=None)
    token: Optional[str] = Field(default=None)

    # ── Time travel target ──
    source_table: str = Field(description="Table to time-travel against (unqualified; resolved against database.schema_name).")
    columns: Optional[_StrList] = Field(default=None,
        description="Columns to SELECT (defaults to *). E.g. ['ID', 'NAME', 'AMOUNT'].")
    where_clause: Optional[str] = Field(default=None,
        description="Optional WHERE predicate (without the WHERE keyword). E.g. 'AMOUNT > 100'.")
    row_limit: Optional[int] = Field(default=None,
        description="Optional LIMIT N on the result.")

    # Pick exactly ONE of these three time-travel modes:
    time_travel_offset_seconds: Optional[int] = Field(default=None,
        description="Seconds back from now (NEGATIVE int, e.g. -3600 = 1 hour ago). Maps to `AT(OFFSET => <n>)`.")
    time_travel_timestamp: Optional[str] = Field(default=None,
        description="Specific timestamp to time-travel to, e.g. '2025-05-19 10:00:00'. Maps to `AT(TIMESTAMP => '...'::TIMESTAMP)`.")
    time_travel_statement_id: Optional[str] = Field(default=None,
        description="Query ID to time-travel BEFORE. Maps to `BEFORE(STATEMENT => '<query_id>')`.")

    # ── Asset metadata ──
    group_name: Optional[str] = Field(default=None)
    description: Optional[str] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)

    # ── Retry policy ──
    retry_policy_max_retries: Optional[int] = Field(default=None,
        description="Max retries on query failure.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered SnowflakeResourceComponent (resources/snowflake_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "account/user/password/authenticator/private_key_file/token fields -- lets one credential serve this component "
            "and other components without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'), csv=(), tags=('asset_tags',))

    def _connect(self):
        import snowflake.connector
        ck = dict(account=self.account, user=self.user,
                  database=self.database, schema=self.schema_name)
        if self.warehouse: ck["warehouse"] = self.warehouse
        if self.role:      ck["role"] = self.role
        if self.authenticator:
            ck["authenticator"] = self.authenticator
            if self.private_key_file:
                ck["private_key_file"] = self.private_key_file
                if self.private_key_file_pwd:
                    ck["private_key_file_pwd"] = self.private_key_file_pwd
            elif self.token:
                ck["token"] = self.token
        elif self.password:
            ck["password"] = self.password
        else:
            raise ValueError(f"{type(self).__name__}: must set password OR authenticator+key/token.")
        return snowflake.connector.connect(**ck)

    def _build_sql(self) -> str:
        # Validate exactly-one time-travel mode set.
        modes = [
            self.time_travel_offset_seconds is not None,
            self.time_travel_timestamp is not None,
            self.time_travel_statement_id is not None,
        ]
        if sum(1 for m in modes if m) != 1:
            raise ValueError(
                "Set exactly one of: time_travel_offset_seconds, "
                "time_travel_timestamp, time_travel_statement_id."
            )
        if self.time_travel_offset_seconds is not None:
            tt_clause = f"AT(OFFSET => {self.time_travel_offset_seconds})"
        elif self.time_travel_timestamp is not None:
            tt_clause = f"AT(TIMESTAMP => '{self.time_travel_timestamp}'::TIMESTAMP)"
        else:
            tt_clause = f"BEFORE(STATEMENT => '{self.time_travel_statement_id}')"
        cols = ", ".join(self.columns) if self.columns else "*"
        sql = f"SELECT {cols} FROM {self.database}.{self.schema_name}.{self.source_table} {tt_clause}"
        if self.where_clause:
            sql += f" WHERE {self.where_clause}"
        if self.row_limit:
            sql += f" LIMIT {self.row_limit}"
        return sql

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Snowflake Time Travel Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )
        kinds = list(self.kinds or []) or ["snowflake", "time_travel"]
        tags = dict(self.asset_tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""
        resource_key = self.resource_key

        @asset(
            retry_policy=_retry_policy,
            required_resource_keys=({resource_key} if resource_key else None),
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or self.get_description(),
            owners=self.owners or [],
            tags=tags,
            group_name=self.group_name,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            kinds=set(kinds),
        )
        def _tt_asset(context: AssetExecutionContext):
            import contextlib

            import pandas as pd
            sql = self._build_sql()
            context.log.info(f"Time-travel SELECT:\n{sql}")
            _snow_stack = contextlib.ExitStack()
            if resource_key:
                # Credentials/account/warehouse come from the registered dagster-snowflake
                # SnowflakeResource; its get_connection() context manager yields the connection.
                conn = _snow_stack.enter_context(getattr(context.resources, resource_key).get_connection())
            else:
                conn = self._connect()
            df: Any = None
            try:
                df = pd.read_sql(sql, conn)
            finally:
                conn.close()
                _snow_stack.close()
            row_count = len(df) if df is not None else 0
            return dg.MaterializeResult(
                value=df,
                metadata={
                    "snowflake/sql": MetadataValue.md(f"```sql\n{sql}\n```"),
                    "snowflake/source_table": MetadataValue.text(
                        f"{self.database}.{self.schema_name}.{self.source_table}"
                    ),
                    "snowflake/row_count": MetadataValue.int(row_count),
                    "snowflake/preview": MetadataValue.md(
                        (df.head(10).to_markdown(index=False) if row_count else "(no rows)")
                    ) if df is not None else MetadataValue.text("(query returned no result)"),
                },
            )

        return Definitions(assets=[_tt_asset])

    @classmethod
    def get_description(cls) -> str:
        return "Query a Snowflake table AT a past point in time (Time Travel) and materialize the result as a Dagster asset."
