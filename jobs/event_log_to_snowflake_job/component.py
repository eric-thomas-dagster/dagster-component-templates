"""EventLogToSnowflakeJobComponent.

Op-shaped job that streams new Dagster event log entries into a
Snowflake table via `snowflake-connector-python` INSERT-batches.

Target table DDL (create once, manually):
    CREATE TABLE dagster_events (
      storage_id NUMBER,
      timestamp NUMBER,
      timestamp_ts TIMESTAMP_NTZ,
      run_id STRING,
      job_name STRING,
      event_type STRING,
      step_key STRING,
      asset_key STRING,
      message STRING
    );

Auth: username + password (from env) OR key-pair (private_key_env). Users
who need SSO / OAuth should extend this or use the sink asset alternative.
"""

import time
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


CURSOR_TAG = "event_log_to_snowflake/last_storage_id"

DEFAULT_EVENT_TYPES = [
    dg.DagsterEventType.PIPELINE_START,
    dg.DagsterEventType.PIPELINE_SUCCESS,
    dg.DagsterEventType.PIPELINE_FAILURE,
    dg.DagsterEventType.STEP_FAILURE,
    dg.DagsterEventType.ASSET_MATERIALIZATION,
    dg.DagsterEventType.ASSET_OBSERVATION,
    dg.DagsterEventType.ASSET_CHECK_EVALUATION,
]


def _row(rec) -> tuple:
    e = rec.event_log_entry
    de = e.dagster_event
    return (
        rec.storage_id,
        e.timestamp,
        time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(e.timestamp)),
        e.run_id,
        (getattr(de, "job_name", None) if de else None) or e.job_name,
        de.event_type_value if de else None,
        e.step_key,
        de.asset_key.to_user_string() if de and de.asset_key else None,
        e.message[:2000] if e.message else None,
    )



# BEGIN event log reader (inlined per component; keep copies identical, see tests/test_event_log_jobs.py)
def _new_events(context, job_name, cursor_tag, event_types, lookback_hours, limit):
    """What happened since this job's last good run, oldest first, and the tags that tell the next run where to go on.

    The place is the event's number. Dagster's own log on a laptop keeps one file per run, where that number means
    nothing and can't be searched by: there the place is a time."""
    import time

    import dagster as dg

    by_time = bool(getattr(context.instance.event_log_storage, "is_run_sharded", False))
    tag = cursor_tag.rsplit("/", 1)[0] + "/last_event_time" if by_time else cursor_tag
    place = None
    for run in context.instance.get_runs(filters=dg.RunsFilter(job_name=job_name, statuses=[dg.DagsterRunStatus.SUCCESS]), limit=5):
        if run.run_id != context.run_id and (run.tags or {}).get(tag):
            place = float(run.tags[tag]) if by_time else int(run.tags[tag])
            break
    if by_time or place is None:
        since = {"after_timestamp": place if place is not None else time.time() - lookback_hours * 3600.0}
    else:
        since = {"after_cursor": place}
    records = []
    for event_type in event_types:  # a failure stops the run: going on would skip events that were never sent
        records.extend(context.instance.get_event_records(
            dg.EventRecordsFilter(event_type=event_type, **since), limit=None if by_time else limit, ascending=True,
        ))
    where = (lambda r: r.event_log_entry.timestamp) if by_time else (lambda r: r.storage_id)
    records = sorted(records, key=where)[:limit]
    last = where(records[-1]) if records else place
    return records, ({tag: repr(last)} if last is not None else {})
# END event log reader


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


class EventLogToSnowflakeJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Op-shaped job that streams new Dagster event log entries into a
    Snowflake table via INSERT batches."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default="*/15 * * * *", description="Cron schedule; default every 15min.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    account: str = Field(description="Snowflake account identifier (e.g. abc12345.us-east-1).")
    user: str = Field(description="Snowflake username.")
    password_env: str = Field(default="SNOWFLAKE_PASSWORD", description="Env var with password.")
    warehouse: str = Field(description="Snowflake warehouse.")
    database: str = Field(description="Snowflake database.")
    snowflake_schema: str = Field(default="PUBLIC", description="Snowflake schema.")
    table: str = Field(default="DAGSTER_EVENTS", description="Target table name.")
    role: Optional[str] = Field(default=None, description="Optional role.")

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered SnowflakeResourceComponent (resources/snowflake_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "account/user/password_env/role fields -- lets one credential serve this component and other components "
            "without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )

    initial_lookback_hours: int = Field(default=24, ge=1, description="On first run, pull events from last N hours.")
    batch_limit: int = Field(default=5000, ge=1, description="Max events per tick.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Event Log To Snowflake Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        resource_key = self.resource_key

        @dg.op(name=f"{self.job_name}_op", required_resource_keys=({resource_key} if resource_key else None))
        def _export(context: dg.OpExecutionContext):
            import contextlib

            _snow_stack = contextlib.ExitStack()
            if resource_key:
                # Credentials/account/warehouse come from the registered dagster-snowflake
                # SnowflakeResource; its get_connection() context manager yields the connection.
                conn = _snow_stack.enter_context(getattr(context.resources, resource_key).get_connection())
            else:
                import os
                import snowflake.connector as sc

                password = os.environ.get(_self.password_env)
                if not password:
                    raise RuntimeError(f"Missing {_self.password_env} env var")

                conn_kwargs = dict(
                    account=_self.account, user=_self.user, password=password,
                    warehouse=_self.warehouse, database=_self.database, schema=_self.snowflake_schema,
                )
                if _self.role:
                    conn_kwargs["role"] = _self.role
                conn = sc.connect(**conn_kwargs)

            try:
                # Cursor from prior run.
                records, place = _new_events(context, _self.job_name, CURSOR_TAG, DEFAULT_EVENT_TYPES, _self.initial_lookback_hours, _self.batch_limit)

                if not records:
                    context.log.info("No new events since last run.")
                    if place:
                        context.instance.add_run_tags(context.run_id, place)
                    return {"inserted": 0, "last_storage_id": None}

                rows = [_row(r) for r in records]
                cur = conn.cursor()
                cur.executemany(
                    f"INSERT INTO {_self.table} "
                    "(storage_id, timestamp, timestamp_ts, run_id, job_name, event_type, step_key, asset_key, message) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    rows,
                )
                conn.commit()

                new_cursor = records[-1].storage_id
                context.instance.add_run_tags(context.run_id, place)
                context.log.info(f"Inserted {len(rows)} rows into {_self.database}.{_self.snowflake_schema}.{_self.table}")
                return {"inserted": len(rows), "last_storage_id": new_cursor}
            finally:
                conn.close()
                _snow_stack.close()

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _export()

        defs_kwargs: Dict[str, Any] = {"jobs": [_the_job]}
        if self.schedule:
            defs_kwargs["schedules"] = [dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule,
                job=_the_job,
                default_status=(
                    dg.DefaultScheduleStatus.STOPPED
                    if self.default_status.upper() == "STOPPED"
                    else dg.DefaultScheduleStatus.RUNNING
                ),
            )]
        return dg.Definitions(**defs_kwargs)
