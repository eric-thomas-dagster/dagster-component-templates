"""RunHistoryToWarehouseJobComponent.

Op-shaped job that MERGEs Dagster run history (id, status, timings,
job, tags) into a warehouse table. Complement to the event-log
exports — those are event-level, this is run-level (one row per run).

Target: Snowflake / BigQuery / Postgres, selected via `warehouse` field.
Idempotent upsert via MERGE-by-run_id so replaying is safe.
"""

import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


CURSOR_TAG = "run_history_to_warehouse/last_update_ts"


def _row(record) -> Dict[str, Any]:
    # `record` is a RunRecord (from get_run_records), not a bare DagsterRun --
    # start_time/end_time/create_timestamp only exist on RunRecord. DagsterRun
    # itself has no start_time/end_time/create_timestamp/mode attributes at all
    # (mode was removed from Dagster years ago); accessing them on a DagsterRun
    # directly raises AttributeError.
    run = record.dagster_run
    tags = run.tags or {}
    start = record.start_time
    end = record.end_time
    return {
        "run_id": run.run_id,
        "job_name": run.job_name,
        "status": run.status.value,
        "create_timestamp": record.create_timestamp.timestamp() if record.create_timestamp else None,
        "start_time": start,
        "end_time": end,
        "duration_seconds": (end - start) if (start is not None and end is not None) else None,
        "root_run_id": run.root_run_id,
        "parent_run_id": run.parent_run_id,
        "tags_json": json.dumps(tags, default=str)[:4000],
    }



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


class RunHistoryToWarehouseJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Op-shaped job that MERGEs new/updated Dagster runs into a
    warehouse table (Snowflake | BigQuery | Postgres).

    Target table DDL (create manually):
        CREATE TABLE dagster_run_history (
          run_id STRING PRIMARY KEY,
          job_name STRING,
          status STRING,
          create_timestamp NUMBER/FLOAT,
          start_time NUMBER/FLOAT,
          end_time NUMBER/FLOAT,
          duration_seconds NUMBER/FLOAT,
          root_run_id STRING,
          parent_run_id STRING,
          tags_json STRING
        );
    """

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default="*/15 * * * *", description="Cron schedule; default every 15min.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    warehouse: str = Field(description="Target warehouse type: snowflake | bigquery | postgres")

    # Snowflake fields (used when warehouse=snowflake)
    snowflake_account: Optional[str] = Field(default=None)
    snowflake_user: Optional[str] = Field(default=None)
    snowflake_password_env: str = Field(default="SNOWFLAKE_PASSWORD")
    snowflake_warehouse: Optional[str] = Field(default=None)
    snowflake_database: Optional[str] = Field(default=None)
    snowflake_schema: str = Field(default="PUBLIC")

    # BigQuery fields (used when warehouse=bigquery)
    bq_project: Optional[str] = Field(default=None)
    bq_dataset: Optional[str] = Field(default=None)

    # Postgres fields (used when warehouse=postgres)
    postgres_dsn_env: str = Field(default="POSTGRES_DSN", description="Env var with the Postgres DSN.")
    postgres_schema: str = Field(default="public")

    table: str = Field(default="dagster_run_history", description="Target table name (case sensitivity per warehouse).")
    initial_lookback_hours: int = Field(default=48, ge=1)
    batch_limit: int = Field(default=1000, ge=1)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Run History To Warehouse Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _export(context: dg.OpExecutionContext):
            # Cursor: last updated_after we swept from.
            last_ts = None
            try:
                prior = context.instance.get_run_records(
                    filters=dg.RunsFilter(job_name=_self.job_name, statuses=[dg.DagsterRunStatus.SUCCESS]),
                    limit=2,
                    order_by="create_timestamp",
                    ascending=False,
                )
                for rec in prior:
                    if rec.dagster_run.run_id == context.run_id:
                        continue
                    v = (rec.dagster_run.tags or {}).get(CURSOR_TAG)
                    if v:
                        last_ts = float(v)
                        break
            except Exception as _exc:
                context.log.warning(f"Could not read the previous cursor from run tags; falling back to the initial lookback window ({type(_exc).__name__}: {_exc})")

            since_ts = last_ts or (time.time() - _self.initial_lookback_hours * 3600.0)
            since_dt = datetime.fromtimestamp(since_ts, tz=timezone.utc)

            records = context.instance.get_run_records(
                filters=dg.RunsFilter(updated_after=since_dt),
                limit=_self.batch_limit,
            )
            if not records:
                context.log.info("No new/updated runs.")
                context.instance.add_run_tags(context.run_id, {CURSOR_TAG: str(time.time())})
                return {"merged": 0}

            rows = [_row(r) for r in records]
            merged = _merge_to_warehouse(_self, rows, context.log)

            context.instance.add_run_tags(context.run_id, {CURSOR_TAG: str(time.time())})
            context.log.info(f"MERGEd {merged} runs into {_self.warehouse} table {_self.table}")
            return {"merged": merged, "warehouse": _self.warehouse}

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


def _merge_to_warehouse(cfg, rows: List[Dict[str, Any]], log) -> int:
    """Route to the right MERGE path based on cfg.warehouse."""
    w = cfg.warehouse.lower()
    if w == "snowflake":
        return _merge_snowflake(cfg, rows)
    if w == "bigquery":
        return _merge_bigquery(cfg, rows)
    if w == "postgres":
        return _merge_postgres(cfg, rows)
    raise ValueError(f"Unknown warehouse: {cfg.warehouse!r}")


def _merge_snowflake(cfg, rows) -> int:
    import snowflake.connector as sc
    password = os.environ.get(cfg.snowflake_password_env)
    if not password:
        raise RuntimeError(f"Missing {cfg.snowflake_password_env}")
    conn = sc.connect(
        account=cfg.snowflake_account, user=cfg.snowflake_user, password=password,
        warehouse=cfg.snowflake_warehouse, database=cfg.snowflake_database, schema=cfg.snowflake_schema,
    )
    try:
        cur = conn.cursor()
        # Snowflake MERGE via temp table + INSERT/UPDATE
        cur.execute(f"CREATE TEMPORARY TABLE {cfg.table}_stg LIKE {cfg.table}")
        cur.executemany(
            f"INSERT INTO {cfg.table}_stg VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [tuple(r.values()) for r in rows],
        )
        cur.execute(f"""
            MERGE INTO {cfg.table} t USING {cfg.table}_stg s ON t.run_id = s.run_id
            WHEN MATCHED THEN UPDATE SET
                status=s.status, end_time=s.end_time, duration_seconds=s.duration_seconds, tags_json=s.tags_json
            WHEN NOT MATCHED THEN INSERT VALUES (s.run_id, s.job_name, s.status, s.create_timestamp,
                s.start_time, s.end_time, s.duration_seconds, s.root_run_id, s.parent_run_id, s.tags_json)
        """)
        conn.commit()
        return len(rows)
    finally:
        conn.close()


def _merge_bigquery(cfg, rows) -> int:
    from google.cloud import bigquery
    client = bigquery.Client(project=cfg.bq_project)
    table_ref = f"{cfg.bq_project}.{cfg.bq_dataset}.{cfg.table}"
    # BQ MERGE via streaming buffer isn't ideal; use a load job into a temp table then MERGE.
    # For simplicity here, use insert_rows_json + rely on downstream dedup (users can enforce
    # primary key on run_id via a view). Callers who need strict MERGE should use Snowflake/Postgres.
    errors = client.insert_rows_json(table_ref, rows)
    if errors:
        raise RuntimeError(f"BigQuery insert errors: {errors[:3]}")
    return len(rows)


def _merge_postgres(cfg, rows) -> int:
    import psycopg2
    dsn = os.environ.get(cfg.postgres_dsn_env)
    if not dsn:
        raise RuntimeError(f"Missing {cfg.postgres_dsn_env}")
    conn = psycopg2.connect(dsn)
    try:
        cur = conn.cursor()
        for r in rows:
            cur.execute(f"""
                INSERT INTO {cfg.postgres_schema}.{cfg.table}
                  (run_id, job_name, status, create_timestamp, start_time, end_time,
                   duration_seconds, root_run_id, parent_run_id, tags_json)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id) DO UPDATE SET
                  status = EXCLUDED.status,
                  end_time = EXCLUDED.end_time,
                  duration_seconds = EXCLUDED.duration_seconds,
                  tags_json = EXCLUDED.tags_json
            """, tuple(r.values()))
        conn.commit()
        return len(rows)
    finally:
        conn.close()
