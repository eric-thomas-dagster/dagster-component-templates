"""EventLogToS3JobComponent.

Op-shaped job that reads new Dagster event log entries (since last
successful run) and writes them to S3 as gzipped JSONL batches keyed
by date/hour. Useful for cheap event archival, cold-storage compliance,
or downstream ingestion into a data lake.

Cursor is a storage_id, stored as a run tag between invocations. First
run pulls up to `initial_lookback_hours` of history; subsequent runs
pull only new events.
"""

import gzip
import io
import json
import time
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


CURSOR_TAG = "event_log_to_s3/last_storage_id"

# Event types to export. Restrict to the ones with real analytical value —
# skipping fine-grained step-lifecycle events keeps volume + noise down.
DEFAULT_EVENT_TYPES = [
    dg.DagsterEventType.PIPELINE_START,
    dg.DagsterEventType.PIPELINE_SUCCESS,
    dg.DagsterEventType.PIPELINE_FAILURE,
    dg.DagsterEventType.STEP_FAILURE,
    dg.DagsterEventType.ASSET_MATERIALIZATION,
    dg.DagsterEventType.ASSET_OBSERVATION,
    dg.DagsterEventType.ASSET_CHECK_EVALUATION,
]


def _serialize_event(rec) -> Dict[str, Any]:
    e = rec.event_log_entry
    de = e.dagster_event
    return {
        "storage_id": rec.storage_id,
        "timestamp": e.timestamp,
        "run_id": e.run_id,
        "job_name": (getattr(de, "job_name", None) if de else None) or e.job_name,
        "event_type": de.event_type_value if de else None,
        "step_key": e.step_key,
        "asset_key": de.asset_key.to_user_string() if de and de.asset_key else None,
        "message": e.message[:2000] if e.message else None,
    }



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


class EventLogToS3JobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Op-shaped job that streams new Dagster event log entries to S3
    as gzipped JSONL batches."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default="*/15 * * * *", description="Cron schedule; default every 15min.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    bucket: str = Field(description="S3 bucket name.")
    key_prefix: str = Field(default="dagster-events/", description="Object key prefix; date/hour partition appended.")
    aws_region: Optional[str] = Field(default=None, description="Optional AWS region (falls back to boto3 default chain).")
    initial_lookback_hours: int = Field(default=24, ge=1, description="On first run, pull events from last N hours.")
    batch_limit: int = Field(default=5000, ge=1, description="Max events per tick.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Event Log To S3 Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _export(context: dg.OpExecutionContext):
            import boto3
            s3 = boto3.client("s3", region_name=_self.aws_region) if _self.aws_region else boto3.client("s3")

            records, place = _new_events(context, _self.job_name, CURSOR_TAG, DEFAULT_EVENT_TYPES, _self.initial_lookback_hours, _self.batch_limit)

            if not records:
                context.log.info("No new events since last run.")
                if place:
                    context.instance.add_run_tags(context.run_id, place)
                return {"uploaded": 0, "last_storage_id": None}

            # Batch by hour bucket for partitioned S3 layout.
            batches: Dict[str, List[dict]] = {}
            for rec in records:
                d = _serialize_event(rec)
                ts = time.gmtime(d["timestamp"])
                hour_key = time.strftime("%Y-%m-%d/%H", ts)
                batches.setdefault(hour_key, []).append(d)

            uploaded = 0
            for hour_key, events in batches.items():
                buf = io.BytesIO()
                with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
                    for e in events:
                        gz.write((json.dumps(e) + "\n").encode("utf-8"))
                buf.seek(0)
                key = f"{_self.key_prefix.rstrip('/')}/{hour_key}/events-{int(time.time())}-{context.run_id[:8]}.jsonl.gz"
                s3.put_object(Bucket=_self.bucket, Key=key, Body=buf.getvalue(), ContentType="application/gzip")
                uploaded += len(events)
                context.log.info(f"s3://{_self.bucket}/{key} — {len(events)} events")

            new_cursor = records[-1].storage_id
            context.instance.add_run_tags(context.run_id, place)
            return {
                "uploaded": uploaded,
                "batches": len(batches),
                "last_storage_id": new_cursor,
            }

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
