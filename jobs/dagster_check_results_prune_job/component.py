"""DagsterCheckResultsPruneJobComponent.

Op-shaped job that prunes old AssetCheckResult history from the event
log. Similar spirit to `dagster_asset_materialization_prune_job` but
targets asset check evaluations.

Two modes:
  - `asset_keys=[...]` — prune check results for specific assets
  - `asset_keys=[]` — prune check results across ALL assets

Only results older than `max_age_days` go, and the newest result of every
check always stays. Defaults to dry_run=True.
"""

from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field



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


def prune_check_results(instance, asset_keys, max_age_days, limit, dry_run) -> Dict[str, int]:
    """Delete old results, oldest first, and say how many per asset. The newest result of every check is always kept, so
    no check goes back to "never ran". Dagster has no call for this, so it is done in the instance's own database."""
    import datetime

    import sqlalchemy as db
    from dagster._core.storage.event_log.schema import AssetCheckExecutionsTable as Results
    from dagster._core.storage.event_log.schema import SqlEventLogStorageTable as Events
    from dagster._core.storage.event_log.sql_event_log import SqlEventLogStorage

    storage = instance.event_log_storage
    if not isinstance(storage, SqlEventLogStorage):
        raise dg.Failure(
            "This Dagster instance doesn't keep its history in a database this job can reach (Dagster+ keeps its own), "
            "so old check results can't be deleted here."
        )
    before = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) - datetime.timedelta(days=max_age_days)
    newest = db.select(db.func.max(Results.c.id)).group_by(Results.c.asset_key, Results.c.check_name, Results.c.partition)
    old = (
        db.select(Results.c.id, Results.c.asset_key, Results.c.evaluation_event_storage_id)
        .where(Results.c.create_timestamp < before, Results.c.id.not_in(newest))
        .order_by(Results.c.id)
        .limit(limit)
    )
    if asset_keys:
        old = old.where(Results.c.asset_key.in_([dg.AssetKey.from_user_string(k).to_string() for k in asset_keys]))
    found: Dict[str, int] = {}
    with storage.index_connection() as conn:
        rows = conn.execute(old).fetchall()
        for _, key, _event in rows:
            name = dg.AssetKey.from_db_string(key).to_user_string()
            found[name] = found.get(name, 0) + 1
        if not dry_run:
            for i in range(0, len(rows), 500):
                part = rows[i : i + 500]
                conn.execute(Results.delete().where(Results.c.id.in_([r[0] for r in part])))
                events = [r[2] for r in part if r[2] is not None]
                if events:
                    conn.execute(Events.delete().where(Events.c.id.in_(events)))
    return found


class DagsterCheckResultsPruneJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Op-shaped job that deletes old asset-check evaluation events."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default="0 5 * * 0", description="Cron schedule; default weekly Sunday at 5am.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    asset_keys: List[str] = Field(
        default_factory=list,
        description=(
            "Asset keys whose check results to prune. Each is a user-string like "
            "`analytics/orders`. Leave empty to prune check results for ALL assets."
        ),
    )
    max_age_days: int = Field(
        default=30,
        ge=1,
        description="Delete check results older than this many days.",
    )
    max_deletes_per_run: int = Field(
        default=5000,
        ge=1,
        description="Hard cap on events deleted per tick.",
    )
    dry_run: bool = Field(
        default=True,
        description="If True (default), log what WOULD be deleted without deleting.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dagster Check Results Prune Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _prune(context: dg.OpExecutionContext):
            per_asset = prune_check_results(
                context.instance, _self.asset_keys, _self.max_age_days, _self.max_deletes_per_run, _self.dry_run
            )
            total = sum(per_asset.values())
            context.log.info(
                f"{'Would delete' if _self.dry_run else 'Deleted'} {total} check results older than {_self.max_age_days} days"
            )
            return {
                "dry_run": _self.dry_run,
                "max_age_days": _self.max_age_days,
                "total_deleted": 0 if _self.dry_run else total,
                "total_found": total,
                "per_asset": per_asset,
            }

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _prune()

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
