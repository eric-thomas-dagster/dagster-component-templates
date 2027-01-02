"""CacheInvalidationJobComponent.

Flush keys from a Redis (or compatible) cache as a job — pattern-based or full FLUSHDB.
"""

import os
from typing import Optional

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


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


class CacheInvalidationJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Flush keys from a Redis (or compatible) cache as a job — pattern-based or full FLUSHDB."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    redis_url_env: str = Field(default="REDIS_URL", description="Env var with the Redis address, redis://[user:pass@]host:port[/db]. Not used with resource_key.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Key of a Redis connection in this project (RedisResourceComponent, resources/redis_resource), used instead of redis_url_env.",
        json_schema_extra={"x-dagster-resource-type": ["RedisResource"], "ui:widget": "resource-picker"},
    )
    pattern: Optional[str] = Field(default=None, description="Key glob pattern (e.g. 'session:*'). If None, FLUSHDB.")
    db: Optional[int] = Field(default=None, description="Redis database number to clear. Unset: the one in the address or connection.")
    batch_size: int = Field(default=500)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Cache Invalidation Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        @dg.op(name=f"{self.job_name}_op", required_resource_keys={self.resource_key} if self.resource_key else set())
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            if self.resource_key:
                client = getattr(context.resources, self.resource_key).get_client()
            else:
                import redis

                client = redis.from_url(_require_env(self.redis_url_env))
            # Not from_url(db=...): a number in the address would win, and the wrong database would be cleared.
            pool = getattr(client, "connection_pool", None)  # a cluster has none, and only database 0
            settings = pool.connection_kwargs if pool is not None else {}
            if self.db is not None:
                if pool is None and self.db:
                    raise ValueError(f"A Redis Cluster has only database 0, not {self.db}.")
                settings["db"] = self.db
            if self.pattern:
                deleted = 0
                batch = []
                for key in client.scan_iter(match=self.pattern, count=self.batch_size):
                    batch.append(key)
                    if len(batch) >= self.batch_size:
                        deleted += client.delete(*batch)
                        batch = []
                if batch:
                    deleted += client.delete(*batch)
                context.log.info(f"deleted {deleted} keys matching {self.pattern}")
                context.add_output_metadata({"keys_deleted": deleted})
            else:
                count = client.dbsize()
                client.flushdb()
                context.log.info(f"flushed db {settings.get('db') or 0}: {count} keys")
                context.add_output_metadata({"keys_deleted": count})

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _the_op()

        defs_kwargs = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule, job=_the_job,
                default_status=dg.DefaultScheduleStatus.STOPPED if self.default_status.upper() == "STOPPED" else dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)
