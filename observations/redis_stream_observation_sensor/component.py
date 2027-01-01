"""Redis Streams Observation Sensor Component."""
from typing import Optional
import dagster as dg
import json
from dagster import AssetKey, AssetMaterialization, AssetObservation, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from pydantic import Field

class RedisStreamObservationSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    sensor_name: str = Field(description="Unique sensor name")
    asset_key: str = Field(description="Asset key of the ExternalRedisStreamAsset to observe")
    stream_name: str = Field(description="Redis stream name")
    host: str = Field(default="localhost", description="Redis host")
    port: int = Field(default=6379, description="Redis port")
    db: int = Field(default=0, description="Redis database index")
    password_env_var: Optional[str] = Field(default=None, description="Env var with Redis password", json_schema_extra={"ui:widget": "env_var"})
    consumer_group: Optional[str] = Field(
        default=None,
        description="Consumer group to watch: each observation also says how many entries it still has to read or confirm (consumer_lag). Needs Redis 7.",
    )
    check_interval_seconds: int = Field(default=60, description="Seconds between health checks")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Redis connection in this project. Its login is used instead of the "
            "connection settings here. A resource written in Python with .observe(source) -> "
            "{'data_version': ..., **metadata} also works, and is asked instead."
        ),
    )

    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), emit AssetMaterialization on the target "
            "asset key. External assets show healthy/green in the Dagster UI "
            "and downstream AutomationCondition.eager() fires naturally on "
            "parent updates. When False, emit AssetObservation — free of "
            "Dagster+ credit charges, but the target asset renders as "
            "observed-external (dashed border, gray) and downstream "
            "conditions that gate on ~any_deps_missing() (including "
            "eager()) will not fire. Both event types carry the same "
            "dagster/data_version tag."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Redis Stream Observation Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        resource_key = self.resource_key
        required_resource_keys = {resource_key} if resource_key else set()

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.check_interval_seconds,
            required_resource_keys=required_resource_keys,
            asset_selection=dg.AssetSelection.keys(
                dg.AssetKey.from_user_string(_self.asset_key)
            ),
        )
        def _redis_obs(context: SensorEvaluationContext, **_resources):
            _event_cls = AssetMaterialization if _self.emit_materialization else AssetObservation
            # ── Resource-backed path (v0.10.46) ─────────────────────────────
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and (connection is None or hasattr(connection, "observe")):
                _rk_client = getattr(context.resources, resource_key, None)
                if _rk_client is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    _rk_observed = dict(_rk_client.observe(_self.stream_name))
                except Exception as _rk_e:
                    context.log.error(f"resource '{resource_key}'.observe failed: {_rk_e}")
                    return SensorResult(skip_reason=f"resource observe failed: {_rk_e}")
                _rk_dv = str(_rk_observed.pop("data_version", ""))
                return SensorResult(asset_events=[_event_cls(
                    asset_key=AssetKey.from_user_string(_self.asset_key),
                    metadata=_rk_observed,
                    tags={DATA_VERSION_TAG: _rk_dv} if _rk_dv else None,
                )])
            # resource_key handled above with an early return; this is the inline-config path.
            try:
                import redis as redis_lib
            except ImportError:
                return SensorResult(skip_reason="redis not installed")

            import os
            password = os.environ.get(_self.password_env_var) if _self.password_env_var else None

            try:
                if connection is not None:
                    r = connection.get_client()
                else:
                    r = redis_lib.Redis(host=_self.host, port=_self.port, db=_self.db,
                                        password=password, decode_responses=True)
            except Exception as e:
                return SensorResult(skip_reason=f"Connect failed: {e}")

            try:
                stream_len = r.xlen(_self.stream_name)
                groups_info = r.xinfo_groups(_self.stream_name)
                groups_count = len(groups_info)
                total_pending = sum(g.get("pending", 0) for g in groups_info)
            except Exception as e:
                return SensorResult(skip_reason=f"XLEN/XINFO failed: {e}")

            metadata = {
                "stream_length": stream_len,
                "consumer_groups_count": groups_count,
                "total_pending_messages": total_pending,
                "stream_name": _self.stream_name,
                **_consumer_lag(groups_info, _self.consumer_group),
                "host": _address(r, connection, _self)[0],
            }
            return SensorResult(asset_events=[_event_cls(
                asset_key=AssetKey.from_user_string(_self.asset_key),
                metadata=metadata,
                tags={DATA_VERSION_TAG: json.dumps(metadata, sort_keys=True, default=str)},
            )])

        return dg.Definitions(sensors=[_redis_obs])


def _address(client, connection, own):
    """Where this client is connected to. A cluster client has no single pool: then the connection's own address."""
    pool = getattr(getattr(client, "connection_pool", None), "connection_kwargs", None) or {}
    source = connection if connection is not None else own
    return pool.get("host") or getattr(source, "host", ""), pool.get("port") or getattr(source, "port", 0)


def _consumer_lag(groups, name) -> dict:
    """Entries the group hasn't been given yet, plus those it was given and never confirmed."""
    if not name:
        return {}
    for g in groups:
        found = g.get("name")
        if (found.decode("utf-8", errors="replace") if isinstance(found, bytes) else found) == name:
            lag = g.get("lag")  # from Redis 7; empty when entries in the middle were deleted
            return {"consumer_group": name, **({} if lag is None else {"consumer_lag": lag + g.get("pending", 0)})}
    return {"consumer_group": f"{name} (not there)"}
