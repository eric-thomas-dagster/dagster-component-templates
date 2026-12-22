"""Resource Gate Resource component.

Named counters (N units of a quantitative resource: "at most 10 DB connections across these jobs")
and named shared/exclusive locks (a control resource: many readers or one writer), held for the
duration of a step and kept in a small SQL table so every step that checks them sees the same
state -- one process (SQLite file) or several hosts (Postgres / MySQL / any SQLAlchemy URL).

Dagster's own pools give one slot per step in one pool. This is for what they don't do: several
units per step, several resources per step, and shared vs exclusive holds (the Control-M
quantitative and control resources). Steps take it through an opt-in `resource_gate` field
(shell_command_asset, sql_asset) or by calling `acquire()` themselves:

    with context.resources.resource_gate.acquire(
        holder=f"{context.run_id}:{context.op_execution_context.step_key}",
        counters={"db_connections": 3},
        locks={"gl_ledger": "shared"},
        timeout_seconds=3600,
    ):
        ...

A hold is renewed by a background thread every lease_seconds / 3 while the step runs and expires
lease_seconds after the last renewal, so a crashed process frees its units without manual cleanup.
"""
import contextlib
import os
import threading
import time
import uuid
from typing import Dict, Optional

import dagster as dg
from pydantic import Field, field_validator

_LOCK_MODES = ("shared", "exclusive")
_ENGINES: Dict[tuple, tuple] = {}  # (url, table_prefix) -> (engine, holds table, mutex table)


class ResourceGateTimeout(Exception):
    """Raised when acquire() could not get every requested unit / lock within timeout_seconds."""


class ResourceGateResource(dg.ConfigurableResource):
    """Counters and shared/exclusive locks in a SQL table; see the module docstring."""

    database_url: Optional[str] = None
    database_url_env_var: Optional[str] = None
    counters: Dict[str, int] = {}
    lease_seconds: int = 300
    poll_interval_seconds: float = 5.0
    table_prefix: str = "dagster_resource_gate"

    # -- connection ---------------------------------------------------------------------------
    def _url(self) -> str:
        if self.database_url_env_var:
            url = os.environ.get(self.database_url_env_var)
            if not url:
                raise ValueError(f"resource_gate: env var {self.database_url_env_var!r} (database_url_env_var) is not set.")
            return url
        if self.database_url:
            return self.database_url
        home = os.environ.get("DAGSTER_HOME") or os.getcwd()
        return "sqlite:///" + os.path.join(home, "resource_gate.db").replace("\\", "/")

    def _tables(self):
        url = self._url()
        cached = _ENGINES.get((url, self.table_prefix))
        if cached is not None:
            return cached
        try:
            import sqlalchemy as sa
        except ImportError as e:  # pragma: no cover
            raise ImportError("resource_gate needs SQLAlchemy: pip install sqlalchemy") from e
        kwargs = {}
        if url.startswith("sqlite"):
            # Autocommit at the driver; the gate issues BEGIN IMMEDIATE itself so a grant is one
            # serialized write transaction (SQLite's default deferred BEGIN would let two
            # processes read the same free units).
            kwargs["connect_args"] = {"check_same_thread": False, "timeout": 30, "isolation_level": None}
        engine = sa.create_engine(url, future=True, **kwargs)
        md = sa.MetaData()
        holds = sa.Table(
            f"{self.table_prefix}_holds", md,
            sa.Column("hold_id", sa.String(64), nullable=False),
            sa.Column("resource_name", sa.String(255), nullable=False),
            sa.Column("kind", sa.String(16), nullable=False),  # counter | shared | exclusive
            sa.Column("units", sa.Integer, nullable=False),
            sa.Column("holder", sa.String(512), nullable=False),
            sa.Column("acquired_at", sa.Float, nullable=False),
            sa.Column("expires_at", sa.Float, nullable=False),
        )
        mutex = sa.Table(f"{self.table_prefix}_mutex", md, sa.Column("id", sa.Integer, primary_key=True))
        for attempt in range(5):
            try:
                md.create_all(engine)  # checkfirst: a no-op once the tables exist
                break
            except Exception:  # another process created them between the check and the CREATE
                if attempt == 4:
                    raise
                time.sleep(0.1 * (attempt + 1))
        with engine.begin() as conn:
            if conn.execute(sa.select(mutex.c.id).where(mutex.c.id == 1)).first() is None:
                try:
                    conn.execute(mutex.insert().values(id=1))
                except Exception:
                    pass  # another process inserted it first
        _ENGINES[(url, self.table_prefix)] = (engine, holds, mutex)
        return engine, holds, mutex

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        """Close the pooled connections of this gate's engine at the end of the run (Dagster calls
        this even when a step failed), so a SQLite file or a Postgres/MySQL server isn't left
        holding idle connections. The engine stays cached and usable -- SQLAlchemy reopens on the
        next checkout -- so another resource instance sharing it in this process is unaffected.
        A no-op if the gate was never used; a cleanup error is logged as a warning, never raised."""
        try:
            cached = _ENGINES.get((self._url(), self.table_prefix))
        except Exception:  # e.g. database_url_env_var unset: nothing was ever opened
            return
        if cached is None:
            return
        try:
            cached[0].dispose()
        except Exception as e:
            log = getattr(context, "log", None)
            if log is not None:
                log.warning(f"resource_gate: engine dispose() failed during teardown: {e}")

    @contextlib.contextmanager
    def _serialized(self):
        """One transaction that no other gate transaction runs alongside."""
        import sqlalchemy as sa

        engine, _, mutex = self._tables()
        with engine.connect() as conn:
            if engine.dialect.name == "sqlite":
                conn.exec_driver_sql("BEGIN IMMEDIATE")
                try:
                    yield conn
                    conn.exec_driver_sql("COMMIT")
                except BaseException:
                    conn.exec_driver_sql("ROLLBACK")
                    raise
            else:
                with conn.begin():
                    conn.execute(sa.select(mutex.c.id).where(mutex.c.id == 1).with_for_update())
                    yield conn

    # -- the gate -----------------------------------------------------------------------------
    def _validate(self, counters, locks):
        for name, units in counters.items():
            if name not in self.counters:
                raise ValueError(f"resource_gate: counter {name!r} is not declared (declared: {sorted(self.counters)}).")
            if int(units) < 1:
                raise ValueError(f"resource_gate: counter {name!r} units must be >= 1, got {units!r}.")
            if int(units) > int(self.counters[name]):
                raise ValueError(
                    f"resource_gate: counter {name!r} asks for {units} units but its capacity is {self.counters[name]}; it could never be granted."
                )
        for name, mode in locks.items():
            if mode not in _LOCK_MODES:
                raise ValueError(f"resource_gate: lock {name!r} mode must be 'shared' or 'exclusive', got {mode!r}.")

    def try_acquire(self, holder: str, counters: Optional[Dict[str, int]] = None, locks: Optional[Dict[str, str]] = None):
        """One attempt: the hold id when everything was granted, else (None, reason)."""
        import sqlalchemy as sa

        counters = {str(k): int(v) for k, v in (counters or {}).items()}
        locks = {str(k): str(v) for k, v in (locks or {}).items()}
        self._validate(counters, locks)
        now = time.time()
        holds = self._tables()[1]
        with self._serialized() as conn:
            conn.execute(holds.delete().where(holds.c.expires_at < now))
            rows = conn.execute(sa.select(holds.c.resource_name, holds.c.kind, holds.c.units)).all()
            used: Dict[str, int] = {}
            lock_kinds: Dict[str, set] = {}
            for name, kind, units in rows:
                if kind == "counter":
                    used[name] = used.get(name, 0) + int(units)
                else:
                    lock_kinds.setdefault(name, set()).add(kind)
            for name, units in counters.items():
                if used.get(name, 0) + units > int(self.counters[name]):
                    return None, f"counter {name!r}: {used.get(name, 0)}/{self.counters[name]} in use, {units} asked"
            for name, mode in locks.items():
                held = lock_kinds.get(name, set())
                if mode == "exclusive" and held:
                    return None, f"lock {name!r} is held ({', '.join(sorted(held))})"
                if mode == "shared" and "exclusive" in held:
                    return None, f"lock {name!r} is held exclusive"
            hold_id = uuid.uuid4().hex
            expires = now + self.lease_seconds
            values = [
                dict(hold_id=hold_id, resource_name=n, kind="counter", units=u, holder=holder, acquired_at=now, expires_at=expires)
                for n, u in counters.items()
            ] + [
                dict(hold_id=hold_id, resource_name=n, kind=m, units=1, holder=holder, acquired_at=now, expires_at=expires)
                for n, m in locks.items()
            ]
            if values:
                conn.execute(holds.insert(), values)
            return hold_id, None

    def release(self, hold_id: str) -> None:
        holds = self._tables()[1]
        with self._serialized() as conn:
            conn.execute(holds.delete().where(holds.c.hold_id == hold_id))

    def renew(self, hold_id: str) -> None:
        holds = self._tables()[1]
        with self._serialized() as conn:
            conn.execute(holds.update().where(holds.c.hold_id == hold_id).values(expires_at=time.time() + self.lease_seconds))

    def usage(self) -> Dict[str, dict]:
        """{name: {"kind": ..., "units": n, "holders": [...]}} of the live holds."""
        import sqlalchemy as sa

        now = time.time()
        out: Dict[str, dict] = {}
        engine, holds, _ = self._tables()
        with engine.connect() as conn:
            for name, kind, units, holder in conn.execute(
                sa.select(holds.c.resource_name, holds.c.kind, holds.c.units, holds.c.holder).where(holds.c.expires_at >= now)
            ):
                entry = out.setdefault(name, {"kind": "counter" if kind == "counter" else "lock", "units": 0, "holders": []})
                entry["units"] += int(units)
                entry["holders"].append(f"{holder} ({kind})")
        for name, cap in self.counters.items():
            out.setdefault(name, {"kind": "counter", "units": 0, "holders": []})["capacity"] = int(cap)
        return out

    @contextlib.contextmanager
    def acquire(
        self,
        holder: str,
        counters: Optional[Dict[str, int]] = None,
        locks: Optional[Dict[str, str]] = None,
        timeout_seconds: Optional[float] = None,
        log=None,
    ):
        """Wait until every counter unit and lock is free, hold them for the `with` block, release.
        timeout_seconds None waits forever; past it ResourceGateTimeout is raised."""
        deadline = None if timeout_seconds is None else time.monotonic() + float(timeout_seconds)
        last_reason = None
        while True:
            hold_id, reason = self.try_acquire(holder, counters, locks)
            if hold_id:
                break
            if reason != last_reason and log is not None:
                log.info(f"resource_gate: waiting -- {reason}")
            last_reason = reason
            if deadline is not None and time.monotonic() >= deadline:
                raise ResourceGateTimeout(f"resource_gate: not granted within {timeout_seconds}s -- {reason}")
            time.sleep(self.poll_interval_seconds)
        if log is not None:
            log.info(f"resource_gate: granted counters={counters or {}} locks={locks or {}} (hold {hold_id})")
        stop = threading.Event()

        def _heartbeat():
            while not stop.wait(max(self.lease_seconds / 3.0, 0.05)):
                try:
                    self.renew(hold_id)
                except Exception:  # keep trying; the lease covers a missed beat
                    pass

        beat = threading.Thread(target=_heartbeat, name="resource-gate-heartbeat", daemon=True)
        beat.start()
        try:
            yield hold_id
        finally:
            stop.set()
            beat.join(timeout=5)
            self.release(hold_id)
            if log is not None:
                log.info(f"resource_gate: released hold {hold_id}")


class ResourceGateResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a resource gate: named counters (N units each) and named shared/exclusive locks
    that steps hold while they run.

    ```yaml
    type: dagster_community_components.ResourceGateResourceComponent
    attributes:
      resource_key: resource_gate
      database_url_env_var: RESOURCE_GATE_DATABASE_URL   # postgresql://... ; unset -> SQLite under $DAGSTER_HOME
      counters:
        db_connections: 10
        tape_drives: 2
    ```

    Then on a step (shell_command_asset / sql_asset):

    ```yaml
      resource_gate:
        resource_key: resource_gate
        counters: {db_connections: 3}
        locks: {gl_ledger: exclusive}
        timeout_seconds: 3600
    ```
    """

    resource_key: str = Field(default="resource_gate", description="Key the gate is registered under; steps name it in resource_gate.resource_key.")
    database_url: Optional[str] = Field(
        default=None,
        description=(
            "SQLAlchemy URL of the table that holds the counters and locks. Every step that shares the gate "
            "must reach the same database: a SQLite file works for steps on one host (sqlite:////var/dagster/gate.db), "
            "Postgres / MySQL across hosts. Unset (and no database_url_env_var): sqlite file resource_gate.db in "
            "$DAGSTER_HOME (else the working directory). Put a URL with a password in database_url_env_var instead."
        ),
    )
    database_url_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the SQLAlchemy URL (read at run time; takes precedence over database_url).",
    )
    counters: Dict[str, int] = Field(
        default_factory=dict,
        description="Quantitative resources: name -> capacity (units available at once). A step asking for a counter not listed here fails.",
    )
    lease_seconds: int = Field(
        default=300,
        description="A hold is renewed every lease_seconds/3 while its step runs and expires this long after the last renewal (frees the units of a crashed process).",
    )
    poll_interval_seconds: float = Field(default=5.0, description="How often a waiting step retries.")
    table_prefix: str = Field(default="dagster_resource_gate", description="Prefix of the two tables the gate creates (<prefix>_holds, <prefix>_mutex).")

    @field_validator("counters")
    @classmethod
    def _positive(cls, v):
        for name, cap in (v or {}).items():
            if int(cap) < 1:
                raise ValueError(f"counters.{name}: capacity must be >= 1, got {cap!r}")
        return v

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Resource Gate Resource", editable=True)

    def build_resource(self) -> ResourceGateResource:
        return ResourceGateResource(
            database_url=self.database_url,
            database_url_env_var=self.database_url_env_var,
            counters={k: int(v) for k, v in (self.counters or {}).items()},
            lease_seconds=self.lease_seconds,
            poll_interval_seconds=self.poll_interval_seconds,
            table_prefix=self.table_prefix,
        )

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        return dg.Definitions(resources={self.resource_key: self.build_resource()})
