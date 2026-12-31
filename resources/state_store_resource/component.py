"""StateStoreResource component.

A simple persistent key-value store for sharing state across separate run
attempts -- a Dagster retry starts a fresh process, so in-memory state never
survives a crash/retry on its own; this resource gives a step real external
persistence to recover from one.

Loosely modeled on Airflow 3.3+'s `task_state_store`/`asset_state_store`
(confirmed against Airflow's own docs: get/set/delete/clear, an optional
per-key retention, and the real guarantee that state "survives worker
crashes and task retries within the same Dag run"). This is NOT a byte-for-
byte port: Airflow auto-scopes each key to one task instance
(dag_id/run_id/task_id/map_index) and persists it in its metadata DB. Dagster
has no equivalent auto-scoping hook, so this resource uses a flat key
namespace instead -- the caller builds its own key, e.g.
`f"{context.run_id}:{context.op_handle}"` for per-attempt isolation, or a
fixed key to deliberately share state across runs.

Backed by a single JSON file via fsspec, so `storage_uri` can be a local path
or any fsspec URI (s3://, gs://, ...). A local (file:// or bare-path)
backend gets a real lock-protected read-modify-write (flock, or msvcrt on
Windows), safe for concurrent access from multiple processes on the same
machine. A remote fsspec backend
has no locking at all -- concurrent writers can race (last write wins). This
is fine for the typical "one attempt writes, a later attempt reads during
retry recovery" use case; it is not a distributed-coordination primitive.
"""
import errno
import json
import time
from pathlib import Path
from typing import Any, List, Optional

import dagster as dg
from pydantic import Field

try:
    import fcntl
except ImportError:  # Windows has no fcntl: lock one byte of the lock file through msvcrt instead
    import msvcrt

    def _lock(f) -> None:
        while True:  # wait for as long as it takes, as flock(LOCK_EX) does
            f.seek(0)
            try:
                return msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as e:
                if e.errno not in (errno.EACCES, errno.EDEADLK):
                    raise
            time.sleep(0.02)  # somebody else has it

    def _unlock(f) -> None:
        f.seek(0)
        msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
else:
    def _lock(f) -> None:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)

    def _unlock(f) -> None:
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)


class StateStoreResource(dg.ConfigurableResource):
    """Persistent get/set/delete/clear/list key-value state, with optional per-key TTL."""

    storage_uri: str

    def _get_fs(self):
        import fsspec
        fs, _, paths = fsspec.get_fs_token_paths(self.storage_uri)
        return fs, paths[0]

    def _is_local(self) -> bool:
        return self.storage_uri.startswith("file://") or "://" not in self.storage_uri

    def _read_all(self) -> dict:
        fs, path = self._get_fs()
        if not fs.exists(path):
            return {}
        with fs.open(path, "rb") as f:
            raw = f.read()
        if not raw:
            return {}
        return json.loads(raw.decode("utf-8"))

    def _write_all(self, data: dict) -> None:
        fs, path = self._get_fs()
        parent = path.rsplit("/", 1)[0] if "/" in path else ""
        if parent and hasattr(fs, "makedirs"):
            try:
                fs.makedirs(parent, exist_ok=True)
            except Exception:
                pass
        with fs.open(path, "wb") as f:
            f.write(json.dumps(data).encode("utf-8"))

    def _with_lock(self, fn):
        """Run fn() under a lock next to the backing file. Local backends only -- a
        remote fsspec URI has no cross-process locking available, so fn() just runs
        directly there (documented race in the class docstring)."""
        if not self._is_local():
            return fn()
        path = Path(self._get_fs()[1])  # as fsspec reads it, so file:///C:/... and ~ work too
        path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = str(path) + ".lock"
        with open(lock_path, "a+", encoding="utf-8") as lock_file:
            _lock(lock_file)
            try:
                return fn()
            finally:
                _unlock(lock_file)

    def get(self, key: str, default: Any = None) -> Any:
        def _op():
            data = self._read_all()
            entry = data.get(key)
            if entry is None:
                return default
            ttl = entry.get("ttl_seconds")
            if ttl is not None and (time.time() - entry["set_at"]) > ttl:
                return default
            return entry["value"]
        return self._with_lock(_op)

    def set(self, key: str, value: Any, ttl_seconds: Optional[float] = None) -> None:
        def _op():
            data = self._read_all()
            data[key] = {"value": value, "set_at": time.time(), "ttl_seconds": ttl_seconds}
            self._write_all(data)
        self._with_lock(_op)

    def delete(self, key: str) -> None:
        def _op():
            data = self._read_all()
            if key in data:
                del data[key]
                self._write_all(data)
        self._with_lock(_op)

    def list(self, prefix: str = "") -> List[str]:
        """Keys currently in the store whose name starts with `prefix` (default: every key).
        Does not filter out TTL-expired entries -- a key an expired entry still occupies is
        listed; `get` is what applies TTL expiry, not `list`."""
        def _op():
            data = self._read_all()
            return [k for k in data if k.startswith(prefix)]
        return self._with_lock(_op)

    def clear(self, prefix: Optional[str] = None) -> int:
        """Delete every key (prefix=None) or every key starting with prefix. Returns
        the number of keys deleted."""
        def _op():
            data = self._read_all()
            if prefix is None:
                n = len(data)
                self._write_all({})
                return n
            to_delete = [k for k in data if k.startswith(prefix)]
            for k in to_delete:
                del data[k]
            self._write_all(data)
            return len(to_delete)
        return self._with_lock(_op)


class StateStoreResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a StateStoreResource for use by other components, ops, or assets.

    Call `context.resources.<resource_key>.get(key)` / `.set(key, value,
    ttl_seconds=...)` / `.delete(key)` / `.list(prefix=...)` / `.clear(prefix=...)`
    from your own op or asset to persist state that survives a crash or retry
    within the same run (or across runs, if you choose a fixed key) -- this
    component does not itself materialize anything.
    """

    resource_key: str = Field(default="state_store_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    storage_uri: str = Field(description="Where state is persisted: a local path (optionally file://...) or any fsspec URI (s3://, gs://, ...). Local paths get safe concurrent access via a file lock; remote URIs have no locking (last write wins).")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='State Store Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = StateStoreResource(storage_uri=self.storage_uri)
        return dg.Definitions(resources={self.resource_key: resource})
