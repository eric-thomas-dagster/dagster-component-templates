"""Loads component.py directly so tests don't need the parent package installed."""
import importlib.util
import pathlib
import sys
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "spanner_query_asset_component", here / "component.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _FakeResults:
    def __init__(self, fields, rows, raise_on_execute=None):
        self._fields = fields
        self._rows = rows
        self._raise_on_execute = raise_on_execute

    @property
    def fields(self):
        return self._fields

    def __iter__(self):
        return iter(self._rows)


class _FakeSnapshot:
    def __init__(self, fields, rows, raise_on_execute=None):
        self._fields = fields
        self._rows = rows
        self._raise_on_execute = raise_on_execute

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute_sql(self, sql, params=None, param_types=None):
        if self._raise_on_execute is not None:
            raise self._raise_on_execute
        self.last_sql = sql
        return _FakeResults(self._fields, self._rows)


class _FakeDatabase:
    def __init__(self, snapshot):
        self._snapshot = snapshot

    def snapshot(self):
        return self._snapshot


class _FakeInstance:
    def __init__(self, database):
        self._database = database

    def database(self, database_id):
        return self._database


class _FakeClient:
    def __init__(self, instance, raise_on_connect=None):
        self._instance = instance
        self._raise_on_connect = raise_on_connect

    def instance(self, instance_id):
        if self._raise_on_connect is not None:
            raise self._raise_on_connect
        return self._instance


class _Field:
    def __init__(self, name):
        self.name = name


def install_fake_spanner(monkeypatch, *, fields=(), rows=(), raise_on_connect=None, raise_on_execute=None):
    """Patch `google.cloud.spanner`/`google.cloud.spanner_v1.param_types`/`google.oauth2.service_account`
    with real-enough fakes so SpannerQueryAssetComponent's real code path runs end to end against
    them, without any real network call. Returns the fake snapshot so a test can assert on
    `last_sql` (the partition-substituted query text actually sent).

    Registers the FULL parent-package chain through monkeypatch.setitem (not a raw sys.modules
    assignment for any of it) -- a real, reproducing CI bug tonight (google.cloud.bigquery, then
    google.genai) confirmed that a parent package stub left outside monkeypatch's tracking
    permanently outlives the test that installed it, polluting every later test in the same
    process that expects the real library (or a real ImportError) instead. Every module this
    installs is torn down by monkeypatch's own fixture teardown, nothing else.
    """
    import types

    snapshot = _FakeSnapshot([_Field(f) for f in fields], list(rows), raise_on_execute=raise_on_execute)
    database = _FakeDatabase(snapshot)
    instance = _FakeInstance(database)

    spanner_mod = types.ModuleType("google.cloud.spanner")
    spanner_mod.Client = lambda project=None, credentials=None: _FakeClient(instance, raise_on_connect=raise_on_connect)

    spanner_v1_mod = types.ModuleType("google.cloud.spanner_v1")
    param_types_mod = types.ModuleType("google.cloud.spanner_v1.param_types")
    for name in ("STRING", "INT64", "FLOAT64", "BOOL", "BYTES", "TIMESTAMP", "DATE", "NUMERIC"):
        setattr(param_types_mod, name, name)
    spanner_v1_mod.param_types = param_types_mod

    oauth2_mod = types.ModuleType("google.oauth2")
    service_account_mod = types.ModuleType("google.oauth2.service_account")
    service_account_mod.Credentials = types.SimpleNamespace(
        from_service_account_info=staticmethod(lambda info: object())
    )
    oauth2_mod.service_account = service_account_mod

    google_mod = sys.modules.get("google") or types.ModuleType("google")
    cloud_mod = sys.modules.get("google.cloud") or types.ModuleType("google.cloud")
    google_mod.cloud = cloud_mod
    cloud_mod.spanner = spanner_mod
    cloud_mod.spanner_v1 = spanner_v1_mod
    google_mod.oauth2 = oauth2_mod

    monkeypatch.setitem(sys.modules, "google", google_mod)
    monkeypatch.setitem(sys.modules, "google.cloud", cloud_mod)
    monkeypatch.setitem(sys.modules, "google.cloud.spanner", spanner_mod)
    monkeypatch.setitem(sys.modules, "google.cloud.spanner_v1", spanner_v1_mod)
    monkeypatch.setitem(sys.modules, "google.cloud.spanner_v1.param_types", param_types_mod)
    monkeypatch.setitem(sys.modules, "google.oauth2", oauth2_mod)
    monkeypatch.setitem(sys.modules, "google.oauth2.service_account", service_account_mod)
    return snapshot
