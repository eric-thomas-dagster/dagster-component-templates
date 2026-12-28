"""Repo-root conftest.py -- applies to every tests/ directory in this repo (pytest walks up from
each test file's path to find conftest.py files in ancestor directories), regardless of which
shard or component collects it.

Resets two of Dagster's own process-global singletons after every test. Both are real Dagster
internals, not anything in this repo, and both hold a weakref back to whatever DagsterInstance
last populated them:
  - `dagster._core.storage.defs_state.base._current_storage` (a contextvars.ContextVar; `_active_storages` in newer versions) is set
    for the duration of `with some_dagster_instance:` (DagsterInstance.__enter__/__exit__), and
    is supposed to reset itself on exit -- but many tests across this repo construct a
    DagsterInstance without using it as a context manager, or reach it via a reconstructable-job
    load path (dagster._core.definitions.reconstruct.initialize_repository_def_from_pointer,
    which `trigger_job_asset`'s own wait=False background thread goes through) that sets it with
    no matching reset at all, by Dagster's own design (it's meant to live for the lifetime of one
    code-location process, not to be reused across hundreds of independent test files sharing one
    pytest process the way this repo's CI shards do).
  - `dagster._core.definitions.definitions_load_context.DefinitionsLoadContext._instance` is set
    the same permanent way by that same reconstructable-job load path.

Once either singleton is set by one test's now-garbage-collected DagsterInstance, every later,
otherwise-unrelated test in the same process that touches `Definitions.resolve_asset_graph()` (a
large, repo-wide generic contract test exercises this against every component in turn) hits
`dagster._core.errors.DagsterInvariantViolationError: Attempted to resolve undefined
DagsterInstance weakref.` -- a real, confirmed-in-CI cascade (15,000+ failures in one run) that
has nothing to do with whichever specific test happened to be running when it was first
observed; it is pure process-global leakage between tests that must never share this state.
Resetting both to their default "unset" value after each test restores the single-test-in-
isolation assumption the rest of this repo's tests already rely on."""
import sys

import pytest


@pytest.fixture(autouse=True)
def _reset_dagster_process_global_singletons():
    yield
    try:
        from dagster._core.storage.defs_state import base
    except ImportError:  # a Dagster from before defs state, or none at all
        base = None
    if hasattr(base, "_active_storages"):  # Dagster 1.13: a stack of what is active
        base._active_storages.set(())
    elif hasattr(base, "_current_storage"):
        base._current_storage.set(None)
    elif base is not None:
        raise RuntimeError("Dagster keeps its current DefsStateStorage somewhere new: reset it here, or tests leak into each other.")
    try:
        from dagster._core.definitions.definitions_load_context import DefinitionsLoadContext
        DefinitionsLoadContext._instance = None
    except ImportError:
        pass


@pytest.fixture(autouse=True)
def _forget_fake_dlt_sources():
    """The ingestion contract tests make up `dlt.sources.*` modules that aren't installed. Python keeps them in sys.modules,
    where a later test that needs the real one, or needs it to be missing, would find the fake. An autouse fixture is set up
    before a test's own, so this runs after monkeypatch has put back whatever a test removed."""
    yield
    for name, module in list(sys.modules.items()):
        if name.startswith("dlt.sources.") and type(getattr(module, "__loader__", None)).__name__ == "_FakeSourcesFinder":
            del sys.modules[name]
            parent, _, child = name.rpartition(".")
            if getattr(sys.modules.get(parent), "__dict__", {}).get(child) is module:
                delattr(sys.modules[parent], child)
