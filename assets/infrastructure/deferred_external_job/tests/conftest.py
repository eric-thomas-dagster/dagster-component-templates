"""Test helpers for DeferredExternalJobComponent: loads the real component.py by path (no installed package needed)."""
import importlib.util
import itertools
import pathlib
from types import ModuleType

import dagster as dg
import pytest


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("deferred_external_job_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(autouse=True)
def _fresh_pipes_context():
    """dagster_pipes keeps one context per process; each simulated external job needs its own."""
    import dagster_pipes

    dagster_pipes.PipesContext._instance = None
    yield
    dagster_pipes.PipesContext._instance = None


@pytest.fixture
def instance():
    with dg.instance_for_test() as inst:
        yield inst


class Harness:
    """Builds the component's real asset + collector sensor and drives submit / tick / collect."""

    def __init__(self, mod, instance, **attrs):
        self.mod = mod
        self.instance = instance
        self.component = mod.DeferredExternalJobComponent(**attrs)
        repo = self.component.build_defs(None).get_repository_def()
        [self.asset] = {id(a): a for a in repo.assets_defs_by_key.values()}.values()
        [self.sensor] = repo.sensor_defs
        self.key = next(iter(self.asset.keys))
        self.cursor = None

    def run(self, tags=None, partition_key=None):
        return dg.materialize(
            [self.asset], instance=self.instance, tags=tags, partition_key=partition_key, raise_on_error=False
        )

    def tick(self):
        result = self.sensor(dg.build_sensor_context(instance=self.instance, cursor=self.cursor))
        self.cursor = result.cursor
        return result.run_requests

    def collect(self, request):
        return self.run(tags=request.tags, partition_key=request.partition_key)

    def materializations(self, partition=None):
        return self.instance.fetch_materializations(
            dg.AssetRecordsFilter(asset_key=self.key, asset_partitions=[partition] if partition else None), limit=10
        ).records


def make_fake_backend(mod):
    """An in-memory backend: each job finishes after `polls_to_finish` polls with `outcome`."""
    jobs = {}
    ids = itertools.count(1)

    class FakeBackend(mod._Backend):
        kind = "fake"
        polls_to_finish = 2
        outcome = mod.SUCCEEDED

        def __init__(self, component=None):
            pass

        def submit(self, context, tokens):
            job_id = f"job-{next(ids)}"
            jobs[job_id] = {"polls": 0, "tokens": dict(tokens), "canceled": False,
                            "polls_to_finish": type(self).polls_to_finish, "outcome": type(self).outcome}
            return {"job_id": job_id}

        def poll(self, handle):
            job = jobs[handle["job_id"]]
            job["polls"] += 1
            if job["canceled"]:
                return mod.JobState(mod.CANCELED, "canceled")
            if job["polls"] < job["polls_to_finish"]:
                return mod.JobState(mod.RUNNING, "running")
            return mod.JobState(job["outcome"], job["outcome"].lower(), {"job_id": handle["job_id"]})

        def cancel(self, handle):
            jobs[handle["job_id"]]["canceled"] = True

    return FakeBackend, jobs
