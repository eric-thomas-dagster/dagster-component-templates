"""Two instances of a component in one code location must not clash on op names.

Dagster requires node (op/graph) definition names to be unique across a code
location -- the implicit all-assets job holds every graph-backed asset, and every
job's ops share one namespace. Components that built ops with FIXED names
(`_discover`, `process`, `build_task`, ...) failed `dg check defs` with
"Detected conflicting node definitions with the same name" as soon as a project
had a second instance. Each case below builds two instances from the component's
own example.yaml (only the instance name changed) and resolves the definitions.
"""
import importlib.util
import pathlib

import dagster as dg
import pytest
import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent


def _load(rel: str):
    path = ROOT / rel / "component.py"
    spec = importlib.util.spec_from_file_location(f"_multi_instance_{rel.replace('/', '_')}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _component_cls(mod):
    return next(
        v for v in vars(mod).values()
        if isinstance(v, type) and issubclass(v, dg.Component) and v is not dg.Component
        and v.__module__ == mod.__name__
    )


def _example_attrs(rel: str) -> dict:
    docs = list(yaml.safe_load_all((ROOT / rel / "example.yaml").read_text(encoding="utf-8")))
    return dict(docs[0]["attributes"])


def _assert_two_instances_load(defs_list):
    defs = dg.Definitions.merge(*defs_list)
    dg.Definitions.validate_loadable(defs)
    defs.resolve_all_job_defs()
    if defs.assets:
        defs.resolve_implicit_global_asset_job_def()


# (component dir, instance-name field, extra attribute overrides)
JOB_CASES = [
    ("jobs/dynamic_fanout_job", "job_name", {}),
    ("jobs/per_file_processor_job", "job_name", {}),
    ("jobs/per_partition_backfill_job", "job_name", {}),
    ("jobs/siem_audit_export_job", "job_name", {}),
    ("jobs/dagster_plus_to_siem_job", "job_name", {}),
    ("jobs/iceberg_maintenance_job", "job_name", {}),
]


@pytest.mark.parametrize("rel,name_field,extra", JOB_CASES, ids=[c[0] for c in JOB_CASES])
def test_two_job_instances_have_distinct_op_names(rel, name_field, extra):
    cls = _component_cls(_load(rel))
    base = {**_example_attrs(rel), **extra}
    defs_list = [
        cls.model_validate({**base, name_field: n}).build_defs(context=None)
        for n in ("first_instance", "second_instance")
    ]
    _assert_two_instances_load(defs_list)


@pytest.mark.parametrize("shape", [{}, {"use_dynamic_partitions": True}, {"fanout_mode": True}],
                         ids=["multi_asset", "dynamic_partitions", "fanout"])
def test_two_llm_multi_path_routers(shape):
    rel = "assets/ai/llm_multi_path_router"
    cls = _component_cls(_load(rel))
    base = {**_example_attrs(rel), **shape}
    defs_list = []
    for n in ("router_a", "router_b"):
        attrs = {**base, "asset_name": n}
        # outputs are asset keys: keep them distinct per instance
        attrs["outputs"] = [{**o, "name": f"{n}_{o['name']}"} for o in base["outputs"]]
        defs_list.append(cls.model_validate(attrs).build_defs(context=None))

    @dg.asset(name=base["upstream_asset_key"])
    def _upstream():
        return None

    _assert_two_instances_load([*defs_list, dg.Definitions(assets=[_upstream])])
    op_names = {
        n.name for d in defs_list for a in d.assets for n in a.node_def.iterate_node_defs()
    }
    assert any(name.startswith("router_a__") for name in op_names)
    assert any(name.startswith("router_b__") for name in op_names)


def test_two_task_assets_with_the_same_layer_names():
    mod = _load("assets/infrastructure/task_asset")
    cls = _component_cls(mod)
    layers = [{"name": "scan", "compute": "os.path:basename"},
              {"name": "fetch.page", "compute": "os.path:basename"},
              {"name": "parse", "compute": "os.path:basename"}]
    defs_list = [
        cls.model_validate({"asset_name": n, "layers": layers, **extra}).build_defs(context=None)
        for n, extra in (("crawl_a", {}), ("crawl_b", {"terminal": "os.path:basename"}), ("crawl_c", {}))
    ]
    _assert_two_instances_load(defs_list)
    names = {n.name for a in defs_list[0].assets for n in a.node_def.iterate_node_defs()} - {"crawl_a"}
    assert names == {"crawl_a__scan_scan", "crawl_a__parse_bridge", "crawl_a__parse_process",
                     "crawl_a__fetch_page_process", "crawl_a__collect_final"}
