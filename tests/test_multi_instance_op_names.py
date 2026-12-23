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


def _is_component_class(v) -> bool:
    # On Python 3.10 a parameterized alias such as collections.abc.Callable[[AssetSpec, T], AssetSpec] passes
    # isinstance(v, type) but makes issubclass raise TypeError; it is not a component either way.
    try:
        return isinstance(v, type) and issubclass(v, dg.Component) and v is not dg.Component
    except TypeError:
        return False


def _component_cls(mod):
    return next(v for v in vars(mod).values() if _is_component_class(v) and v.__module__ == mod.__name__)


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


# ── Scheduler integrations: name_prefix ────────────────────────────────────
# These components generate a fixed set of operation ops/jobs, a reconciliation
# schedule and monitor/trigger sensors. Without a prefix the names are fixed (so a
# second instance -- a second Jenkins controller, a second Control-M environment --
# clashed); `name_prefix` makes every generated op / job / schedule / sensor unique.
# Each entry: component dir -> attribute overrides that switch every generated
# definition on.
SCHEDULER_CASES = {
    "integrations/activebatch_integration": {},
    "integrations/automation_anywhere_integration": {},
    "integrations/blue_prism_integration": {},
    "integrations/controlm_integration": {},
    "integrations/goanywhere_integration": {
        "generate_external_monitor_sensor": True, "generate_inbound_trigger_sensor": True,
        "generate_rerun_job": True, "generate_dashboard_job": True, "generate_reconciliation": True,
    },
    "integrations/iws_integration": {},
    "integrations/jams_integration": {},
    "integrations/jenkins_integration": {},
    "integrations/opcon_integration": {
        "generate_external_monitor_sensor": True, "generate_inbound_trigger_sensor": True,
        "generate_force_restart_job": True, "generate_hold_release_cancel_jobs": True,
        "generate_reconciliation": True,
    },
    "integrations/power_automate_integration": {},
    "integrations/rundeck_integration": {},
    "integrations/runmyjobs_integration": {"include_operations": True},
    "integrations/stonebranch_uac_integration": {},
    "integrations/uipath_orchestrator_integration": {},
}

# Names each component generated before name_prefix existed (captured from the
# pre-change code): an unset prefix must keep them exactly.
DEFAULT_SCHEDULER_NAMES = {
    "integrations/activebatch_integration": {
        "jobs": ["activebatch_abort_instance", "activebatch_hold_instance", "activebatch_reconciliation", "activebatch_release_instance", "activebatch_restart_instance"],
        "ops": ["abort_activebatch_instance", "hold_activebatch_instance", "reconcile_activebatch_state", "release_activebatch_instance", "restart_activebatch_instance"],
        "schedules": ["activebatch_reconciliation_schedule"],
        "sensors": ["activebatch_external_execution_monitor", "activebatch_inbound_trigger"],
    },
    "integrations/automation_anywhere_integration": {
        "jobs": ["automation_anywhere_pause_execution", "automation_anywhere_reconciliation", "automation_anywhere_redeploy_bot", "automation_anywhere_resume_execution", "automation_anywhere_stop_execution"],
        "ops": ["pause_automation_anywhere_execution", "reconcile_automation_anywhere_state", "redeploy_automation_anywhere_bot", "resume_automation_anywhere_execution", "stop_automation_anywhere_execution"],
        "schedules": ["automation_anywhere_reconciliation_schedule"],
        "sensors": ["automation_anywhere_external_execution_monitor", "automation_anywhere_inbound_trigger"],
    },
    "integrations/blue_prism_integration": {
        "jobs": ["blue_prism_hold_process", "blue_prism_reconciliation", "blue_prism_restart_session", "blue_prism_stop_session", "blue_prism_terminate_session"],
        "ops": ["hold_blue_prism_process", "reconcile_blue_prism_state", "restart_blue_prism_session", "stop_blue_prism_session", "terminate_blue_prism_session"],
        "schedules": ["blue_prism_reconciliation_schedule"],
        "sensors": ["blue_prism_external_execution_monitor", "blue_prism_inbound_trigger"],
    },
    "integrations/controlm_integration": {
        "jobs": ["controlm_free_folder", "controlm_hold_folder", "controlm_kill_job", "controlm_reconciliation", "controlm_restart_job"],
        "ops": ["free_held_controlm_jobs", "hold_controlm_folder", "kill_controlm_job", "reconcile_controlm_state", "restart_failed_controlm_job"],
        "schedules": ["controlm_reconciliation_schedule"],
        "sensors": ["controlm_external_execution_monitor", "controlm_inbound_trigger"],
    },
    "integrations/goanywhere_integration": {
        "jobs": ["goanywhere_dashboard", "goanywhere_reconciliation", "goanywhere_rerun_project"],
        "ops": ["goanywhere_dashboard_summary", "reconcile_goanywhere_state", "rerun_goanywhere_project"],
        "schedules": ["goanywhere_reconciliation_schedule"],
        "sensors": ["goanywhere_external_execution_monitor", "goanywhere_inbound_trigger"],
    },
    "integrations/iws_integration": {
        "jobs": ["iws_hold_job", "iws_kill_job", "iws_reconciliation", "iws_release_job", "iws_rerun_job"],
        "ops": ["hold_iws_job", "kill_iws_job", "reconcile_iws_state", "release_iws_job", "rerun_iws_job"],
        "schedules": ["iws_reconciliation_schedule"],
        "sensors": ["iws_external_execution_monitor", "iws_inbound_trigger"],
    },
    "integrations/jams_integration": {
        "jobs": ["jams_cancel_entry", "jams_hold_entry", "jams_reconciliation", "jams_release_entry", "jams_restart_entry"],
        "ops": ["cancel_jams_entry", "hold_jams_entry", "reconcile_jams_state", "release_jams_entry", "restart_jams_entry"],
        "schedules": ["jams_reconciliation_schedule"],
        "sensors": ["jams_external_execution_monitor", "jams_inbound_trigger"],
    },
    "integrations/jenkins_integration": {
        "jobs": ["jenkins_disable_job", "jenkins_enable_job", "jenkins_rebuild_job", "jenkins_reconciliation", "jenkins_stop_build"],
        "ops": ["disable_jenkins_job", "enable_jenkins_job", "rebuild_jenkins_job", "reconcile_jenkins_state", "stop_jenkins_build"],
        "schedules": ["jenkins_reconciliation_schedule"],
        "sensors": ["jenkins_external_execution_monitor", "jenkins_inbound_trigger"],
    },
    "integrations/opcon_integration": {
        "jobs": ["opcon_cancel_job", "opcon_force_restart_job", "opcon_hold_job", "opcon_reconciliation", "opcon_release_job"],
        "ops": ["cancel_opcon_job", "force_restart_opcon_job", "hold_opcon_job", "reconcile_opcon_state", "release_opcon_job"],
        "schedules": ["opcon_reconciliation_schedule"],
        "sensors": ["opcon_external_execution_monitor", "opcon_inbound_trigger"],
    },
    "integrations/power_automate_integration": {
        "jobs": ["power_automate_cancel_run", "power_automate_reconciliation", "power_automate_retrigger", "power_automate_turn_off", "power_automate_turn_on"],
        "ops": ["cancel_power_automate_run", "reconcile_power_automate_state", "retrigger_power_automate_flow", "turn_off_power_automate_flow", "turn_on_power_automate_flow"],
        "schedules": ["power_automate_reconciliation_schedule"],
        "sensors": ["power_automate_external_execution_monitor", "power_automate_inbound_trigger"],
    },
    "integrations/rundeck_integration": {
        "jobs": ["rundeck_abort_execution", "rundeck_disable_job", "rundeck_enable_job", "rundeck_reconciliation", "rundeck_restart_execution"],
        "ops": ["abort_rundeck_execution", "disable_rundeck_job", "enable_rundeck_job", "reconcile_rundeck_state", "restart_failed_rundeck_execution"],
        "schedules": ["rundeck_reconciliation_schedule"],
        "sensors": ["rundeck_external_execution_monitor", "rundeck_inbound_trigger"],
    },
    "integrations/runmyjobs_integration": {
        "jobs": ["runmyjobs_hold_application", "runmyjobs_kill_process", "runmyjobs_reconciliation", "runmyjobs_release_processes", "runmyjobs_restart_process"],
        "ops": ["hold_runmyjobs_application", "kill_runmyjobs_process", "reconcile_runmyjobs_state", "release_held_runmyjobs_processes", "restart_failed_runmyjobs_process"],
        "schedules": ["runmyjobs_reconciliation_schedule"],
        "sensors": ["runmyjobs_external_execution_monitor", "runmyjobs_inbound_trigger"],
    },
    "integrations/stonebranch_uac_integration": {
        "jobs": ["stonebranch_cancel_task_instance", "stonebranch_hold_task_instance", "stonebranch_reconciliation", "stonebranch_release_task_instance", "stonebranch_rerun_task_instance"],
        "ops": ["cancel_stonebranch_task_instance", "hold_stonebranch_task_instance", "reconcile_stonebranch_state", "release_stonebranch_task_instance", "rerun_stonebranch_task_instance"],
        "schedules": ["stonebranch_reconciliation_schedule"],
        "sensors": ["stonebranch_external_execution_monitor", "stonebranch_inbound_trigger"],
    },
    "integrations/uipath_orchestrator_integration": {
        "jobs": ["uipath_disable_schedule", "uipath_reconciliation", "uipath_restart_job", "uipath_stop_job_kill", "uipath_stop_job_soft"],
        "ops": ["disable_uipath_schedule", "reconcile_uipath_state", "restart_uipath_job", "stop_uipath_job_kill", "stop_uipath_job_soft"],
        "schedules": ["uipath_reconciliation_schedule"],
        "sensors": ["uipath_external_execution_monitor", "uipath_inbound_trigger"],
    },
}

_ASSET_REF_KEYS = ("asset_name", "asset_key", "produced_by")


def _prefix_asset_names(attrs: dict, prefix: str) -> dict:
    """Asset names are user-chosen, not generated: give the second instance its own."""
    names = set()

    def collect(v):
        if isinstance(v, dict):
            for k, x in v.items():
                if k in _ASSET_REF_KEYS and isinstance(x, str):
                    names.add(x)
                collect(x)
        elif isinstance(v, list):
            for x in v:
                collect(x)

    def rename(v):
        if isinstance(v, dict):
            return {k: rename(x) for k, x in v.items()}
        if isinstance(v, list):
            return [rename(x) for x in v]
        if isinstance(v, str) and v in names:
            return prefix + v
        return v

    collect(attrs)
    return rename(attrs)


def _scheduler_defs(rel: str, prefix):
    cls = _component_cls(_load(rel))
    attrs = {**_example_attrs(rel), **SCHEDULER_CASES[rel]}
    if prefix is not None:
        attrs = {**_prefix_asset_names(attrs, prefix), "name_prefix": prefix}
    return cls.model_validate(attrs).build_defs(context=None)


def _generated_names(defs) -> dict:
    jobs = [j for j in defs.jobs or [] if isinstance(j, dg.JobDefinition)]
    return {
        "jobs": sorted(j.name for j in jobs),
        "ops": sorted({n.name for j in jobs for n in j.graph.iterate_node_defs() if isinstance(n, dg.OpDefinition)}),
        "schedules": sorted(s.name for s in defs.schedules or []),
        "sensors": sorted(s.name for s in defs.sensors or []),
    }


@pytest.mark.parametrize("rel", list(SCHEDULER_CASES), ids=[r.split("/")[-1] for r in SCHEDULER_CASES])
def test_two_scheduler_instances_with_name_prefix(rel):
    defs_list = [_scheduler_defs(rel, p) for p in ("east_", "west_")]
    _assert_two_instances_load(defs_list)
    east, west = (_generated_names(d) for d in defs_list)
    for kind in ("jobs", "ops", "schedules", "sensors"):
        assert east[kind], f"{rel}: no {kind} generated -- SCHEDULER_CASES should switch them on"
        assert all(n.startswith("east_") for n in east[kind]), (kind, east[kind])
        assert all(n.startswith("west_") for n in west[kind]), (kind, west[kind])
        assert [n[len("east_"):] for n in east[kind]] == DEFAULT_SCHEDULER_NAMES[rel][kind]


@pytest.mark.parametrize("rel", list(SCHEDULER_CASES), ids=[r.split("/")[-1] for r in SCHEDULER_CASES])
def test_scheduler_default_names_unchanged(rel):
    assert _generated_names(_scheduler_defs(rel, None)) == DEFAULT_SCHEDULER_NAMES[rel]


@pytest.mark.parametrize("bad", ["fin-", "my prefix_", "dev.", "ü_"])
def test_scheduler_name_prefix_must_be_a_valid_dagster_name(bad):
    with pytest.raises(ValueError, match="name_prefix"):
        _scheduler_defs("integrations/jenkins_integration", bad)
