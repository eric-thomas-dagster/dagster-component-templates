"""Two dynamic_fanout_asset instances in one code location must load (op names are per instance)."""
import dagster as dg

from .conftest import materialize



def _component(mod, name, **kw):
    return mod.DynamicFanoutAssetComponent(asset_name=name, items_from=[1, 2, 3],
                                           process_callable_path="builtins:abs", **kw)


def test_two_instances_resolve_the_implicit_asset_job(mod):
    defs = dg.Definitions.merge(
        _component(mod, "map_me").build_defs(context=None),
        _component(mod, "map-me-too", skip_on_empty=True).build_defs(context=None),
    )
    dg.Definitions.validate_loadable(defs)
    job = defs.resolve_implicit_global_asset_job_def()
    names = {n.name for n in job.graph.iterate_node_defs()}
    assert {"map_me__discover", "map_me__process", "map_me__collect",
            "map_me_too__discover", "map_me_too__process", "map_me_too__collect"} <= names


def test_step_keys_carry_the_asset_name(mod):
    result = materialize(_component(mod, "map_me"))
    assert result.success
    steps = {e.step_key for e in result.all_events if e.event_type_value == "STEP_SUCCESS"}
    assert "map_me.map_me__process[2]" in steps
    assert sorted(result.output_for_node("map_me", output_name="result")) == [1, 2, 3]
