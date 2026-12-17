"""Real, committed tests for three confirmed gaps in how `translation:`/`asset_key_prefix`
actually behaved before this fix (found while hardening the ADF component, not hypothesized):

1. `translation:` was documented as "called for each imported pipeline / trigger /
   linked_service / dataset / data_flow / integration_runtime" but was wired up ONLY for the
   4 untested external-asset kinds -- pipeline and trigger AssetSpecs were built directly,
   with zero `get_asset_spec`/translator indirection. A `translation:` callable configured
   on a factory using pipelines (the default, `import_pipelines: true`) silently never ran.

2. Even for the 4 kinds it DID apply to, `AzureDataFactoryComponentTranslator.get_asset_spec`
   called `self._component.translation(props)` with ONE argument -- Dagster's own
   `TranslationFn` contract (confirmed via `inspect.signature`:
   `Callable[[AssetSpec, T], AssetSpec]`) takes the base spec too. Any callable written to
   the real, documented signature crashed with a missing-argument TypeError the moment
   `translation:` was configured.

3. `_apply_translation` discarded the caller's richer `base_spec` (with `asset_key_prefix`
   already applied, plus kind-specific metadata like `adf/type`/the "untested" caveat) and
   rebuilt a plain, unprefixed one through `get_asset_spec` -- so a factory with BOTH
   `asset_key_prefix` and `translation:` set got silently unprefixed external-asset keys
   the moment translation fired.

Also covers `asset_key_prefix` itself never applying to pipeline/trigger keys at all
(documented as "every asset key gets `[<prefix>..., adf_<kind>_<name>]`", true only for the
4 external kinds before this fix).
"""
import importlib.util
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("adf_translation_test", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

_build_adf_defs = mod._build_adf_defs
AzureDataFactoryObjectProps = mod.AzureDataFactoryObjectProps


def _fake_get_client(*a, **k):
    raise AssertionError("no runtime call should happen just building Definitions")


def _pipelines():
    return [{"name": "load_orders", "description": "", "parameters": [], "activities_count": 2}]


def test_translation_fn_is_invoked_for_pipeline_assets_with_base_spec_and_props():
    calls = []

    def _translate(base_spec: dg.AssetSpec, props: AzureDataFactoryObjectProps) -> dg.AssetSpec:
        calls.append((base_spec, props))
        return base_spec.replace_attributes(
            metadata={**(base_spec.metadata or {}), "custom/team": "data-eng"},
        )

    defs = _build_adf_defs(
        pipelines=_pipelines(), trigger_names=[],
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        tenant_id=None, client_id=None, client_secret=None,
        group_name="adf", import_pipelines=True, import_triggers=False,
        generate_sensor=False, poll_interval_seconds=60,
        filter_by_name_pattern=None, exclude_name_pattern=None,
        get_client_fn=_fake_get_client, translation_fn=_translate,
    )

    assert len(calls) == 1, "translation: must be invoked for pipeline assets -- previously never called at all"
    base_spec_seen, props_seen = calls[0]
    assert props_seen.object_kind == "pipeline"
    assert props_seen.object_name == "load_orders"
    assert base_spec_seen.key == dg.AssetKey(["adf_pipeline_load_orders"])

    (asset_def,) = list(defs.assets)
    spec = next(iter(asset_def.specs))
    assert spec.metadata["custom/team"] == "data-eng"
    # Base metadata survives -- translation augments via replace_attributes, doesn't discard.
    assert "pipeline_name" in spec.metadata


def test_translation_fn_is_invoked_for_trigger_assets():
    calls = []

    def _translate(base_spec: dg.AssetSpec, props: AzureDataFactoryObjectProps) -> dg.AssetSpec:
        calls.append(props.object_kind)
        return base_spec.replace_attributes(key=dg.AssetKey(["renamed_trigger"]))

    defs = _build_adf_defs(
        pipelines=[], trigger_names=["daily_trigger"],
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        tenant_id=None, client_id=None, client_secret=None,
        group_name="adf", import_pipelines=False, import_triggers=True,
        generate_sensor=False, poll_interval_seconds=60,
        filter_by_name_pattern=None, exclude_name_pattern=None,
        get_client_fn=_fake_get_client, translation_fn=_translate,
    )

    assert calls == ["trigger"], "translation: must be invoked for trigger assets -- previously never called at all"
    (asset_def,) = list(defs.assets)
    assert asset_def.key == dg.AssetKey(["renamed_trigger"])


def test_no_translation_fn_leaves_pipeline_and_trigger_specs_unchanged():
    defs = _build_adf_defs(
        pipelines=_pipelines(), trigger_names=["daily_trigger"],
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        tenant_id=None, client_id=None, client_secret=None,
        group_name="adf", import_pipelines=True, import_triggers=True,
        generate_sensor=False, poll_interval_seconds=60,
        filter_by_name_pattern=None, exclude_name_pattern=None,
        get_client_fn=_fake_get_client,
    )
    keys = {a.key for a in defs.assets}
    assert dg.AssetKey(["adf_pipeline_load_orders"]) in keys
    assert dg.AssetKey(["adf_trigger_daily_trigger"]) in keys


def test_asset_key_prefix_applies_to_pipeline_and_trigger_keys():
    defs = _build_adf_defs(
        pipelines=_pipelines(), trigger_names=["daily_trigger"],
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        tenant_id=None, client_id=None, client_secret=None,
        group_name="adf", import_pipelines=True, import_triggers=True,
        generate_sensor=False, poll_interval_seconds=60,
        filter_by_name_pattern=None, exclude_name_pattern=None,
        get_client_fn=_fake_get_client, asset_key_prefix=["custom", "prefix"],
    )
    keys = {a.key for a in defs.assets}
    assert dg.AssetKey(["custom", "prefix", "adf_pipeline_load_orders"]) in keys
    assert dg.AssetKey(["custom", "prefix", "adf_trigger_daily_trigger"]) in keys


def test_trigger_assets_fold_in_extra_kinds_owners_and_asset_tags():
    """Real bug fixed here: trigger assets hardcoded `kinds={"azure", "adf"}` (ignoring
    `extra_kinds`, unlike pipeline/external-asset specs) and never applied `owners`/
    `asset_tags` at all -- the only one of the 6 object kinds missing both."""
    defs = _build_adf_defs(
        pipelines=[], trigger_names=["daily_trigger"],
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        tenant_id=None, client_id=None, client_secret=None,
        group_name="adf", import_pipelines=False, import_triggers=True,
        generate_sensor=False, poll_interval_seconds=60,
        filter_by_name_pattern=None, exclude_name_pattern=None,
        get_client_fn=_fake_get_client,
        extra_kinds=["pii"], owners=["team:data-eng"], asset_tags={"tier": "gold"},
    )
    (asset_def,) = list(defs.assets)
    spec = next(iter(asset_def.specs))
    assert "pii" in spec.kinds
    assert list(spec.owners or []) == ["team:data-eng"]
    assert spec.tags.get("tier") == "gold"


def test_apply_translation_preserves_asset_key_prefix_and_kind_metadata_for_external_kinds():
    """Covers bug #3: `_apply_translation` previously discarded the caller's `base_spec`
    (with `asset_key_prefix` and the `adf/type`/`adf/validation` metadata already applied)
    and rebuilt an unprefixed, poorer one via `get_asset_spec`."""
    AzureDataFactoryComponent = mod.AzureDataFactoryComponent
    AzureDataFactoryResource = mod.AzureDataFactoryResource

    def _translate(base_spec: dg.AssetSpec, props) -> dg.AssetSpec:
        return base_spec.replace_attributes(
            tags={**(base_spec.tags or {}), "extra": "tag"},
        )

    comp = AzureDataFactoryComponent(
        workspace=AzureDataFactoryResource(subscription_id="s", resource_group_name="rg", factory_name="f"),
        asset_key_prefix=["custom", "prefix"],
        translation=_translate,
    )

    rows = [{"name": "my_linked_service", "description": "", "type_name": "AzureBlobStorage"}]
    specs = mod._emit_external_assets(
        rows=rows, kind="linked_service",
        factory_name="f", resource_group_name="rg", subscription_id="s",
        group_name="adf", key_prefix=comp.asset_key_prefix,
        apply_translation=comp._apply_translation,
    )
    (spec,) = specs
    assert spec.key == dg.AssetKey(["custom", "prefix", "adf_linked_service_my_linked_service"]), (
        "asset_key_prefix must survive translation: -- it was silently dropped before this fix"
    )
    assert spec.metadata["adf/validation"].value == "untested — validate against your factory"
    assert spec.tags.get("extra") == "tag"
