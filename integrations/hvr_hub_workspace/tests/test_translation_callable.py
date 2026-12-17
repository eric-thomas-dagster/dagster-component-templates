"""Real, committed test for a confirmed gap: the `translation:` field is resolved via
`TranslationFnResolver` and documented ("Function used to translate HVR object properties
into Dagster asset specs... Called for each imported table") but, before this fix, no code
path anywhere in the component ever invoked it -- confirmed by grepping the whole module for
`self._component.translation`/`.translation(` before the fix: zero matches. Every
user-supplied `translation:` callable was silently a no-op, both for `action: noop` (external
assets) and `action: refresh` (materializable assets), since both derive their AssetSpec from
the same `HvrHubComponentTranslator.get_asset_spec`.

Fixed by wiring it up per Dagster's own `TranslationFn` contract (confirmed via
`inspect.signature`: `Callable[[AssetSpec, T], AssetSpec]`) -- the same convention this repo's
`QlikReplicateComponentTranslator.get_asset_spec` already uses.
"""
import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _resource(mod, **overrides):
    attrs = dict(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="admin", password="secret")
    attrs.update(overrides)
    return mod.HvrHubResource(**attrs)


def test_translation_callable_is_actually_invoked_with_base_spec_and_props(mod):
    calls = []

    def _translate(base_spec: dg.AssetSpec, props) -> dg.AssetSpec:
        calls.append((base_spec, props))
        return base_spec.replace_attributes(
            metadata={**(base_spec.metadata or {}), "custom/owner_team": "data-eng"},
        )

    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), translation=_translate)
    props = mod.HvrObjectProps(
        object_kind="table", object_name="orders", channel="sales_cdc",
        target_loc="tgt_dw", hub_name="prod_hub",
    )

    spec = comp.get_asset_spec(props)

    assert len(calls) == 1, "translation: callable must be invoked exactly once per table"
    base_spec_seen, props_seen = calls[0]
    assert props_seen is props
    # Confirms the callable received the REAL default spec (not nothing / not
    # just props) -- the bug this fixes would have crashed before reaching here
    # (translation was never called at all) or, if called wrong, raised a
    # TypeError for missing the base_spec argument.
    assert base_spec_seen.key == dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "tgt_dw", "orders"])
    assert spec.metadata["custom/owner_team"] == "data-eng"
    # Base metadata survives via replace_attributes -- translation augments, doesn't discard.
    assert spec.metadata["hvr/channel"] == "sales_cdc"


def test_translation_callable_can_rename_the_asset_key(mod):
    def _translate(base_spec: dg.AssetSpec, props) -> dg.AssetSpec:
        return base_spec.replace_attributes(key=dg.AssetKey(["custom", props.object_name]))

    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), translation=_translate)
    props = mod.HvrObjectProps(object_kind="table", object_name="orders", channel="sales_cdc", target_loc="tgt_dw", hub_name="prod_hub")

    spec = comp.get_asset_spec(props)

    assert spec.key == dg.AssetKey(["custom", "orders"])


def test_no_translation_configured_returns_the_base_spec_unchanged(mod):
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod))
    props = mod.HvrObjectProps(object_kind="table", object_name="orders", channel="sales_cdc", target_loc="tgt_dw", hub_name="prod_hub")

    spec = comp.get_asset_spec(props)

    assert spec.key == dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "tgt_dw", "orders"])
