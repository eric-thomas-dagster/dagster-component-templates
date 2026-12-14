"""Synapse names with spaces (and other characters Dagster rejects in a name) give valid asset keys,
and a declared notebook / Spark job can name its own asset key."""
import types

import dagster as dg

from .conftest import load_component_module

mod = load_component_module()
AzureSynapseComponent = mod.AzureSynapseComponent
SynapseNotebookDeclaration = mod.SynapseNotebookDeclaration
SynapseSparkJobDeclaration = mod.SynapseSparkJobDeclaration


def _component(**overrides):
    attrs = dict(subscription_id="sub", resource_group_name="rg", workspace_name="ws", import_pipelines=False)
    attrs.update(overrides)
    return AzureSynapseComponent(**attrs)


def test_names_with_spaces_are_sanitized_and_definitions_load():
    comp = _component(
        import_spark_jobs=True, import_notebooks=True,
        notebooks=[SynapseNotebookDeclaration(name="Transform Sales"), SynapseNotebookDeclaration(name="scoring")],
        spark_jobs=[SynapseSparkJobDeclaration(name="Load (daily)"), SynapseSparkJobDeclaration(name="etl-job.v2")],
    )
    defs = comp.build_defs(context=None)
    keys = {a.key for a in defs.assets}
    assert dg.AssetKey(["synapse_notebook_Transform_Sales"]) in keys
    assert dg.AssetKey(["synapse_spark_job_Load__daily_"]) in keys
    # names that were already valid keep their key
    assert dg.AssetKey(["synapse_notebook_scoring"]) in keys
    assert dg.AssetKey(["synapse_spark_job_etl-job.v2"]) in keys
    dg.Definitions(assets=list(defs.assets)).get_repository_def()  # loads: no invalid names
    nb = next(a for a in defs.assets if a.key == dg.AssetKey(["synapse_notebook_Transform_Sales"]))
    assert nb.specs_by_key[nb.key].metadata["notebook_name"] == "Transform Sales"


def test_declared_asset_key_wins():
    comp = _component(
        import_spark_jobs=True, import_notebooks=True,
        notebooks=[SynapseNotebookDeclaration(name="Transform Sales", asset_key="synapse/transform_sales")],
        spark_jobs=[SynapseSparkJobDeclaration(name="Load daily", asset_key="load_daily")],
    )
    keys = {a.key for a in comp.build_defs(context=None).assets}
    assert dg.AssetKey(["synapse", "transform_sales"]) in keys
    assert dg.AssetKey(["load_daily"]) in keys


def test_asset_overrides_match_the_sanitized_or_the_raw_key():
    comp = _component(
        import_notebooks=True,
        notebooks=[SynapseNotebookDeclaration(name="Transform Sales"), SynapseNotebookDeclaration(name="Score It")],
        asset_overrides={
            "synapse_notebook_Transform_Sales": mod.AssetOverride(depends_on=["raw_sales"]),
            "synapse_notebook_Score It": mod.AssetOverride(depends_on=["features"]),
        },
    )
    defs = comp.build_defs(context=None)
    by_key = {a.key: a for a in defs.assets}
    a = by_key[dg.AssetKey(["synapse_notebook_Transform_Sales"])]
    assert dg.AssetKey(["raw_sales"]) in a.dependency_keys
    b = by_key[dg.AssetKey(["synapse_notebook_Score_It"])]
    assert dg.AssetKey(["features"]) in b.dependency_keys


def test_sanitize_helper():
    assert mod._synapse_asset_key("synapse_pipeline_", "orders_load") == "synapse_pipeline_orders_load"
    assert mod._synapse_asset_key("synapse_pipeline_", "Copy Sales & Co") == "synapse_pipeline_Copy_Sales___Co"
