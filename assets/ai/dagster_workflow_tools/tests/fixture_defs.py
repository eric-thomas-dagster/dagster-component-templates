import dagster as dg


@dg.asset(owners=["owner@co.com"])
def a():
    return 1


@dg.asset(deps=[a])
def b():
    return 2


@dg.asset
def boom():
    raise ValueError("deliberate failure for a test")


named_job = dg.define_asset_job(name="named_job", selection=dg.AssetSelection.assets(a, b))
unowned_job = dg.define_asset_job(name="unowned_job", selection=dg.AssetSelection.assets(boom))

defs = dg.Definitions(assets=[a, b, boom], jobs=[named_job, unowned_job])


@dg.asset
def helper(context):
    """An agent: it answers what it is asked."""
    asked = context.run.tags["agentic/input"]
    text = f"You asked: {asked}" + (" And so on." * 400 if "long" in asked else "")
    return dg.Output({"text": text}, metadata={"helper__text": dg.MetadataValue.md(text[:2000])})


@dg.asset
def broken_helper():
    raise ValueError("the shop is closed")


defs = dg.Definitions(assets=[a, b, boom, helper, broken_helper], jobs=[named_job, unowned_job])
