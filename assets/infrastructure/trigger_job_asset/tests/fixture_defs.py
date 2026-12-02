import dagster as dg


@dg.asset
def a():
    return 1


@dg.asset(deps=[a])
def b():
    return 2


@dg.asset
def boom():
    raise ValueError("deliberate failure for a test")


@dg.asset
def slow():
    import time
    # Long enough that wait=False's own subprocess-launch overhead (observed up to ~1.5s on a
    # loaded shared CI runner) can never be mistaken for having waited on this sleep -- a 1s
    # sleep left too little headroom against that overhead and made the wait=False timing
    # assertion genuinely flaky (confirmed via a real CI failure, not theorized).
    time.sleep(5)
    return 1


named_job = dg.define_asset_job(name="named_job", selection=dg.AssetSelection.assets(a, b))
slow_job = dg.define_asset_job(name="slow_job", selection=dg.AssetSelection.assets(slow))

defs = dg.Definitions(assets=[a, b, boom, slow], jobs=[named_job, slow_job])
