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


class LoadConf(dg.Config):
    table: str
    day: str = ""


@dg.asset
def conf_reader(context, config: LoadConf):
    """A target that reads Airflow's dag_run.conf as its config (trigger_job_asset conf / conf_to)."""
    context.add_output_metadata({"table": config.table, "day": config.day})
    return 1


named_job = dg.define_asset_job(name="named_job", selection=dg.AssetSelection.assets(a, b))
slow_job = dg.define_asset_job(name="slow_job", selection=dg.AssetSelection.assets(slow))

conf_job = dg.define_asset_job(name="conf_job", selection=dg.AssetSelection.assets(conf_reader))

defs = dg.Definitions(assets=[a, b, boom, slow, conf_reader], jobs=[named_job, slow_job, conf_job])
