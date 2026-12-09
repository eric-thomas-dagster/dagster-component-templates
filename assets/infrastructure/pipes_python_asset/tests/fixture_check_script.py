"""A real dagster-pipes-aware script that reports its OWN check result via the real
report_asset_check protocol method, the same way a hand-written model script (not going
through callable_path's auto-generated wrapper) would."""
from dagster_pipes import open_dagster_pipes

with open_dagster_pipes() as pipes:
    rmse = pipes.extras.get("rmse", 0.0)
    pipes.report_asset_check(check_name="calibration_ok", passed=rmse < 0.5, metadata={"rmse": rmse})
    pipes.report_asset_materialization(metadata={"rmse": rmse, "partition_key": pipes.extras.get("partition_key")})
