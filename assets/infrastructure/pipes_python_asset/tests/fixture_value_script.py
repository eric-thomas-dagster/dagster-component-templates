"""Pipes script for the value_from_custom_message / upstream_asset_keys tests."""
from dagster_pipes import open_dagster_pipes

with open_dagster_pipes() as context:
    rows = context.extras["inputs"]["raw/orders"]
    total = sum(r["qty"] for r in rows) * context.extras.get("price", 1)
    context.report_asset_materialization(metadata={"total": total, "rows": len(rows)})
    context.report_custom_message({"total": total})
