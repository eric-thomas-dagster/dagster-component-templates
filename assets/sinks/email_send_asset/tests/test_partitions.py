"""Partition fields on email_send_asset: the asset can itself be ds-partitioned, so a partitioned
job made only of unpartitioned-by-nature components (email, dbt, trigger) can still keep a ds partition."""
import dagster as dg

from .conftest import load_component_module


class FakeSmtpResource:
    def __init__(self):
        self.calls = []

    def send_email(self, **kwargs):
        self.calls.append(kwargs)


def test_own_daily_partition_feeds_template_vars():
    mod = load_component_module()
    component = mod.EmailSendAssetComponent(
        asset_key="notify", resource_key="smtp_resource", to=["ops@example.com"], template_vars=True,
        partition_type="daily", partition_start="2026-01-01", subject="Load {ds} at {data_interval_end:%Y%m%d}", body="b")
    (asset_def,) = component.build_defs(context=None).assets
    assert isinstance(asset_def.partitions_def, dg.DailyPartitionsDefinition)
    smtp = FakeSmtpResource()
    job = dg.define_asset_job("j", partitions_def=asset_def.partitions_def)
    defs = dg.Definitions(assets=[asset_def], jobs=[job], resources={"smtp_resource": smtp})
    result = defs.resolve_job_def("j").execute_in_process(partition_key="2026-01-03")
    assert result.success
    assert smtp.calls[0]["subject"] == "Load 2026-01-03 at 20260104"


def test_unpartitioned_by_default():
    mod = load_component_module()
    component = mod.EmailSendAssetComponent(asset_key="n", resource_key="smtp_resource", to=["a@b.c"], subject="s", body="b")
    assert component.build_defs(context=None).assets[0].partitions_def is None
