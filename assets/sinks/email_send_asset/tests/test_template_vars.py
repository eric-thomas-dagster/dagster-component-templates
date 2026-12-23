"""template_vars: the run's partition / run context in subject, body and attachment paths. The email asset
itself is unpartitioned; inside a partitioned run (a daily job downstream of daily assets) it gets that
run's partition. Only the registered SMTP resource's send_email is faked."""
import dagster as dg

from .conftest import load_component_module


class FakeSmtpResource:
    def __init__(self):
        self.calls = []

    def send_email(self, **kwargs):
        self.calls.append(kwargs)


@dg.asset(partitions_def=dg.DailyPartitionsDefinition(start_date="2026-01-01"))
def daily_load():
    return 1


def _send(partition_key=None, **attrs):
    mod = load_component_module()
    component = mod.EmailSendAssetComponent(
        asset_key="notify", resource_key="smtp_resource", to=["ops@example.com"], deps=["daily_load"], **attrs)
    smtp = FakeSmtpResource()
    assets = [daily_load, *component.build_defs(context=None).assets] if partition_key else component.build_defs(context=None).assets
    result = dg.materialize(assets, resources={"smtp_resource": smtp, "io_manager": dg.InMemoryIOManager()},
                            partition_key=partition_key, raise_on_error=False)
    return result, smtp


def test_subject_and_body_get_ds_from_the_partitioned_run(tmp_path):
    report = tmp_path / "report_20260103.csv"
    report.write_text("a,b\n", encoding="utf-8")
    result, smtp = _send(
        "2026-01-03", template_vars=True, subject="Load {ds} done", body="Run {run_id}: {partition_key} ({ds_nodash})",
        attachment_paths=[str(tmp_path / "report_{ds_nodash}.csv")],
    )
    assert result.success
    (call,) = smtp.calls
    assert call["subject"] == "Load 2026-01-03 done"
    assert call["body"] == f"Run {result.run_id}: 2026-01-03 (20260103)"
    assert call["attachments"][0][0] == "report_20260103.csv"


def test_off_by_default_subject_is_sent_as_written():
    result, smtp = _send("2026-01-03", subject="Load {ds} done", body="b")
    assert result.success and smtp.calls[0]["subject"] == "Load {ds} done"


def test_unpartitioned_run_uses_the_schedule_tick():
    mod = load_component_module()
    component = mod.EmailSendAssetComponent(
        asset_key="notify", resource_key="smtp_resource", to=["ops@example.com"], template_vars=True,
        subject="Daily {ds}", body="b")
    smtp = FakeSmtpResource()
    assert dg.materialize(component.build_defs(context=None).assets, resources={"smtp_resource": smtp},
                          tags={"dagster/scheduled_execution_time": "2026-03-09T07:00:00+00:00"}).success
    assert smtp.calls[0]["subject"] == "Daily 2026-03-09"
