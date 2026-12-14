"""priority (X-Priority / Importance headers via custom_headers), partition_rows ({partition.<column>} in
the email fields), continue_on_failure + failure_check."""
import dagster as dg
import pytest

from .conftest import load_component_module


class FakeSmtpResource:
    """Same send_email signature as smtp_resource (custom_headers included)."""

    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def send_email(self, to, subject, body="", from_addr="", cc=None, bcc=None, html_body=None,
                   reply_to=None, attachments=None, custom_headers=None, mime_subtype=None, timeout_seconds=30):
        if self.fail:
            raise ConnectionRefusedError("smtp down")
        self.calls.append({"to": to, "subject": subject, "body": body, "cc": cc, "custom_headers": custom_headers})


class FakeSendGridResource:
    """sendgrid_resource's signature: no custom_headers."""

    def __init__(self):
        self.calls = []

    def send_email(self, to, subject, body="", from_addr="", cc=None, bcc=None, html_body=None, reply_to=None, attachments=None):
        self.calls.append({"to": to, "subject": subject})


@pytest.fixture()
def mod():
    return load_component_module()


def _run(component, resource, **kw):
    defs = component.build_defs(context=None)
    return dg.materialize([*defs.assets, *(defs.asset_checks or [])], resources={component.resource_key: resource},
                          instance=dg.DagsterInstance.ephemeral(), **kw), defs


@pytest.mark.parametrize("priority,expected", [
    ("high", {"X-Priority": "1 (Highest)", "X-MSMail-Priority": "High", "Importance": "High"}),
    ("low", {"X-Priority": "5 (Lowest)", "X-MSMail-Priority": "Low", "Importance": "Low"}),
    ("normal", None),
])
def test_priority_sets_headers(mod, priority, expected):
    smtp = FakeSmtpResource()
    comp = mod.EmailSendAssetComponent(asset_key="n", resource_key="smtp_resource", to=["a@b.c"], subject="s", body="b", priority=priority)
    result, _ = _run(comp, smtp)
    assert result.success
    assert smtp.calls[0]["custom_headers"] == expected


def test_priority_on_a_resource_without_custom_headers_warns_and_records(mod):
    sg = FakeSendGridResource()
    comp = mod.EmailSendAssetComponent(asset_key="n", provider="sendgrid", resource_key="sendgrid_resource",
                                       from_addr="x@y.z", to=["a@b.c"], subject="s", body="b", priority="high")
    result, _ = _run(comp, sg)
    assert result.success and len(sg.calls) == 1
    md = result.asset_materializations_for_node("n")[0].metadata
    assert md["priority"].value == "high"
    assert md["priority_applied"].value is False


def test_partition_rows_fill_email_fields(mod):
    smtp = FakeSmtpResource()
    comp = mod.EmailSendAssetComponent.resolve_from_yaml(
        "asset_key: notify\n"
        "resource_key: smtp_resource\n"
        "to: ['{partition.owner}@example.com']\n"
        "subject: 'Run {partition.abap} ({partition.key})'\n"
        "body: 'variant {partition.variant}'\n"
        "partition_rows:\n"
        "  - {key: '1', abap: ZPROG1, variant: V1, owner: ann}\n"
        "  - {key: '2', abap: ZPROG2, variant: V2, owner: bob}\n"
    )
    result, defs = _run(comp, smtp, partition_key="2")
    assert result.success
    assert defs.assets[0].partitions_def.get_partition_keys() == ["1", "2"]
    assert smtp.calls == [{"to": "bob@example.com", "subject": "Run ZPROG2 (2)", "body": "variant V2", "cc": None, "custom_headers": None}]


def test_continue_on_failure_materializes_and_failure_check_warns(mod):
    comp = mod.EmailSendAssetComponent(asset_key="n", resource_key="smtp_resource", to=["a@b.c"], subject="s", body="b",
                                       continue_on_failure=True, failure_check="warn")
    result, _ = _run(comp, FakeSmtpResource(fail=True))
    assert result.success
    md = result.asset_materializations_for_node("n")[0].metadata
    assert md["failed"].value is True and "smtp down" in md["failure_reason"].value
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.check_name == "tolerated_failure" and not evaluation.passed
    assert evaluation.severity == dg.AssetCheckSeverity.WARN


def test_failure_fails_by_default(mod):
    comp = mod.EmailSendAssetComponent(asset_key="n", resource_key="smtp_resource", to=["a@b.c"], subject="s", body="b")
    result, defs = _run(comp, FakeSmtpResource(fail=True), raise_on_error=False)
    assert not result.success
    assert not defs.asset_checks
