"""Partition fields (incl. partition_rows: a RunMyJobs loop over a table of program + variant rows feeding
SAP_AbapRun), continue_on_failure + failure_check. Uses the strict XBP fake from the main test module."""
import dagster as dg
import pytest

from .conftest import load_component_module
from .test_sap_job_trigger_asset import FakeRFCConnection, FakeRFCResource


@pytest.fixture()
def mod(monkeypatch):
    m = load_component_module()
    monkeypatch.setattr(m.time, "sleep", lambda s: None)
    return m


def _conn(status="F"):
    return FakeRFCConnection({
        "BAPI_XMI_LOGON": {"RETURN": {"TYPE": "S"}},
        "BAPI_XBP_JOB_OPEN": {"JOBCOUNT": "00000042", "RETURN": {"TYPE": "S"}},
        "BAPI_XBP_JOB_ADD_ABAP_STEP": {"RETURN": {"TYPE": "S"}},
        "BAPI_XBP_JOB_CLOSE": {"RETURN": {"TYPE": "S"}},
        "BAPI_XBP_JOB_START_IMMEDIATELY": {"RETURN": {"TYPE": "S"}},
        "BAPI_XBP_JOB_STATUS_GET": {"STATUS": status},
        "BAPI_XBP_JOB_JOBLOG_READ": {"JOB_PROTOCOL": [{"MESSAGE": "Job cancelled"}]},
        "BAPI_XMI_CLOSE": {"RETURN": {"TYPE": "S"}},
    })


LOOP_YAML = (
    "asset_key: sap/loop_abap\n"
    "sap_rfc_resource_key: sap_ecc\n"
    "target_type: background_job\n"
    "job_name: 'LOOP_{partition.abap}'\n"
    "program_name: '{partition.abap}'\n"
    "variant_name: '{partition.variant}'\n"
    "poll_interval_seconds: 0.001\n"
    "timeout_seconds: 1\n"
    "partition_rows:\n"
    "  - {key: '1', abap: RSPARAM, variant: V_ONE}\n"
    "  - {key: '2', abap: RSUSR000, variant: V_TWO}\n"
    "  - {key: '3', abap: RSBDCOS0, variant: V_THREE}\n"
    "  - {key: '4', abap: RSPO0041, variant: V_FOUR}\n"
    "  - {key: '5', abap: RSBTCDEL2, variant: V_FIVE}\n"
)


def test_partition_rows_run_the_rows_program_with_its_variant(mod):
    comp = mod.SapJobTriggerAssetComponent.resolve_from_yaml(LOOP_YAML)
    (asset_def,) = comp.build_defs(context=None).assets
    assert asset_def.partitions_def.get_partition_keys() == ["1", "2", "3", "4", "5"]
    conn = _conn()
    result = dg.materialize([asset_def], resources={"sap_ecc": FakeRFCResource(conn)}, partition_key="3")
    assert result.success
    calls = dict((name, kw) for name, kw in conn.calls)
    assert calls["BAPI_XBP_JOB_OPEN"]["JOBNAME"] == "LOOP_RSBDCOS0"
    assert calls["BAPI_XBP_JOB_ADD_ABAP_STEP"]["ABAP_PROGRAM_NAME"] == "RSBDCOS0"
    assert calls["BAPI_XBP_JOB_ADD_ABAP_STEP"]["ABAP_VARIANT_NAME"] == "V_THREE"
    assert calls["BAPI_XBP_JOB_STATUS_GET"]["JOBNAME"] == "LOOP_RSBDCOS0"
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/job_name"].value == "LOOP_RSBDCOS0"


def test_partition_rows_dry_run_shows_the_rendered_names(mod):
    comp = mod.SapJobTriggerAssetComponent.resolve_from_yaml(LOOP_YAML + "dry_run: true\n")
    (asset_def,) = comp.build_defs(context=None).assets
    result = dg.materialize([asset_def], partition_key="5")
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/program_name"].value == "RSBTCDEL2" and md["sap/variant_name"].value == "V_FIVE"


def test_daily_partition_key_substituted_into_variant(mod):
    comp = mod.SapJobTriggerAssetComponent(
        asset_key="sap/daily", sap_rfc_resource_key="sap_ecc", target_type="background_job",
        job_name="ZDAILY", program_name="ZPROG", variant_name="V_{partition_key}",
        partition_type="daily", partition_start="2026-01-01", poll_interval_seconds=0.001, timeout_seconds=1,
    )
    (asset_def,) = comp.build_defs(context=None).assets
    assert isinstance(asset_def.partitions_def, dg.DailyPartitionsDefinition)
    conn = _conn()
    assert dg.materialize([asset_def], resources={"sap_ecc": FakeRFCResource(conn)}, partition_key="2026-01-03").success
    assert dict(conn.calls)["BAPI_XBP_JOB_ADD_ABAP_STEP"]["ABAP_VARIANT_NAME"] == "V_2026-01-03"


def test_unpartitioned_by_default(mod):
    comp = mod.SapJobTriggerAssetComponent(asset_key="a", sap_rfc_resource_key="sap_ecc", job_name="J", program_name="{partition_key}")
    assert comp.build_defs(context=None).assets[0].partitions_def is None


def test_continue_on_failure_materializes_and_failure_check_warns(mod):
    comp = mod.SapJobTriggerAssetComponent(
        asset_key="sap/flaky", sap_rfc_resource_key="sap_ecc", job_name="ZJ", program_name="ZP",
        poll_interval_seconds=0.001, timeout_seconds=1, continue_on_failure=True, failure_check="warn",
    )
    defs = comp.build_defs(context=None)
    result = dg.materialize([*defs.assets, *defs.asset_checks], resources={"sap_ecc": FakeRFCResource(_conn(status="A"))},
                            instance=dg.DagsterInstance.ephemeral())
    assert result.success
    md = result.asset_materializations_for_node(defs.assets[0].op.name)[0].metadata
    assert md["failed"].value is True and "Job cancelled" in md["failure_reason"].value
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.check_name == "tolerated_failure" and not evaluation.passed
    assert evaluation.severity == dg.AssetCheckSeverity.WARN


def test_failure_fails_by_default(mod):
    comp = mod.SapJobTriggerAssetComponent(asset_key="sap/f", sap_rfc_resource_key="sap_ecc", job_name="ZJ", program_name="ZP",
                                           poll_interval_seconds=0.001, timeout_seconds=1)
    defs = comp.build_defs(context=None)
    assert not defs.asset_checks
    result = dg.materialize(defs.assets, resources={"sap_ecc": FakeRFCResource(_conn(status="A"))}, raise_on_error=False)
    assert not result.success
