"""copy_job: run a template job by copying it (BAPI_XBP_JOB_COPY) and starting the copy. Same strict
fake RFC connection as the main test module, extended with BAPI_XBP_JOB_COPY's documented XBP
parameters (SOURCE_JOBNAME, SOURCE_JOBCOUNT, EXTERNAL_USER_NAME required; TARGET_JOBNAME,
STEP_NUMBER optional; exports TARGET_JOBCOUNT)."""
import pytest

from . import test_sap_job_trigger_asset as base
from .test_sap_job_trigger_asset import FakeRFCConnection, FakeRFCResource, _make_component, _materialize, mod  # noqa: F401


@pytest.fixture(autouse=True)
def _xbp_copy_documented(monkeypatch):
    monkeypatch.setitem(base.XBP_DOCUMENTED, "BAPI_XBP_JOB_COPY", {
        "SOURCE_JOBNAME", "SOURCE_JOBCOUNT", "TARGET_JOBNAME", "EXTERNAL_USER_NAME", "STEP_NUMBER",
    })
    monkeypatch.setitem(base.XBP_REQUIRED, "BAPI_XBP_JOB_COPY", {"SOURCE_JOBNAME", "SOURCE_JOBCOUNT", "EXTERNAL_USER_NAME"})


def _conn(status="F"):
    return FakeRFCConnection({
        "BAPI_XMI_LOGON": {"RETURN": {"TYPE": "S"}},
        "BAPI_XBP_JOB_COPY": {"TARGET_JOBCOUNT": "55555555", "RETURN": {"TYPE": "S"}},
        "BAPI_XBP_JOB_START_IMMEDIATELY": {"RETURN": {"TYPE": "S"}},
        "BAPI_XBP_JOB_STATUS_GET": [{"STATUS": "R"}, {"STATUS": status}],
        "BAPI_XBP_JOB_JOBLOG_READ": {"JOB_PROTOCOL": [{"MESSAGE": "boom"}]},
        "BAPI_XMI_CLOSE": {"RETURN": {"TYPE": "S"}},
    })


def test_copy_job_copies_the_template_and_starts_the_copy(mod, monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    conn = _conn()
    component = _make_component(mod, program_name=None, job_count="12345678", copy_job=True)
    result, asset_def = _materialize(component, FakeRFCResource(conn))
    assert result.success
    names = [c[0] for c in conn.calls]
    assert names == [
        "BAPI_XMI_LOGON", "BAPI_XBP_JOB_COPY", "BAPI_XBP_JOB_START_IMMEDIATELY",
        "BAPI_XBP_JOB_STATUS_GET", "BAPI_XBP_JOB_STATUS_GET", "BAPI_XMI_CLOSE",
    ]
    assert conn.calls[1][1] == {"SOURCE_JOBNAME": "ZNIGHTLY_CLOSE", "SOURCE_JOBCOUNT": "12345678", "EXTERNAL_USER_NAME": "DAGSTER"}
    assert conn.calls[2][1]["JOBCOUNT"] == "55555555"  # the copy, never the template
    assert all(c[1].get("JOBCOUNT") != "12345678" for c in conn.calls[2:])
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/run_id"].value == "55555555"


def test_copy_job_with_target_job_name_polls_the_copy_name(mod, monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    conn = _conn()
    component = _make_component(mod, program_name=None, job_count="1", copy_job=True, copy_target_job_name="ZCOPY")
    result, asset_def = _materialize(component, FakeRFCResource(conn))
    assert result.success
    assert conn.calls[1][1]["TARGET_JOBNAME"] == "ZCOPY"
    assert {c[1]["JOBNAME"] for c in conn.calls[2:5]} == {"ZCOPY"}
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/job_name"].value == "ZCOPY"


def test_copy_job_failure_reads_the_copy_joblog(mod, monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    conn = _conn(status="A")
    component = _make_component(mod, program_name=None, job_count="1", copy_job=True)
    asset_def = component.build_defs(context=None).assets[0]
    import dagster as dg
    result = dg.materialize([asset_def], resources={"sap_ecc": FakeRFCResource(conn)}, raise_on_error=False)
    assert not result.success
    log_call = [c for c in conn.calls if c[0] == "BAPI_XBP_JOB_JOBLOG_READ"][0]
    assert log_call[1]["JOBCOUNT"] == "55555555"


def test_copy_job_requires_job_count(mod):
    with pytest.raises(Exception, match="copy_job requires job_count"):
        _make_component(mod, copy_job=True)


def test_copy_job_off_by_default_starts_job_count_directly(mod, monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    conn = _conn()
    component = _make_component(mod, program_name=None, job_count="12345678")
    result, _ = _materialize(component, FakeRFCResource(conn))
    assert result.success
    assert "BAPI_XBP_JOB_COPY" not in [c[0] for c in conn.calls]
