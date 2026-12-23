"""Control-M SAP asks S1-S7: job_count_selector, several steps (ABAP / external program / external
command), variant_parameters, start after an SAP event, raise / watch events, monitor an existing job,
process-chain restart, job log / spool copies and spawned-job detection.

Same strict fake RFC connection as the main module. The parameter names added here for the XBP
calls these modes use (BAPI_XBP_JOB_SELECT, _ADD_EXT_STEP, _VARIANT_CHANGE, _EVENT_RAISE,
_JOB_HEADER_MODIFY, _JOB_CHILDREN_GET, _JOB_SPOOLLIST_READ, _BTC_EVTHISTORY_GET) are the names the
component sends, written from SAP's XBP function list and third-party catalogs -- NOT checked against
SE37 on a live system. The tests pin what is sent; they do not prove SAP accepts it.
"""
import pytest

from . import test_sap_job_trigger_asset as base
from .test_sap_job_trigger_asset import FakeRFCConnection, FakeRFCResource, _make_component, _materialize, mod  # noqa: F401

EXTRA = {
    "BAPI_XBP_JOB_COPY": {"SOURCE_JOBNAME", "SOURCE_JOBCOUNT", "TARGET_JOBNAME", "EXTERNAL_USER_NAME", "STEP_NUMBER"},
    "BAPI_XBP_JOB_SELECT": {"JOB_SELECT_PARAM", "EXTERNAL_USER_NAME"},
    "BAPI_XBP_JOB_ADD_EXT_STEP": {
        "JOBNAME", "JOBCOUNT", "EXTERNAL_USER_NAME", "EXT_PROGRAM_NAME", "EXT_PROGRAM_PARAMETERS",
        "EXT_COMMAND_NAME", "EXT_COMMAND_PARAMETERS", "OPERATING_SYSTEM", "TARGET_HOST", "WAIT_FOR_TERMINATION",
    },
    "BAPI_XBP_VARIANT_CHANGE": {"ABAP_PROGRAM_NAME", "ABAP_VARIANT_NAME", "EXTERNAL_USER_NAME", "SELINFO"},
    "BAPI_XBP_EVENT_RAISE": {"EVENTID", "EVENTPARM", "EXTERNAL_USER_NAME"},
    "BAPI_XBP_JOB_HEADER_MODIFY": {"JOBNAME", "JOBCOUNT", "EXTERNAL_USER_NAME", "JOB_HEADER"},
    "BAPI_XBP_JOB_CHILDREN_GET": {"JOBNAME", "JOBCOUNT", "EXTERNAL_USER_NAME"},
    "BAPI_XBP_JOB_SPOOLLIST_READ": {"JOBNAME", "JOBCOUNT", "EXTERNAL_USER_NAME", "STEP_NUMBER"},
    "BAPI_XBP_BTC_EVTHISTORY_GET": {"EXTERNAL_USER_NAME"},
}

OK = {"RETURN": {"TYPE": "S"}}


@pytest.fixture(autouse=True)
def _documented(monkeypatch, mod):
    for name, params in EXTRA.items():
        monkeypatch.setitem(base.XBP_DOCUMENTED, name, params)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)


def _conn(**extra):
    responses = {
        "BAPI_XMI_LOGON": OK,
        "BAPI_XBP_JOB_OPEN": {"JOBCOUNT": "11110000", **OK},
        "BAPI_XBP_JOB_ADD_ABAP_STEP": OK,
        "BAPI_XBP_JOB_ADD_EXT_STEP": OK,
        "BAPI_XBP_JOB_CLOSE": OK,
        "BAPI_XBP_JOB_START_IMMEDIATELY": OK,
        "BAPI_XBP_JOB_STATUS_GET": [{"STATUS": "R"}, {"STATUS": "F"}],
        "BAPI_XBP_JOB_JOBLOG_READ": {"JOB_PROTOCOL": [{"MESSAGE": "Job started"}, {"MESSAGE": "Job finished"}]},
        "BAPI_XMI_CLOSE": OK,
    }
    responses.update(extra)
    return FakeRFCConnection(responses)


def _names(conn):
    return [c[0] for c in conn.calls]


def _kwargs(conn, name):
    return [c[1] for c in conn.calls if c[0] == name]


SELECTED = {"SELECTED_JOBS": [
    {"JOBNAME": "ZCLOSE", "JOBCOUNT": "20000002", "STATUS": "P"},
    {"JOBNAME": "ZCLOSE", "JOBCOUNT": "10000001", "STATUS": "P"},
    {"JOBNAME": "ZCLOSE", "JOBCOUNT": "30000003", "STATUS": "F"},
], **OK}


# --- S1: job_count_selector ---------------------------------------------------------------------

@pytest.mark.parametrize("selector, expected", [
    ("first_scheduled", "10000001"), ("last_scheduled", "20000002"), ("first", "10000001"), ("last", "30000003"),
])
def test_job_count_selector_resolves_the_count_by_name(mod, selector, expected):
    conn = _conn(BAPI_XBP_JOB_SELECT=SELECTED)
    comp = _make_component(mod, job_name="ZCLOSE", program_name=None, job_count_selector=selector)
    result, asset_def = _materialize(comp, FakeRFCResource(conn))
    assert result.success
    assert _kwargs(conn, "BAPI_XBP_JOB_START_IMMEDIATELY")[0]["JOBCOUNT"] == expected
    select = _kwargs(conn, "BAPI_XBP_JOB_SELECT")[0]["JOB_SELECT_PARAM"]
    assert select["JOBNAME"] == "ZCLOSE" and select["PRELIM"] == "X"
    assert ("FINISHED" in select) == (not selector.endswith("_scheduled"))


def test_job_count_selector_with_copy_job_copies_the_resolved_job(mod):
    conn = _conn(BAPI_XBP_JOB_SELECT=SELECTED, BAPI_XBP_JOB_COPY={"TARGET_JOBCOUNT": "99990000", **OK})
    comp = _make_component(mod, job_name="ZCLOSE", program_name=None, job_count_selector="last_scheduled", copy_job=True)
    result, _ = _materialize(comp, FakeRFCResource(conn))
    assert result.success
    assert _kwargs(conn, "BAPI_XBP_JOB_COPY")[0]["SOURCE_JOBCOUNT"] == "20000002"
    assert _kwargs(conn, "BAPI_XBP_JOB_START_IMMEDIATELY")[0]["JOBCOUNT"] == "99990000"


def test_job_count_selector_with_no_match_fails_clearly(mod):
    conn = _conn(BAPI_XBP_JOB_SELECT={"SELECTED_JOBS": [], **OK})
    comp = _make_component(mod, job_name="ZCLOSE", program_name=None, job_count_selector="first_scheduled")
    with pytest.raises(Exception, match="found no scheduled job named 'ZCLOSE'"):
        _materialize(comp, FakeRFCResource(conn))


# --- S2: several steps ---------------------------------------------------------------------------

def test_steps_add_abap_external_program_and_external_command_in_order(mod):
    conn = _conn()
    comp = _make_component(mod, program_name=None, steps=[
        {"type": "abap", "program": "RSPARAM", "variant": "V1"},
        {"type": "external_program", "program": "/usr/bin/cleanup.sh", "parameters": "-v", "target_host": "app01"},
        {"type": "external_command", "command": "ZLIST_FILES", "parameters": "/tmp", "operating_system": "UNIX"},
    ])
    result, _ = _materialize(comp, FakeRFCResource(conn))
    assert result.success
    assert _names(conn)[:6] == [
        "BAPI_XMI_LOGON", "BAPI_XBP_JOB_OPEN", "BAPI_XBP_JOB_ADD_ABAP_STEP", "BAPI_XBP_JOB_ADD_EXT_STEP",
        "BAPI_XBP_JOB_ADD_EXT_STEP", "BAPI_XBP_JOB_CLOSE",
    ]
    prog, cmd = _kwargs(conn, "BAPI_XBP_JOB_ADD_EXT_STEP")
    assert prog["EXT_PROGRAM_NAME"] == "/usr/bin/cleanup.sh" and prog["TARGET_HOST"] == "app01" and prog["WAIT_FOR_TERMINATION"] == "X"
    assert cmd["EXT_COMMAND_NAME"] == "ZLIST_FILES" and cmd["OPERATING_SYSTEM"] == "UNIX"
    assert _kwargs(conn, "BAPI_XBP_JOB_ADD_ABAP_STEP")[0]["ABAP_VARIANT_NAME"] == "V1"


def test_step_params_override_a_parameter_name(mod, monkeypatch):
    monkeypatch.setitem(base.XBP_DOCUMENTED, "BAPI_XBP_JOB_ADD_EXT_STEP", EXTRA["BAPI_XBP_JOB_ADD_EXT_STEP"] | {"EXT_COMMAND_OS"})
    conn = _conn()
    comp = _make_component(mod, program_name=None, steps=[
        {"type": "external_command", "command": "ZCMD", "params": {"EXT_COMMAND_OS": "Windows NT"}},
    ])
    assert _materialize(comp, FakeRFCResource(conn))[0].success
    assert _kwargs(conn, "BAPI_XBP_JOB_ADD_EXT_STEP")[0]["EXT_COMMAND_OS"] == "Windows NT"


def test_steps_validation(mod):
    with pytest.raises(ValueError, match="program_name or steps, not both"):
        _make_component(mod, steps=[{"type": "abap", "program": "X"}])
    with pytest.raises(ValueError, match="steps\\[0\\].type"):
        _make_component(mod, program_name=None, steps=[{"type": "bogus", "program": "X"}])
    with pytest.raises(ValueError, match="requires command"):
        _make_component(mod, program_name=None, steps=[{"type": "external_command"}])


# --- S3: variant parameters ----------------------------------------------------------------------

def test_variant_parameters_change_the_variant_before_the_step(mod):
    conn = _conn(BAPI_XBP_VARIANT_CHANGE=OK)
    comp = _make_component(mod, variant_name="DAILY", variant_parameters={
        "P_BUKRS": "1000", "S_WERKS": ["W1", "W2"], "S_DATE": {"low": "20260101", "high": "20261231"},
    })
    assert _materialize(comp, FakeRFCResource(conn))[0].success
    names = _names(conn)
    assert names.index("BAPI_XBP_VARIANT_CHANGE") < names.index("BAPI_XBP_JOB_ADD_ABAP_STEP")
    change = _kwargs(conn, "BAPI_XBP_VARIANT_CHANGE")[0]
    assert change["ABAP_PROGRAM_NAME"] == "ZNIGHTLY_CLOSE_PROG" and change["ABAP_VARIANT_NAME"] == "DAILY"
    rows = change["SELINFO"]
    assert rows[0] == {"SELNAME": "P_BUKRS", "KIND": "P", "SIGN": "I", "OPTION": "EQ", "LOW": "1000", "HIGH": ""}
    assert [r["LOW"] for r in rows if r["SELNAME"] == "S_WERKS"] == ["W1", "W2"]
    assert rows[-1] == {"SELNAME": "S_DATE", "KIND": "S", "SIGN": "I", "OPTION": "BT", "LOW": "20260101", "HIGH": "20261231"}


def test_variant_parameters_take_the_partition_key(mod):
    conn = _conn(BAPI_XBP_VARIANT_CHANGE=OK)
    comp = _make_component(mod, variant_name="DAILY", variant_parameters={"P_DATE": "{partition_key}"},
                           partition_type="static", partition_values=["20261201", "20261202"])
    asset_def = comp.build_defs(context=None).assets[0]
    import dagster as dg
    result = dg.materialize([asset_def], resources={"sap_ecc": FakeRFCResource(conn)}, partition_key="20261202")
    assert result.success
    assert _kwargs(conn, "BAPI_XBP_VARIANT_CHANGE")[0]["SELINFO"][0]["LOW"] == "20261202"


def test_variant_parameters_need_a_variant(mod):
    with pytest.raises(ValueError, match="variant_parameters requires variant_name"):
        _make_component(mod, variant_parameters={"P": "1"})


# --- S4: start after an event; raise / watch events -----------------------------------------------

def test_after_event_releases_the_job_on_the_event_instead_of_starting_it(mod):
    conn = _conn(BAPI_XBP_JOB_HEADER_MODIFY=OK)
    comp = _make_component(mod, start_condition="after_event", start_event_id="Z_GL_READY", start_event_param="1000")
    assert _materialize(comp, FakeRFCResource(conn))[0].success
    assert "BAPI_XBP_JOB_START_IMMEDIATELY" not in _names(conn)
    header = _kwargs(conn, "BAPI_XBP_JOB_HEADER_MODIFY")[0]
    assert header["JOB_HEADER"] == {"EVENTID": "Z_GL_READY", "EVENTPARM": "1000"} and header["JOBCOUNT"] == "11110000"


def test_raise_event_raises_and_materializes(mod):
    conn = _conn(BAPI_XBP_EVENT_RAISE=OK)
    comp = _make_component(mod, job_name=None, program_name=None, operation="raise_event", event_id="Z_GO", event_param="P1")
    result, asset_def = _materialize(comp, FakeRFCResource(conn))
    assert result.success
    assert _names(conn) == ["BAPI_XMI_LOGON", "BAPI_XBP_EVENT_RAISE", "BAPI_XMI_CLOSE"]
    assert _kwargs(conn, "BAPI_XBP_EVENT_RAISE")[0] == {"EVENTID": "Z_GO", "EVENTPARM": "P1", "EXTERNAL_USER_NAME": "DAGSTER"}
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/operation"].value == "raise_event"


def test_watch_event_waits_for_a_new_matching_event(mod):
    old = {"EVENTID": "Z_GO", "EVENTPARM": "P1", "EVTGUID": "a"}
    other = {"EVENTID": "Z_OTHER", "EVENTPARM": "P1", "EVTGUID": "b"}
    new = {"EVENTID": "Z_GO", "EVENTPARM": "P1", "EVTGUID": "c"}
    conn = _conn(BAPI_XBP_BTC_EVTHISTORY_GET=[
        {"EVENT_HISTORY": [old], **OK}, {"EVENT_HISTORY": [old, other], **OK}, {"EVENT_HISTORY": [old, other, new], **OK},
    ])
    comp = _make_component(mod, job_name=None, program_name=None, operation="watch_event", event_id="Z_GO", event_param="P1")
    result, asset_def = _materialize(comp, FakeRFCResource(conn))
    assert result.success
    assert _names(conn).count("BAPI_XBP_BTC_EVTHISTORY_GET") == 3
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/event"].value["EVTGUID"] == "c"


def test_watch_event_times_out(mod):
    conn = _conn(BAPI_XBP_BTC_EVTHISTORY_GET={"EVENT_HISTORY": [], **OK})
    comp = _make_component(mod, job_name=None, program_name=None, operation="watch_event", event_id="Z_GO", timeout_seconds=1)
    with pytest.raises(Exception, match="was not raised"):
        _materialize(comp, FakeRFCResource(conn))


def test_event_operations_need_event_id(mod):
    with pytest.raises(ValueError, match="requires event_id"):
        _make_component(mod, job_name=None, program_name=None, operation="raise_event")
    with pytest.raises(ValueError, match="requires start_event_id"):
        _make_component(mod, start_condition="after_event")


# --- S5: process chain restart ---------------------------------------------------------------------

def test_failed_chain_is_restarted_and_polled_again(mod):
    conn = FakeRFCConnection({
        "RSPC_API_CHAIN_START": {"E_LOGID": "LOG1"},
        "RSPC_API_CHAIN_GET_STATUS": [{"E_STATUS": "R"}, {"E_STATUS": "G"}],
        "RSPC_API_CHAIN_GET_LOG": {"E_T_LOG": [{"MESSAGE": "load failed"}]},
        "RSPC_API_CHAIN_RESTART": {},
    })
    comp = _make_component(mod, target_type="process_chain", job_name=None, program_name=None,
                           process_chain_id="ZCHAIN", restart_failed_chain_attempts=1)
    result, asset_def = _materialize(comp, FakeRFCResource(conn))
    assert result.success
    assert [c[1] for c in conn.calls if c[0] == "RSPC_API_CHAIN_RESTART"] == [{"I_CHAIN": "ZCHAIN", "I_LOGID": "LOG1"}]
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/restarts"].value == 1


def test_chain_failure_without_restart_attempts_fails_as_before(mod):
    conn = FakeRFCConnection({
        "RSPC_API_CHAIN_START": {"E_LOGID": "LOG1"},
        "RSPC_API_CHAIN_GET_STATUS": {"E_STATUS": "R"},
        "RSPC_API_CHAIN_GET_LOG": {"E_T_LOG": []},
    })
    comp = _make_component(mod, target_type="process_chain", job_name=None, program_name=None, process_chain_id="ZCHAIN")
    with pytest.raises(Exception, match="status=R"):
        _materialize(comp, FakeRFCResource(conn))
    assert "RSPC_API_CHAIN_RESTART" not in _names(conn)


# --- S6: job log / spool copies, spawned jobs --------------------------------------------------------

def test_job_log_and_spool_are_copied_after_success(mod, tmp_path):
    conn = _conn(BAPI_XBP_JOB_SPOOLLIST_READ={"SPOOL_LIST": [{"LINE": "Report line 1"}, {"LINE": "Report line 2"}], **OK})
    comp = _make_component(mod, job_log_to_run_log=True, job_log_path=str(tmp_path / "{job_name}_{job_count}.log"),
                           spool_path=str(tmp_path / "spool" / "{job_count}.txt"))
    result, asset_def = _materialize(comp, FakeRFCResource(conn))
    assert result.success
    assert (tmp_path / "ZNIGHTLY_CLOSE_11110000.log").read_text(encoding="utf-8") == "Job started\nJob finished"
    assert (tmp_path / "spool" / "11110000.txt").read_text(encoding="utf-8") == "Report line 1\nReport line 2"
    assert _kwargs(conn, "BAPI_XBP_JOB_SPOOLLIST_READ")[0]["STEP_NUMBER"] == 1


def test_spawned_jobs_are_waited_for_and_a_failed_child_fails_the_run(mod):
    conn = _conn(BAPI_XBP_JOB_CHILDREN_GET={"JOB_CHILDREN": [{"JOBNAME": "ZCHILD", "JOBCOUNT": "22220000"}], **OK})
    conn.responses["BAPI_XBP_JOB_STATUS_GET"] = [{"STATUS": "F"}, {"STATUS": "R"}, {"STATUS": "A"}]
    comp = _make_component(mod, wait_for_child_jobs=True)
    with pytest.raises(Exception, match="spawned job\\(s\\) failed: ZCHILD/22220000 status=A"):
        _materialize(comp, FakeRFCResource(conn))


def test_spawned_jobs_success_lists_them(mod):
    conn = _conn(BAPI_XBP_JOB_CHILDREN_GET={"JOB_CHILDREN": [{"JOBNAME": "ZCHILD", "JOBCOUNT": "22220000"}], **OK})
    conn.responses["BAPI_XBP_JOB_STATUS_GET"] = [{"STATUS": "F"}]
    comp = _make_component(mod, wait_for_child_jobs=True)
    result, asset_def = _materialize(comp, FakeRFCResource(conn))
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/child_jobs"].value == ["ZCHILD/22220000"]


# --- S7: monitor an existing job -------------------------------------------------------------------

def test_monitor_starts_nothing_and_polls_the_job(mod):
    conn = _conn()
    comp = _make_component(mod, program_name=None, job_count="44440000", operation="monitor")
    result, asset_def = _materialize(comp, FakeRFCResource(conn))
    assert result.success
    assert _names(conn) == ["BAPI_XMI_LOGON", "BAPI_XBP_JOB_STATUS_GET", "BAPI_XBP_JOB_STATUS_GET", "BAPI_XMI_CLOSE"]
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["sap/run_id"].value == "44440000" and md["sap/operation"].value == "monitor"


def test_monitor_needs_a_job_count(mod):
    with pytest.raises(ValueError, match="operation='monitor' requires job_count"):
        _make_component(mod, operation="monitor")


def test_dry_run_describes_the_new_modes_without_connecting(mod):
    comp = _make_component(mod, program_name=None, job_count_selector="last_scheduled", copy_job=True,
                           start_condition="after_event", start_event_id="Z_GO", dry_run=True)
    result, asset_def = _materialize(comp)
    assert result.success
