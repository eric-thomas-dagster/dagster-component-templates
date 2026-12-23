"""Per-step timeout_seconds / retries / continue_on_failure, command-step interpreter / script /
fail_on_output_pattern, and the email and sap_job step types. Real subprocesses; SMTP and the SAP
RFC connection are faked (never a live service)."""
import contextlib
import shutil
import smtplib
import sys

import dagster as dg
import pytest

from .conftest import load_component_module

PY = sys.executable


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(component, **kw):
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], **kw), asset_def


def _step_results(result, asset_def):
    return result.asset_materializations_for_node(asset_def.op.name)[0].metadata["step_results"].value


def _failure_step_results(result):
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    return failure.event_specific_data.user_failure_data.metadata["step_results"].value


def _py_step(step_id, code, **extra):
    return {"id": step_id, "type": "command", "interpreter": "python", "command": code, **extra}


# --- per-step timeout ------------------------------------------------------------------------

def test_step_timeout_fails_on_step_2_keeping_step_1_output(mod):
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        _py_step("one", "print('step one done')"),
        _py_step("two", "import time; time.sleep(5)", timeout_seconds=1),
        _py_step("three", "print('never')"),
    ])
    result, _ = _materialize(component, raise_on_error=False)
    assert not result.success
    results = _failure_step_results(result)
    assert [r["id"] for r in results] == ["one", "two"]
    assert results[0]["status"] == "success" and results[0]["exit_code"] == 0
    assert results[1]["status"] == "failed" and results[1]["timed_out"] is True


def test_step_timeout_with_default_shell_sleep(mod):
    flavor, _ = mod._resolve_interpreter(None)
    if flavor != "bash":
        pytest.skip("no bash on this machine")
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        {"id": "one", "type": "command", "command": "echo one"},
        {"id": "two", "type": "command", "command": "sleep 5", "timeout_seconds": 1},
    ])
    result, _ = _materialize(component, raise_on_error=False)
    assert not result.success
    results = _failure_step_results(result)
    assert results[0]["status"] == "success"
    assert results[1]["timed_out"] is True


def test_python_step_timeout(mod):
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        {"id": "slow", "type": "python", "callable_path": "time:sleep", "args": [3], "timeout_seconds": 0.5},
    ])
    result, _ = _materialize(component, raise_on_error=False)
    assert not result.success
    assert _failure_step_results(result)[0]["timed_out"] is True


# --- retries ---------------------------------------------------------------------------------

def test_step_retries_until_success(mod, tmp_path):
    counter = tmp_path / "count.txt"
    code = (
        "import pathlib, sys; p = pathlib.Path(r'%s'); n = int(p.read_text()) + 1 if p.exists() else 1; "
        "p.write_text(str(n)); sys.exit(0 if n >= 3 else 1)" % counter
    )
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[_py_step("flaky", code, retries=2)])
    result, asset_def = _materialize(component)
    assert result.success
    assert counter.read_text(encoding="utf-8") == "3"
    assert _step_results(result, asset_def)[0]["attempts"] == 3


def test_step_retries_exhausted_fails(mod, tmp_path):
    counter = tmp_path / "count.txt"
    code = (
        "import pathlib, sys; p = pathlib.Path(r'%s'); n = int(p.read_text()) + 1 if p.exists() else 1; "
        "p.write_text(str(n)); sys.exit(1)" % counter
    )
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[_py_step("bad", code, retries=1)])
    result, _ = _materialize(component, raise_on_error=False)
    assert not result.success
    assert counter.read_text(encoding="utf-8") == "2"


# --- continue_on_failure ---------------------------------------------------------------------

def test_continue_on_failure_runs_the_next_step(mod, tmp_path):
    marker = tmp_path / "after.txt"
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        _py_step("bad", "import sys; sys.exit(3)", continue_on_failure=True),
        _py_step("after", f"open(r'{marker}', 'w').write('x')"),
    ])
    result, asset_def = _materialize(component)
    assert result.success
    assert marker.exists()
    results = _step_results(result, asset_def)
    assert results[0]["status"] == "failed" and results[0]["continued"] is True and results[0]["exit_code"] == 3
    assert results[1]["status"] == "success"
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["failed_steps"].value == ["bad"]


def test_no_failed_steps_metadata_when_all_succeed(mod):
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[_py_step("a", "print(1)")])
    result, asset_def = _materialize(component)
    assert "failed_steps" not in result.asset_materializations_for_node(asset_def.op.name)[0].metadata


@pytest.mark.parametrize("bad", [
    {"timeout_seconds": 0}, {"timeout_seconds": "x"}, {"retries": -1}, {"retries": 1.5},
    {"continue_on_failure": "yes"}, {"retry_delay_seconds": -2},
])
def test_common_step_options_validated(mod, bad):
    with pytest.raises(Exception):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=[_py_step("a", "print(1)", **bad)])


# --- command step: interpreter / script / fail_on_output_pattern ------------------------------

def test_command_step_perl_script(mod):
    if not shutil.which("perl"):
        pytest.skip("perl is not installed")
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        {"id": "p", "type": "command", "interpreter": "perl", "script": 'print "ok\\n"; exit 0;'},
    ])
    result, asset_def = _materialize(component)
    assert result.success
    assert _step_results(result, asset_def)[0]["exit_code"] == 0


def test_command_step_python_script_with_partition_key(mod, tmp_path):
    out = tmp_path / "pk.txt"
    component = mod.TaskChainAssetComponent(
        asset_key="infra/t", partition_type="static", partition_values="x,y",
        steps=[{"id": "s", "type": "command", "interpreter": "python", "script": f"open(r'{out}', 'w').write('{{partition_key}}')"}],
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert dg.materialize([asset_def], partition_key="y").success
    assert out.read_text(encoding="utf-8") == "y"


def test_command_step_fail_on_output_pattern(mod):
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        _py_step("a", "print('ERROR: nope')", fail_on_output_pattern="ERROR"),
    ])
    result, _ = _materialize(component, raise_on_error=False)
    assert not result.success


def test_command_step_requires_command_or_script(mod):
    mod.TaskChainAssetComponent(asset_key="infra/t", steps=[{"id": "a", "type": "command", "script": "echo 1"}])
    with pytest.raises(Exception, match="requires `command`"):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=[{"id": "a", "type": "command"}])


def test_command_step_unknown_interpreter_rejected(mod):
    with pytest.raises(Exception, match="not supported"):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=[{"id": "a", "type": "command", "command": "x", "interpreter": "cobol"}])


# --- email step ------------------------------------------------------------------------------

class _FakeSMTP:
    instances: list = []

    def __init__(self, host, port, timeout=None):
        self.host, self.port = host, port
        self.sent = []
        self.started_tls = False
        self.logged_in = None
        _FakeSMTP.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def starttls(self):
        self.started_tls = True

    def login(self, user, password):
        self.logged_in = (user, password)

    def send_message(self, msg, from_addr=None, to_addrs=None):
        self.sent.append((msg, from_addr, list(to_addrs)))


@pytest.fixture()
def fake_smtp(monkeypatch):
    _FakeSMTP.instances = []
    monkeypatch.setattr(smtplib, "SMTP", _FakeSMTP)
    monkeypatch.setattr(smtplib, "SMTP_SSL", _FakeSMTP)
    return _FakeSMTP


def test_email_step_sends_exactly_one_message(mod, fake_smtp, monkeypatch):
    monkeypatch.setenv("SMTP_USER", "bot@example.com")
    monkeypatch.setenv("SMTP_PASS", "pw")
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        _py_step("work", "print('done')"),
        {"id": "notify", "type": "email", "smtp_host": "smtp.example.com", "smtp_username_env_var": "SMTP_USER",
         "smtp_password_env_var": "SMTP_PASS", "to": "a@example.com, b@example.com", "cc": ["c@example.com"],
         "subject": "Chain finished", "body": "All steps ran."},
    ])
    result, asset_def = _materialize(component)
    assert result.success
    sent = [m for inst in fake_smtp.instances for m in inst.sent]
    assert len(sent) == 1
    msg, from_addr, to_addrs = sent[0]
    assert from_addr == "bot@example.com"
    assert to_addrs == ["a@example.com", "b@example.com", "c@example.com"]
    assert msg["Subject"] == "Chain finished"
    assert fake_smtp.instances[0].port == 587 and fake_smtp.instances[0].started_tls
    assert fake_smtp.instances[0].logged_in == ("bot@example.com", "pw")
    assert _step_results(result, asset_def)[1]["recipients"] == 3


def test_email_step_ssl_port_and_partition_key(mod, fake_smtp):
    component = mod.TaskChainAssetComponent(
        asset_key="infra/t", partition_type="static", partition_values="p1",
        steps=[{"id": "n", "type": "email", "smtp_host": "h", "smtp_security": "ssl", "from_addr": "x@example.com",
                "to": ["y@example.com"], "subject": "Run {partition_key}"}],
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert dg.materialize([asset_def], partition_key="p1").success
    inst = fake_smtp.instances[0]
    assert inst.port == 465 and not inst.started_tls
    assert inst.sent[0][0]["Subject"] == "Run p1"


def test_email_step_validation(mod):
    with pytest.raises(Exception, match="requires `to`"):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=[{"id": "n", "type": "email", "smtp_host": "h", "subject": "s"}])
    with pytest.raises(Exception, match="smtp_host"):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=[{"id": "n", "type": "email", "to": "a@b.c", "subject": "s"}])


def test_email_step_dry_run_sends_nothing(mod, fake_smtp):
    component = mod.TaskChainAssetComponent(asset_key="infra/t", dry_run=True, steps=[
        {"id": "n", "type": "email", "smtp_host": "h", "from_addr": "x@example.com", "to": "y@example.com", "subject": "s"},
    ])
    result, _ = _materialize(component)
    assert result.success
    assert fake_smtp.instances == []


# --- sap_job step ----------------------------------------------------------------------------

class _FakeRFC:
    def __init__(self, statuses=("R", "F")):
        self.calls = []
        self.statuses = list(statuses)

    def call(self, name, **kwargs):
        self.calls.append((name, kwargs))
        if name == "BAPI_XBP_JOB_COPY":
            return {"TARGET_JOBCOUNT": "99999999", "RETURN": {"TYPE": "S"}}
        if name == "BAPI_XBP_JOB_OPEN":
            return {"JOBCOUNT": "11111111"}
        if name == "BAPI_XBP_JOB_STATUS_GET":
            return {"STATUS": self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]}
        return {"RETURN": {"TYPE": "S"}}


class _FakeSapResource(dg.ConfigurableResource):
    def connection(self):
        @contextlib.contextmanager
        def _cm():
            yield _FAKE["conn"]
        return _cm()


_FAKE = {}


def test_sap_job_step_copy_job_starts_the_copy(mod):
    _FAKE["conn"] = _FakeRFC()
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        {"id": "sap", "type": "sap_job", "resource_key": "sap", "job_name": "ZTEMPLATE", "job_count": "12345678",
         "copy_job": True, "poll_interval_seconds": 0.01},
    ])
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"sap": _FakeSapResource()})
    assert result.success
    names = [c[0] for c in _FAKE["conn"].calls]
    assert names[:3] == ["BAPI_XMI_LOGON", "BAPI_XBP_JOB_COPY", "BAPI_XBP_JOB_START_IMMEDIATELY"]
    assert names[-1] == "BAPI_XMI_CLOSE"
    copy_kwargs = _FAKE["conn"].calls[1][1]
    assert copy_kwargs == {"SOURCE_JOBNAME": "ZTEMPLATE", "SOURCE_JOBCOUNT": "12345678", "EXTERNAL_USER_NAME": "DAGSTER"}
    assert _FAKE["conn"].calls[2][1]["JOBCOUNT"] == "99999999"
    res = _step_results(result, asset_def)[0]
    assert res["sap_job_count"] == "99999999" and res["sap_status"] == "F"


def test_sap_job_step_program_mode_and_failure_status(mod):
    _FAKE["conn"] = _FakeRFC(statuses=("A",))
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        {"id": "sap", "type": "sap_job", "resource_key": "sap", "job_name": "ZJOB", "program_name": "ZPROG",
         "variant_name": "V1", "poll_interval_seconds": 0.01},
    ])
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"sap": _FakeSapResource()}, raise_on_error=False)
    assert not result.success
    names = [c[0] for c in _FAKE["conn"].calls]
    assert names[:5] == ["BAPI_XMI_LOGON", "BAPI_XBP_JOB_OPEN", "BAPI_XBP_JOB_ADD_ABAP_STEP", "BAPI_XBP_JOB_CLOSE", "BAPI_XBP_JOB_START_IMMEDIATELY"]
    assert _failure_step_results(result)[0]["sap_status"] == "A"


def test_sap_job_step_validation(mod):
    with pytest.raises(Exception, match="copy_job requires"):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
            {"id": "s", "type": "sap_job", "resource_key": "sap", "job_name": "J", "program_name": "P", "copy_job": True},
        ])
    with pytest.raises(Exception, match="requires `resource_key`"):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=[{"id": "s", "type": "sap_job", "job_name": "J", "job_count": "1"}])
    mod.TaskChainAssetComponent(asset_key="infra/t", dry_run=True, steps=[{"id": "s", "type": "sap_job", "job_name": "J", "job_count": "1"}])


def test_sap_job_step_resource_key_is_required_resource(mod):
    component = mod.TaskChainAssetComponent(asset_key="infra/t", steps=[
        {"id": "s", "type": "sap_job", "resource_key": "sap_ecc", "job_name": "J", "job_count": "1"},
    ])
    asset_def = component.build_defs(context=None).assets[0]
    assert "sap_ecc" in asset_def.required_resource_keys
