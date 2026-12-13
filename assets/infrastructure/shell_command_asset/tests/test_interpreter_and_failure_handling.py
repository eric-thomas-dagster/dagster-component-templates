"""interpreter / script / fail_on_output_pattern / continue_on_failure -- real subprocesses, real
dg.materialize(). Interpreters that aren't installed on this machine are skipped."""
import os
import shutil
import sys

import dagster as dg
import pytest

from .conftest import materialize


def _md(result, name="t"):
    return result.asset_materializations_for_node(name)[0].metadata


def _have_bash(mod):
    try:
        flavor, _ = mod._resolve_interpreter(None)
    except Exception:
        return False
    return flavor == "bash"


def test_interpreter_perl_script_prints_ok(mod):
    if not shutil.which("perl"):
        pytest.skip("perl is not installed")
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="perl", script='print "ok\\n";', return_last_stdout_line=True,
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("t") == "ok"


def test_interpreter_perl_inline_command(mod):
    if not shutil.which("perl"):
        pytest.skip("perl is not installed")
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="perl", command='print "inline\\n"', return_last_stdout_line=True,
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("t") == "inline"


def test_interpreter_python_script_uses_the_running_python(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python",
        script="import sys\nprint(sys.executable)\nprint('from-script')\n",
        return_last_stdout_line=True,
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("t") == "from-script"
    assert os.path.normcase(sys.executable) in os.path.normcase(_md(result)["stdout_preview"].value)


def test_interpreter_python_script_partition_key_substitution(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", script="print('pk={partition_key}')",
        partition_type="static", partition_values="a,b", return_last_stdout_line=True,
    )
    result = materialize(component, partition_key="b")
    assert result.success
    assert result.output_for_node("t") == "pk=b"


@pytest.mark.parametrize("name", ["pwsh", "powershell"])
def test_interpreter_powershell_script(mod, name):
    if not shutil.which(name):
        pytest.skip(f"{name} is not installed")
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter=name, script='param()\nWrite-Output "ps-ok"\n', return_last_stdout_line=True,
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("t") == "ps-ok"


def test_interpreter_cmd_inline_and_script(mod):
    if os.name != "nt":
        pytest.skip("cmd.exe is Windows-only")
    inline = mod.ShellCommandAssetComponent(asset_name="t", interpreter="cmd", command="echo cmd-ok", return_last_stdout_line=True)
    result = materialize(inline)
    assert result.success and result.output_for_node("t").strip() == "cmd-ok"
    script = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="cmd", script="@echo off\r\nset X=batch-ok\r\necho %X%\r\nexit /b 3\r\n",
        success_exit_codes=[3], return_last_stdout_line=True,
    )
    result = materialize(script)
    assert result.success and result.output_for_node("t").strip() == "batch-ok"
    assert _md(result)["exit_code"].value == 3


@pytest.mark.parametrize("name", ["sh", "ksh", "zsh", "csh"])
def test_interpreter_posix_shells_inline(mod, name):
    if os.name == "nt" or not shutil.which(name):
        pytest.skip(f"{name} is not installed (or Windows)")
    component = mod.ShellCommandAssetComponent(asset_name="t", interpreter=name, command="echo shell-ok", return_last_stdout_line=True)
    result = materialize(component)
    assert result.success
    assert result.output_for_node("t") == "shell-ok"


def test_interpreter_as_absolute_path(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter=sys.executable, command="print('abs-ok')", return_last_stdout_line=True,
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("t") == "abs-ok"


def test_default_interpreter_script_runs_with_bash(mod):
    if not _have_bash(mod):
        pytest.skip("no bash on this machine")
    component = mod.ShellCommandAssetComponent(
        asset_name="t", script='x=bash\nif [[ "$x" == bash ]]; then echo "script-${x}"; fi\n', return_last_stdout_line=True,
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("t") == "script-bash"


def test_script_file_is_deleted_after_the_run(mod, tmp_path, monkeypatch):
    monkeypatch.setenv("TMP", str(tmp_path))
    monkeypatch.setenv("TEMP", str(tmp_path))
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    import tempfile
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    component = mod.ShellCommandAssetComponent(asset_name="t", interpreter="python", script="print(1)")
    assert materialize(component).success
    assert not list(tmp_path.glob("dagster_script_*"))


def test_unknown_interpreter_is_rejected_at_validation(mod):
    with pytest.raises(Exception, match="not supported"):
        mod.ShellCommandAssetComponent(asset_name="t", command="x", interpreter="fortran")


def test_missing_interpreter_fails_the_run_with_a_clear_message(mod):
    component = mod.ShellCommandAssetComponent(asset_name="t", command="x", interpreter="/no/such/dir/ksh")
    result = materialize(component, raise_on_error=False)
    assert not result.success
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "does not exist" in str(failure.event_specific_data.error)


def test_script_alone_satisfies_the_command_requirement(mod):
    mod.ShellCommandAssetComponent(asset_name="t", script="echo hi")
    with pytest.raises(Exception, match="set `command`"):
        mod.ShellCommandAssetComponent(asset_name="t")


def test_dry_run_with_script_spawns_nothing(mod, tmp_path):
    marker = tmp_path / "ran"
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", script=f"open({str(marker)!r}, 'w').write('x')", dry_run=True,
    )
    result = materialize(component)
    assert result.success
    assert not marker.exists()
    assert _md(result)["dry_run"].value is True


# --- fail_on_output_pattern ------------------------------------------------------------------

def test_fail_on_output_pattern_fails_a_zero_exit_command(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="print('step 1 ERROR: disk full')", fail_on_output_pattern="ERROR",
    )
    result = materialize(component, raise_on_error=False)
    assert not result.success


def test_fail_on_output_pattern_with_default_shell_echo(mod):
    if not _have_bash(mod):
        pytest.skip("no bash on this machine")
    component = mod.ShellCommandAssetComponent(asset_name="t", command="echo ERROR; exit 0", fail_on_output_pattern="ERROR")
    result = materialize(component, raise_on_error=False)
    assert not result.success


def test_fail_on_output_pattern_also_checks_stderr(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="import sys; sys.stderr.write('FATAL thing\\n')",
        fail_on_output_pattern=r"^FATAL",
    )
    assert not materialize(component, raise_on_error=False).success


def test_fail_on_output_pattern_no_match_succeeds(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="print('all good')", fail_on_output_pattern="ERROR",
    )
    assert materialize(component).success


def test_fail_on_output_pattern_invalid_regex_rejected(mod):
    with pytest.raises(Exception, match="not a valid regular expression"):
        mod.ShellCommandAssetComponent(asset_name="t", command="x", fail_on_output_pattern="(unclosed")


# --- continue_on_failure ---------------------------------------------------------------------

def test_continue_on_failure_exit_3_materializes_with_exit_code_metadata(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="import sys; sys.exit(3)", continue_on_failure=True,
    )
    result = materialize(component)
    assert result.success
    md = _md(result)
    assert md["exit_code"].value == 3
    assert md["failed"].value is True
    assert "exited 3" in md["failure_reason"].value


def test_continue_on_failure_with_default_shell(mod):
    if not _have_bash(mod):
        pytest.skip("no bash on this machine")
    component = mod.ShellCommandAssetComponent(asset_name="t", command="exit 3", continue_on_failure=True)
    result = materialize(component)
    assert result.success
    assert _md(result)["exit_code"].value == 3


def test_continue_on_failure_off_exit_3_fails(mod):
    component = mod.ShellCommandAssetComponent(asset_name="t", interpreter="python", command="import sys; sys.exit(3)")
    assert not materialize(component, raise_on_error=False).success


def test_continue_on_failure_covers_output_pattern_and_timeout(mod):
    pattern = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="print('ERROR')", fail_on_output_pattern="ERROR",
        continue_on_failure=True,
    )
    result = materialize(pattern)
    assert result.success and _md(result)["failed"].value is True

    slow = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="import time; time.sleep(10)", timeout_seconds=1,
        continue_on_failure=True,
    )
    result = materialize(slow)
    assert result.success
    assert "timed out" in _md(result)["failure_reason"].value


def test_successful_run_has_no_failed_marker(mod):
    component = mod.ShellCommandAssetComponent(asset_name="t", interpreter="python", command="print(1)", continue_on_failure=True)
    result = materialize(component)
    assert result.success
    assert "failed" not in _md(result)


def test_flavor_mapping(mod):
    assert mod._interpreter_flavor("python3") == "python"
    assert mod._interpreter_flavor("C:\\Program Files\\Git\\bin\\bash.exe") == "bash"
    assert mod._interpreter_flavor("/usr/bin/ksh") == "ksh"
    assert mod._interpreter_flavor("CMD.EXE") == "cmd"
