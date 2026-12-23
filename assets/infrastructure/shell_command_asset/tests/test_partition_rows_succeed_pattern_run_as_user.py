"""partition_rows ({partition.<column>}), succeed_on_output_pattern and run_as_user -- real subprocesses
(interpreter: python, so the tests run on every OS), real dg.materialize()."""
import os
import stat
import sys

import dagster as dg
import pytest

from .conftest import materialize

ROWS = [
    {"key": "1", "abap": "ZREP_A", "variant": "V1"},
    {"key": "2", "abap": "ZREP_B", "variant": "V2", "limit": 10, "full": True},
]


def _md(result, name="t"):
    return result.asset_materializations_for_node(name)[0].metadata


# --- partition_rows ------------------------------------------------------------------------------

def test_partition_rows_define_static_partitions_and_fill_row_tokens(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", partition_rows=ROWS,
        command="import os; print('{partition.key}:{partition.abap}/{partition.variant}:' + os.environ['LIMIT'] + ':{partition_key}')",
        env_vars={"LIMIT": "{partition.limit}-{partition.full}"},
        return_last_stdout_line=True,
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.partitions_def.get_partition_keys() == ["1", "2"]
    result = materialize(component, partition_key="2")
    assert result.success
    assert result.output_for_node("t") == "2:ZREP_B/V2:10-True:2"


def test_partition_rows_script_and_missing_column_fails(mod):
    ok = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", partition_rows=ROWS,
        script="print('{partition.abap}')\n", return_last_stdout_line=True,
    )
    assert materialize(ok, partition_key="1").output_for_node("t") == "ZREP_A"
    bad = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", partition_rows=ROWS, command="print('{partition.limit}')",
    )
    result = materialize(bad, partition_key="1", raise_on_error=False)
    assert not result.success
    assert "no column 'limit'" in str(result.all_events)


def test_partition_rows_tokens_untouched_without_the_field(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="print('{partition.abap}')", return_last_stdout_line=True,
    )
    assert materialize(component).output_for_node("t") == "{partition.abap}"


def test_partition_rows_validation(mod):
    with pytest.raises(ValueError, match="non-empty `key`"):
        mod.ShellCommandAssetComponent(asset_name="t", command="x", partition_rows=[{"abap": "Z"}])
    with pytest.raises(ValueError, match="duplicate key"):
        mod.ShellCommandAssetComponent(asset_name="t", command="x", partition_rows=[{"key": 1}, {"key": "1"}])
    with pytest.raises(ValueError, match="leave partition_type unset"):
        mod.ShellCommandAssetComponent(asset_name="t", command="x", partition_rows=ROWS, partition_type="daily", partition_start="2026-01-01")
    with pytest.raises(ValueError, match="leave partition_type unset"):
        mod.ShellCommandAssetComponent(asset_name="t", command="x", partition_rows=ROWS, partition_values="a,b")


# --- succeed_on_output_pattern -----------------------------------------------------------------

def test_succeed_on_output_pattern_turns_a_nonzero_exit_into_success(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="import sys; print('0 rows to load'); sys.exit(3)",
        succeed_on_output_pattern=r"^0 rows",
    )
    result = materialize(component)
    assert result.success
    md = _md(result)
    assert md["exit_code"].value == 3 and md["succeeded_on_output_pattern"].value is True


def test_succeed_on_output_pattern_no_match_still_fails(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="import sys; print('boom'); sys.exit(3)",
        succeed_on_output_pattern=r"^0 rows",
    )
    assert not materialize(component, raise_on_error=False).success


def test_fail_on_output_pattern_wins_over_succeed_pattern(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="import sys; print('0 rows ERROR'); sys.exit(3)",
        succeed_on_output_pattern=r"0 rows", fail_on_output_pattern="ERROR",
    )
    assert not materialize(component, raise_on_error=False).success


def test_succeed_on_output_pattern_must_compile(mod):
    with pytest.raises(ValueError, match="succeed_on_output_pattern"):
        mod.ShellCommandAssetComponent(asset_name="t", command="x", succeed_on_output_pattern="(")


# --- run_as_user -------------------------------------------------------------------------------

def test_wrap_run_as_user_argv(mod):
    argv, kwargs = mod._wrap_run_as_user("echo hi", {"shell": True, "executable": "/bin/bash"}, "batch", ["B", "A"], sudo="/usr/bin/sudo")
    assert argv == ["/usr/bin/sudo", "-n", "-u", "batch", "--preserve-env=A,B", "--", "/bin/bash", "-c", "echo hi"]
    assert kwargs == {}
    argv, _ = mod._wrap_run_as_user(["/usr/bin/ksh", "/tmp/s.sh"], {}, "batch", [])
    assert argv == ["sudo", "-n", "-u", "batch", "--", "/usr/bin/ksh", "/tmp/s.sh"]
    with pytest.raises(ValueError, match="cmd.exe"):
        mod._wrap_run_as_user('"cmd.exe" /c "dir"', {}, "batch", [])


def test_run_as_user_name_is_validated(mod):
    with pytest.raises(ValueError, match="not a valid OS user name"):
        mod.ShellCommandAssetComponent(asset_name="t", command="x", run_as_user="-u root")


def test_run_as_user_dry_run_logs_without_sudo(mod):
    component = mod.ShellCommandAssetComponent(asset_name="t", command="echo hi", run_as_user="batch", dry_run=True)
    assert materialize(component).success


@pytest.mark.skipif(os.name != "nt", reason="Windows-only behaviour")
def test_run_as_user_fails_clearly_on_windows(mod):
    component = mod.ShellCommandAssetComponent(asset_name="t", command="echo hi", run_as_user="batch")
    result = materialize(component, raise_on_error=False)
    assert not result.success
    assert "not supported on Windows" in str(result.all_events)


@pytest.mark.skipif(os.name == "nt", reason="needs a POSIX host")
def test_run_as_user_runs_through_sudo(mod, tmp_path, monkeypatch):
    """A fake `sudo` first on PATH records its arguments and runs the command after `--`."""
    record = tmp_path / "sudo_args.txt"
    fake = tmp_path / "sudo"
    fake.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        f"open({str(record)!r}, 'w').write('\\n'.join(sys.argv[1:]))\n"
        "argv = sys.argv[sys.argv.index('--') + 1:]\n"
        "os.execv(argv[0], argv)\n", encoding="utf-8"
    )
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ.get('PATH', '')}")
    component = mod.ShellCommandAssetComponent(
        asset_name="t", interpreter="python", command="import os; print('as-user ' + os.environ['X'])",
        env_vars={"X": "1"}, run_as_user="batch", return_last_stdout_line=True,
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("t") == "as-user 1"
    args = record.read_text(encoding="utf-8").splitlines()
    assert args[:5] == ["-n", "-u", "batch", "--preserve-env=X", "--"]
    assert _md(result)["run_as_user"].value == "batch"
