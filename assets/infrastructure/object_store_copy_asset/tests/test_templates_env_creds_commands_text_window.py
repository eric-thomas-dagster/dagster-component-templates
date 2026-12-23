"""template_vars, *_storage_options_env_vars, pre_command / post_command, text_mode + newline,
freshness and the run-window fields -- real dg.materialize() runs over local files and memory://."""
import io
import sys

import dagster as dg
import fsspec
import pytest

from .conftest import materialize

_TICK = {"dagster/scheduled_execution_time": "2026-01-03T06:00:00+00:00"}


def _md(result):
    events = result.get_asset_materialization_events()
    return events[0].materialization.metadata if events else None


def _py(code):
    """A shell command that runs a short Python snippet (works under sh and cmd)."""
    return f'"{sys.executable}" -c "{code}"'


# --- template_vars ------------------------------------------------------------------------

def test_template_vars_render_dated_source_and_dest(mod, tmp_path):
    (tmp_path / "file_20260103.csv").write_bytes(b"a\n")
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", template_vars=True,
        source_url=str(tmp_path / "file_{ds_nodash}.csv"), dest_url=str(tmp_path / "out" / "{ds}" / "f.csv"),
    )
    result = materialize(component, tags=_TICK)
    assert (tmp_path / "out" / "2026-01-03" / "f.csv").read_bytes() == b"a\n"
    assert _md(result)["source"].value.endswith("file_20260103.csv")


def test_template_vars_off_keeps_braces(mod, tmp_path):
    (tmp_path / "file_{ds_nodash}.csv").write_bytes(b"literal\n")
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(tmp_path / "file_{ds_nodash}.csv"), dest_url=str(tmp_path / "o.csv"),
    )
    materialize(component, tags=_TICK)
    assert (tmp_path / "o.csv").read_bytes() == b"literal\n"


# --- storage options from env vars ---------------------------------------------------------

def test_storage_options_env_vars_are_read_at_run_time(mod, monkeypatch):
    seen = {}
    real = fsspec.core.url_to_fs

    def spy(url, **kw):
        seen[url] = kw
        return real(url)

    monkeypatch.setattr(fsspec.core, "url_to_fs", spy)
    fsspec.filesystem("memory").pipe("/creds/src.bin", b"x")
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://creds/src.bin", dest_url="memory://creds/dst.bin",
        source_storage_options={"port": 2222, "password": "overridden"},
        source_storage_options_env_vars={"password": "OSC_TEST_PW"},
        dest_storage_options_env_vars={"key": "OSC_TEST_KEY", "region_name": "OSC_TEST_REGION"},
    )
    asset_def = component.build_defs(context=None).assets[0]  # building never reads the env
    monkeypatch.setenv("OSC_TEST_PW", "s3cret")
    monkeypatch.setenv("OSC_TEST_KEY", "AKIA")
    monkeypatch.setenv("OSC_TEST_REGION", "eu-west-1")
    dg.materialize([asset_def])
    assert seen["memory://creds/src.bin"] == {"port": 2222, "password": "s3cret"}
    assert seen["memory://creds/dst.bin"] == {"key": "AKIA", "client_kwargs": {"region_name": "eu-west-1"}}


def test_missing_env_var_fails_naming_the_variable(mod, monkeypatch):
    monkeypatch.delenv("OSC_TEST_MISSING", raising=False)
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://creds/src.bin", dest_url="memory://creds/x.bin",
        source_storage_options_env_vars={"password": "OSC_TEST_MISSING"},
    )
    with pytest.raises(Exception, match="OSC_TEST_MISSING"):
        materialize(component)


# --- pre_command / post_command ------------------------------------------------------------

def test_pre_and_post_commands_run_around_the_copy(mod, tmp_path):
    src = tmp_path / "src.csv"
    log = tmp_path / "log.txt"
    pre = _py(f"import os,pathlib; pathlib.Path(r'{src}').write_text('staged'); open(r'{log}','a').write('pre:'+os.environ['OBJECT_STORE_COPY_SOURCE'][-7:]+';')")
    post = _py(f"import pathlib; open(r'{log}','a').write('post:'+pathlib.Path(r'{tmp_path / 'dst.csv'}').read_text())")
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(src), dest_url=str(tmp_path / "dst.csv"), pre_command=pre, post_command=post,
    )
    assert materialize(component).success
    assert log.read_text(encoding="utf-8") == "pre:src.csv;post:staged"


def test_failing_pre_command_copies_nothing(mod, tmp_path):
    (tmp_path / "src.csv").write_text("x", encoding="utf-8")
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(tmp_path / "src.csv"), dest_url=str(tmp_path / "dst.csv"),
        pre_command=_py("import sys; sys.exit(3)"),
    )
    with pytest.raises(Exception, match="pre_command exited 3"):
        materialize(component)
    assert not (tmp_path / "dst.csv").exists()


def test_dry_run_does_not_run_commands(mod, tmp_path):
    marker = tmp_path / "ran"
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(tmp_path / "nope.csv"), dest_url=str(tmp_path / "dst.csv"), dry_run=True,
        pre_command=_py(f"open(r'{marker}','w')"), post_command=_py(f"open(r'{marker}','w')"),
    )
    assert _md(materialize(component))["dry_run"].value is True
    assert not marker.exists()


# --- text_mode / newline -------------------------------------------------------------------

@pytest.mark.parametrize("newline,expected", [("lf", b"a\nb\nc\nd\n"), ("crlf", b"a\r\nb\r\nc\r\nd\r\n")])
def test_text_mode_converts_line_endings(mod, tmp_path, newline, expected):
    (tmp_path / "in.txt").write_bytes(b"a\r\nb\nc\rd\r\n")
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(tmp_path / "in.txt"), dest_url=str(tmp_path / "out.txt"),
        text_mode=True, newline=newline, chunk_size_bytes=2,  # tiny chunks: CRLF split across reads
    )
    md = _md(materialize(component))
    assert (tmp_path / "out.txt").read_bytes() == expected
    assert md["bytes_copied"].value == len(expected)
    assert md["newline"].value == newline


def test_copy_stream_holds_a_trailing_cr(mod):
    for size in range(1, 8):
        out = io.BytesIO()
        mod._copy_stream(io.BytesIO(b"x\r\ny\r"), out, size, b"\r\n")
        assert out.getvalue() == b"x\r\ny\r\n", size


def test_binary_is_unchanged_by_default(mod, tmp_path):
    data = b"a\r\nb\rc\n\x00\xff"
    (tmp_path / "in.bin").write_bytes(data)
    materialize(mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url=str(tmp_path / "in.bin"), dest_url=str(tmp_path / "out.bin")))
    assert (tmp_path / "out.bin").read_bytes() == data


def test_text_mode_applies_to_wildcard_copies(mod, tmp_path):
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.txt").write_bytes(b"1\r\n2\r\n")
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(tmp_path / "in"), dest_url=str(tmp_path / "out"), wildcard="*.txt", text_mode=True,
    ))
    assert (tmp_path / "out" / "a.txt").read_bytes() == b"1\n2\n"


# --- run window, freshness -----------------------------------------------------------------

def test_closed_window_copies_nothing_and_skips(mod, tmp_path):
    (tmp_path / "src.csv").write_text("x", encoding="utf-8")
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(tmp_path / "src.csv"), dest_url=str(tmp_path / "dst.csv"), run_window="00:00-00:00 UTC",
    )
    result = materialize(component)
    assert result.success and _md(result) is None
    assert not (tmp_path / "dst.csv").exists()


def test_closed_window_continue_materializes_skipped(mod, tmp_path):
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(tmp_path / "src.csv"), dest_url=str(tmp_path / "dst.csv"),
        run_window="00:00-00:00 UTC", on_window_closed="continue",
    )
    md = _md(materialize(component))
    assert md["skipped"].value is True and md["skip_reason"].value == "window_closed"


def test_open_window_copies(mod, tmp_path):
    (tmp_path / "src.csv").write_text("x", encoding="utf-8")
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(tmp_path / "src.csv"), dest_url=str(tmp_path / "dst.csv"), run_window="00:00-24:00 UTC",
    ))
    assert (tmp_path / "dst.csv").read_text(encoding="utf-8") == "x"


def test_freshness_policy(mod):
    component = mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url="a", dest_url="b", freshness_max_lag_minutes=60)
    spec = next(iter(component.build_defs(context=None).assets[0].specs))
    assert spec.freshness_policy is not None
    plain = mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url="a", dest_url="b")
    assert next(iter(plain.build_defs(context=None).assets[0].specs)).freshness_policy is None
