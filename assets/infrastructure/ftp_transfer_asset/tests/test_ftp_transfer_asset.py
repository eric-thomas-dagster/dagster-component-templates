"""FtpTransferAssetComponent against a real local FTP server (pyftpdlib), through FTPResource."""
import dagster as dg
import pytest


def _run(mod, resource, **kw):
    component = mod.FtpTransferAssetComponent(asset_name="t", **kw)
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"ftp_resource": resource} if resource else {}, raise_on_error=False)


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def test_send_wildcard(mod, ftp_server, tmp_path):
    resource, root = ftp_server
    (root / "inbound").mkdir()
    out = tmp_path / "out"
    out.mkdir()
    (out / "a.csv").write_bytes(b"1\r\n")
    (out / "b.csv").write_bytes(b"2\n")
    (out / "c.txt").write_bytes(b"no")
    result = _run(mod, resource, operation="send", local_path=str(out / "*.csv"), remote_dir="/inbound")
    assert result.success
    assert sorted(p.name for p in (root / "inbound").iterdir()) == ["a.csv", "b.csv"]
    assert (root / "inbound" / "a.csv").read_bytes() == b"1\r\n"  # binary: unchanged
    md = _md(result)
    assert md["files"].value == ["a.csv", "b.csv"] and md["bytes_transferred"].value == 5


def test_receive_wildcard_skips_directories(mod, ftp_server, tmp_path):
    resource, root = ftp_server
    (root / "outbound").mkdir()
    (root / "outbound" / "orders_1.csv").write_bytes(b"x")
    (root / "outbound" / "orders_2.csv").write_bytes(b"yy")
    (root / "outbound" / "orders_dir.csv").mkdir()
    (root / "outbound" / "other.csv").write_bytes(b"z")
    dest = tmp_path / "landing"
    result = _run(mod, resource, operation="receive", remote_path="/outbound/orders_*.csv", local_dir=str(dest))
    assert result.success
    assert sorted(p.name for p in dest.iterdir()) == ["orders_1.csv", "orders_2.csv"]
    assert (dest / "orders_2.csv").read_bytes() == b"yy"


def test_receive_single_file(mod, ftp_server, tmp_path):
    resource, root = ftp_server
    (root / "report.bin").write_bytes(b"\x00\x01\r\n")
    result = _run(mod, resource, operation="receive", remote_path="/report.bin", local_dir=str(tmp_path / "d"))
    assert result.success
    assert (tmp_path / "d" / "report.bin").read_bytes() == b"\x00\x01\r\n"


def test_overwrite_false_fails_before_transferring(mod, ftp_server, tmp_path):
    resource, root = ftp_server
    (root / "a.csv").write_bytes(b"server")
    (root / "b.csv").write_bytes(b"server-b")
    dest = tmp_path / "d"
    dest.mkdir()
    (dest / "a.csv").write_bytes(b"local")
    result = _run(mod, resource, operation="receive", remote_path="/*.csv", local_dir=str(dest))
    assert not result.success
    assert (dest / "a.csv").read_bytes() == b"local" and not (dest / "b.csv").exists()
    result = _run(mod, resource, operation="receive", remote_path="/*.csv", local_dir=str(dest), overwrite=True)
    assert result.success and (dest / "a.csv").read_bytes() == b"server"


def test_send_overwrite_false_checks_the_server(mod, ftp_server, tmp_path):
    resource, root = ftp_server
    (root / "a.csv").write_bytes(b"server")
    (tmp_path / "a.csv").write_bytes(b"local")
    assert not _run(mod, resource, operation="send", local_path=str(tmp_path / "a.csv"), remote_dir="/").success
    assert (root / "a.csv").read_bytes() == b"server"
    assert _run(mod, resource, operation="send", local_path=str(tmp_path / "a.csv"), remote_dir="/", overwrite=True).success
    assert (root / "a.csv").read_bytes() == b"local"


def test_delete_remote_wildcard(mod, ftp_server):
    resource, root = ftp_server
    for name in ("a.tmp", "b.tmp", "keep.csv"):
        (root / name).write_bytes(b"x")
    result = _run(mod, resource, operation="delete_remote", remote_path="/*.tmp")
    assert result.success
    assert [p.name for p in root.iterdir()] == ["keep.csv"]
    assert _md(result)["files"].value == ["a.tmp", "b.tmp"]


def test_ascii_mode_converts_line_endings(mod, ftp_server, tmp_path):
    resource, root = ftp_server
    (tmp_path / "unix.txt").write_bytes(b"a\nb\n")
    assert _run(mod, resource, operation="send", local_path=str(tmp_path / "unix.txt"), remote_dir="/", transfer_mode="ascii").success
    assert (root / "unix.txt").read_bytes() == b"a\r\nb\r\n"  # CRLF on the wire / server
    (root / "dos.txt").write_bytes(b"x\r\ny\r\n")
    assert _run(mod, resource, operation="receive", remote_path="/dos.txt", local_dir=str(tmp_path / "lf"), transfer_mode="ascii").success
    assert (tmp_path / "lf" / "dos.txt").read_bytes() == b"x\ny\n"
    assert _run(mod, resource, operation="receive", remote_path="/dos.txt", local_dir=str(tmp_path / "crlf"), transfer_mode="ascii", newline="crlf").success
    assert (tmp_path / "crlf" / "dos.txt").read_bytes() == b"x\r\ny\r\n"


def test_no_match(mod, ftp_server, tmp_path):
    resource, _root = ftp_server
    result = _run(mod, resource, operation="receive", remote_path="/*.none", local_dir=str(tmp_path / "d"))
    assert result.success and _md(result)["file_count"].value == 0
    assert not _run(mod, resource, operation="receive", remote_path="/*.none", local_dir=str(tmp_path / "d"), fail_if_no_files=True).success
    assert not _run(mod, resource, operation="receive", remote_path="/missing.csv", local_dir=str(tmp_path / "d")).success


def test_dry_run_needs_no_server_or_resource(mod, tmp_path):
    result = _run(mod, None, operation="delete_remote", remote_path="/out/*.csv", dry_run=True)
    assert result.success
    md = _md(result)
    assert md["dry_run"].value is True and "delete_remote /out/*.csv" in md["plan"].value


def test_operation_requires_its_paths(mod):
    with pytest.raises(Exception, match="requires `remote_dir`"):
        mod.FtpTransferAssetComponent(asset_name="t", operation="send", local_path="/x")
    with pytest.raises(Exception, match="requires `local_dir`"):
        mod.FtpTransferAssetComponent(asset_name="t", operation="receive", remote_path="/x")
