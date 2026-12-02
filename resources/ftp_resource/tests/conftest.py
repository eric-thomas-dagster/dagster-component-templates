"""Shared test helpers for FTPResource. Mocks only ftplib's FTP/FTP_TLS client --
real file-shaped assertions (bytes written/read, listed names) run against the fake."""
import importlib.util
import pathlib
import sys
from types import ModuleType

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("ftp_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class FakeFTP:
    """In-memory fake standing in for ftplib.FTP / ftplib.FTP_TLS.

    `files` is a SHARED class-level store, not per-instance: the real resource
    opens a fresh connection per method call (connect -> ... -> quit), so a
    real server's files obviously persist across those reconnects. A
    per-instance dict here would silently "lose" every file between calls.
    """

    instances = []
    files = {}  # remote_path -> bytes, shared across instances/reconnects

    def __init__(self):
        self.connected = None
        self.logged_in = None
        self.pasv = None
        self.prot_p_called = False
        self.quit_called = False
        FakeFTP.instances.append(self)

    def connect(self, host, port, timeout=None):
        self.connected = (host, port, timeout)

    def login(self, username, password):
        self.logged_in = (username, password)

    def prot_p(self):
        self.prot_p_called = True

    def set_pasv(self, value):
        self.pasv = value

    def nlst(self, path="."):
        return sorted(self.files.keys())

    def retrbinary(self, cmd, callback):
        assert cmd.startswith("RETR ")
        remote = cmd[len("RETR "):]
        callback(self.files[remote])

    def storbinary(self, cmd, fp):
        assert cmd.startswith("STOR ")
        remote = cmd[len("STOR "):]
        self.files[remote] = fp.read()

    def delete(self, remote_path):
        del self.files[remote_path]

    def size(self, remote_path):
        import ftplib
        if remote_path not in self.files:
            raise ftplib.error_perm("550 No such file")
        return len(self.files[remote_path])

    def quit(self):
        self.quit_called = True


@pytest.fixture()
def fake_ftp_factory(monkeypatch):
    """Patches ftplib.FTP / ftplib.FTP_TLS with FakeFTP, returns the shared fake module."""
    FakeFTP.instances.clear()
    FakeFTP.files.clear()
    import ftplib as real_ftplib

    fake_mod = ModuleType("ftplib")
    fake_mod.FTP = FakeFTP
    fake_mod.FTP_TLS = FakeFTP
    fake_mod.error_perm = real_ftplib.error_perm
    fake_mod.error_reply = real_ftplib.error_reply
    fake_mod.error_temp = real_ftplib.error_temp
    monkeypatch.setitem(sys.modules, "ftplib", fake_mod)
    return fake_mod
