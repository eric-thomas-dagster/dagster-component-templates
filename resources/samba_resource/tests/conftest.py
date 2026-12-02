"""Shared test helpers for SambaResource. Mocks only the smbprotocol/smbclient
boundary -- never a live Samba/SMB server (that validation was done separately,
for real, against a self-hosted `dperson/samba` container)."""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType

import pytest


class _FakeSMBOSError(Exception):
    pass


class FakeSmbclient:
    """An in-memory stand-in for smbprotocol's `smbclient` module. Tracks every
    call's kwargs (host/port/username/password) so tests can assert the
    resource passed real connection details through, and backs a simple dict
    filesystem keyed by UNC path."""

    def __init__(self):
        self.files: dict = {}
        self.calls: list = []

    def _record(self, name, path, kwargs):
        self.calls.append((name, path, kwargs))

    def listdir(self, path, **kwargs):
        self._record("listdir", path, kwargs)
        prefix = path.rstrip("\\") + "\\"
        return sorted({k[len(prefix):].split("\\")[0] for k in self.files if k.startswith(prefix)})

    def stat(self, path, **kwargs):
        self._record("stat", path, kwargs)
        if path not in self.files:
            raise _FakeSMBOSError(f"not found: {path}")
        return object()

    def open_file(self, path, mode="r", **kwargs):
        self._record("open_file", path, kwargs)
        files = self.files

        class _FakeFile:
            def __init__(self, mode):
                self._mode = mode
                self._buf = b""

            def __enter__(self):
                return self

            def __exit__(self, *a):
                if "w" in self._mode:
                    files[path] = self._buf

            def write(self, data):
                self._buf += data if isinstance(data, bytes) else data.encode()

            def read(self):
                return files.get(path, b"")

        return _FakeFile(mode)

    def remove(self, path, **kwargs):
        self._record("remove", path, kwargs)
        self.files.pop(path, None)

    def makedirs(self, path, exist_ok=True, **kwargs):
        self._record("makedirs", path, kwargs)
        self.files.setdefault(path + "\\.keep", b"")


def install_fake_smbclient(monkeypatch) -> FakeSmbclient:
    fake = FakeSmbclient()
    fake_mod = types.ModuleType("smbclient")
    fake_mod.listdir = fake.listdir
    fake_mod.stat = fake.stat
    fake_mod.open_file = fake.open_file
    fake_mod.remove = fake.remove
    fake_mod.makedirs = fake.makedirs
    monkeypatch.setitem(sys.modules, "smbclient", fake_mod)

    fake_exc_mod = types.ModuleType("smbprotocol.exceptions")
    fake_exc_mod.SMBOSError = _FakeSMBOSError
    fake_proto_mod = types.ModuleType("smbprotocol")
    fake_proto_mod.exceptions = fake_exc_mod
    monkeypatch.setitem(sys.modules, "smbprotocol", fake_proto_mod)
    monkeypatch.setitem(sys.modules, "smbprotocol.exceptions", fake_exc_mod)
    return fake


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    component_py = here / "component.py"
    spec = importlib.util.spec_from_file_location("samba_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()
