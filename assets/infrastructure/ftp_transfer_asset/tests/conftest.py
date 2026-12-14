"""Loads component.py (and the ftp_resource it connects through) directly, and runs a real local FTP
server (pyftpdlib) on a free port for the tests."""
import importlib.util
import pathlib
import threading
from types import ModuleType

import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_ROOT = _HERE.parent.parent.parent


def _load(path: pathlib.Path, name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return _load(_HERE / "component.py", "ftp_transfer_asset_component")


@pytest.fixture()
def ftp_server(tmp_path):
    """(FTPResource connected to a local pyftpdlib server, server root directory)."""
    pytest.importorskip("pyftpdlib")
    from pyftpdlib.authorizers import DummyAuthorizer
    from pyftpdlib.handlers import FTPHandler
    from pyftpdlib.servers import ThreadedFTPServer

    root = tmp_path / "server"
    root.mkdir()
    authorizer = DummyAuthorizer()
    authorizer.add_user("tester", "test-only-pw", str(root), perm="elradfmwMT")
    handler = type("_Handler", (FTPHandler,), {"authorizer": authorizer})
    server = ThreadedFTPServer(("127.0.0.1", 0), handler)
    port = server.socket.getsockname()[1]
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.1}, daemon=True)
    thread.start()
    ftp_mod = _load(_ROOT / "resources" / "ftp_resource" / "component.py", "ftp_resource_component_for_transfer")
    resource = ftp_mod.FTPResource(host="127.0.0.1", port=port, username="tester", password="test-only-pw", timeout_seconds=10)
    try:
        yield resource, root
    finally:
        server.close_all()
