"""Shared test helpers for IbmMqResource. Mocks only the pymqi/queue-manager
boundary -- never a live IBM MQ server."""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType
from typing import Dict, List, Optional

import pytest


class _FakeMQMIError(Exception):
    def __init__(self, comp, reason):
        self.comp, self.reason = comp, reason
        super().__init__(f"MQI Error. Comp: {comp}, Reason {reason}")


class FakeQueue:
    def __init__(self, qmgr, queue_name):
        self.qmgr = qmgr
        self.queue_name = queue_name
        self.closed = False

    def put(self, msg):
        self.qmgr.queues.setdefault(self.queue_name, []).append(msg)

    def get(self, max_length=None):
        q = self.qmgr.queues.get(self.queue_name, [])
        if not q:
            raise _FakeMQMIError(2, 2033)  # MQRC_NO_MSG_AVAILABLE
        return q.pop(0)

    def close(self, options=None):
        self.closed = True


class FakeQueueManager:
    def __init__(self, queues: Optional[Dict[str, List[bytes]]] = None):
        self.queues = queues if queues is not None else {}
        self.disconnected = False
        self.connect_calls: List[dict] = []

    def disconnect(self):
        self.disconnected = True


def install_fake_pymqi(monkeypatch, qmgr: FakeQueueManager):
    """Installs a fake `pymqi` module whose `connect(...)` always returns `qmgr`
    (recording the real args it was called with) and whose `Queue(qmgr, name)`
    reads/writes `qmgr.queues[name]`."""
    fake_mod = types.ModuleType("pymqi")

    def _connect(queue_manager, channel=None, conn_info=None, user=None, password=None):
        qmgr.connect_calls.append({
            "queue_manager": queue_manager, "channel": channel,
            "conn_info": conn_info, "user": user, "password": password,
        })
        return qmgr

    fake_mod.connect = _connect
    fake_mod.Queue = FakeQueue
    fake_mod.MQMIError = _FakeMQMIError
    fake_mod.CMQC = types.SimpleNamespace(MQRC_NO_MSG_AVAILABLE=2033, MQCO_NONE=0)
    monkeypatch.setitem(sys.modules, "pymqi", fake_mod)
    return fake_mod


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    component_py = here / "component.py"
    spec = importlib.util.spec_from_file_location("ibmmq_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()
