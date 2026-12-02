from .conftest import FakeQueueManager, install_fake_pymqi


def test_put_message_opens_queue_and_puts(mod, monkeypatch):
    qmgr = FakeQueueManager()
    install_fake_pymqi(monkeypatch, qmgr)
    resource = mod.IbmMqResource(host="mq.example.com", queue_manager="QM1")

    resource.put_message("DEV.QUEUE.1", b'{"order_id": 42}')

    assert qmgr.queues["DEV.QUEUE.1"] == [b'{"order_id": 42}']
    assert qmgr.disconnected is True


def test_get_message_returns_and_removes_the_message(mod, monkeypatch):
    qmgr = FakeQueueManager(queues={"DEV.QUEUE.1": [b"hello"]})
    install_fake_pymqi(monkeypatch, qmgr)
    resource = mod.IbmMqResource(host="mq.example.com", queue_manager="QM1")

    result = resource.get_message("DEV.QUEUE.1")

    assert result == b"hello"
    assert qmgr.queues["DEV.QUEUE.1"] == []


def test_get_message_on_empty_queue_returns_none_not_raise(mod, monkeypatch):
    qmgr = FakeQueueManager()
    install_fake_pymqi(monkeypatch, qmgr)
    resource = mod.IbmMqResource(host="mq.example.com", queue_manager="QM1")

    assert resource.get_message("DEV.QUEUE.1") is None


def test_connect_passes_host_port_as_conn_info(mod, monkeypatch):
    qmgr = FakeQueueManager()
    install_fake_pymqi(monkeypatch, qmgr)
    resource = mod.IbmMqResource(host="mq.example.com", port=1515, queue_manager="QM1", channel="DEV.APP.SVRCONN")

    resource.put_message("DEV.QUEUE.1", b"x")

    call = qmgr.connect_calls[0]
    assert call["queue_manager"] == "QM1"
    assert call["channel"] == "DEV.APP.SVRCONN"
    assert call["conn_info"] == "mq.example.com(1515)"


def test_username_password_passed_through_to_connect(mod, monkeypatch):
    qmgr = FakeQueueManager()
    install_fake_pymqi(monkeypatch, qmgr)
    resource = mod.IbmMqResource(host="mq.example.com", queue_manager="QM1", username="app", password="secret")

    resource.put_message("DEV.QUEUE.1", b"x")

    call = qmgr.connect_calls[0]
    assert call["user"] == "app"
    assert call["password"] == "secret"


def test_build_defs_registers_under_resource_key(mod):
    component = mod.IbmMqResourceComponent(
        resource_key="my_mq", host="mq.example.com", queue_manager="QM1",
    )
    defs = component.build_defs(context=None)
    assert "my_mq" in defs.resources
    assert isinstance(defs.resources["my_mq"], mod.IbmMqResource)


def test_build_defs_resolves_host_from_env_var(mod, monkeypatch):
    monkeypatch.setenv("IBMMQ_HOST", "mq-prod.example.com")
    component = mod.IbmMqResourceComponent(
        host_env_var="IBMMQ_HOST", queue_manager="QM1",
    )
    defs = component.build_defs(context=None)
    resource = defs.resources["ibmmq_resource"]
    assert resource.host.get_value() == "mq-prod.example.com"
