"""teardown_after_execution releases the cached Pub/Sub clients. Uses fake clients injected into
the resource's cache, so it needs no google-cloud-pubsub install."""
from unittest import mock

import dagster as dg

from .conftest import load_component_module

mod = load_component_module()


class FakePublisher:
    def __init__(self, fail=False):
        self.stop = mock.Mock(side_effect=RuntimeError("boom") if fail else None)
        self.exit = mock.Mock()

    def __exit__(self, *args):
        self.exit(*args)


def test_teardown_stops_and_releases_both_clients_after_a_run():
    publisher, subscriber = FakePublisher(), mock.Mock(spec=["close"])

    @dg.asset
    def uses_pubsub(pubsub: mod.PubsubResource):
        pubsub._client_cache["publisher"] = publisher
        pubsub._client_cache["subscriber"] = subscriber

    assert dg.materialize([uses_pubsub], resources={"pubsub": mod.PubsubResource()}).success
    publisher.stop.assert_called_once_with()
    publisher.exit.assert_called_once_with(None, None, None)
    subscriber.close.assert_called_once_with()


def test_teardown_runs_when_the_step_fails():
    subscriber = mock.Mock(spec=["close"])

    @dg.asset
    def boom(pubsub: mod.PubsubResource):
        pubsub._client_cache["subscriber"] = subscriber
        raise RuntimeError("step failed")

    result = dg.materialize([boom], resources={"pubsub": mod.PubsubResource()}, raise_on_error=False)
    assert not result.success
    subscriber.close.assert_called_once_with()


def test_teardown_without_clients_is_a_noop():
    res = mod.PubsubResource()
    with res.yield_for_execution(dg.build_init_resource_context()) as r:
        assert r._client_cache == {}
    assert res._client_cache == {}


def test_cleanup_errors_are_logged_not_raised():
    res = mod.PubsubResource()
    publisher, subscriber = FakePublisher(fail=True), mock.Mock(spec=["close"])
    subscriber.close.side_effect = RuntimeError("close failed")
    res._client_cache.update(publisher=publisher, subscriber=subscriber)
    res.teardown_after_execution(dg.build_init_resource_context())
    publisher.exit.assert_called_once()  # still released the transport after stop() failed
    subscriber.close.assert_called_once()
    assert res._client_cache == {}
