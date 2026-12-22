"""Pub/Sub Resource component.

Registers a `PubsubResource` -- a reusable, callable Google Cloud Pub/Sub
topic/subscription lifecycle helper, for use from any op or asset. The
Airflow `PubSubCreateTopicOperator` / `PubSubDeleteTopicOperator` /
`PubSubCreateSubscriptionOperator` / `PubSubDeleteSubscriptionOperator`
equivalent is this resource's methods, not a dedicated asset -- an Airflow
Operator is reusable action code (parameterized, callable from any task),
which maps to a Dagster `ConfigurableResource`, not to an asset (which models
persistent, lineage-tracked data). Call these methods from your own op/asset
when you want the lifecycle action to participate in your pipeline.

Request/response shapes verified directly against the `google-cloud-pubsub`
client reference (not from memory): `PublisherClient.create_topic(request={
'name': topic_path, 'labels': {...}, 'message_retention_duration': timedelta})`
-> a `Topic`; `get_topic(request={'topic': topic_path})`; `delete_topic(
request={'topic': topic_path})`. `SubscriberClient.create_subscription(
request={'name': subscription_path, 'topic': topic_path,
'ack_deadline_seconds': int, 'push_config': {'push_endpoint': str}})` ->
a `Subscription`; `get_subscription(request={'subscription': subscription_path})`;
`delete_subscription(request={'subscription': subscription_path})`.
`AlreadyExists`/`NotFound` come from `google.api_core.exceptions` -- the real
client raises on both rather than silently no-op'ing, so every method here
catches them to make the action idempotent.

Distinct from `GooglePubSubComponent` (`integrations/google_pubsub`), which
only *observes* pre-existing topics/subscriptions as read-only assets -- this
resource manages lifecycle (create/delete), not observation.
"""
from datetime import timedelta
from typing import Any, Dict, Optional

import dagster as dg
from pydantic import Field, PrivateAttr


def _warn(context: Any, message: str) -> None:
    log = getattr(context, "log", None)
    if log is not None:
        log.warning(message)
    else:
        import logging

        logging.getLogger(__name__).warning(message)


class PubsubResource(dg.ConfigurableResource):
    """Reusable Google Cloud Pub/Sub topic/subscription lifecycle helper.

    Every method is idempotent against the real client's `AlreadyExists`/
    `NotFound` errors -- calling `ensure_topic`/`ensure_subscription` a second
    time, or `delete_topic`/`delete_subscription` against something already
    gone, is a no-op rather than an error.
    """

    credentials_env_var: Optional[str] = Field(
        default=None,
        description="Env var pointing to a GCP service account JSON path. If unset, uses Application Default Credentials.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    _client_cache: Dict[str, Any] = PrivateAttr(default_factory=dict)

    def _require_env(self, name: str) -> str:
        value = dg.EnvVar(name).get_value()
        if value is None:
            raise ValueError(f"Environment variable {name!r} is not set.")
        return value

    def _ensure_creds_env(self) -> None:
        import os

        if self.credentials_env_var and "GOOGLE_APPLICATION_CREDENTIALS" not in os.environ:
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = self._require_env(self.credentials_env_var)

    def _publisher_client(self):
        from google.cloud import pubsub_v1

        if "publisher" not in self._client_cache:
            self._ensure_creds_env()
            # `enable_message_ordering=True` is required for `publish(ordering_key=...)`
            # to work at all -- the real client raises at publish time otherwise.
            # Safe to enable unconditionally: it only changes behavior for calls that
            # actually pass an ordering_key (bounded in-flight messages per key, so
            # order is preserved); callers who never use one see no difference.
            self._client_cache["publisher"] = pubsub_v1.PublisherClient(
                publisher_options=pubsub_v1.types.PublisherOptions(enable_message_ordering=True)
            )
        return self._client_cache["publisher"]

    def _subscriber_client(self):
        from google.cloud import pubsub_v1

        if "subscriber" not in self._client_cache:
            self._ensure_creds_env()
            self._client_cache["subscriber"] = pubsub_v1.SubscriberClient()
        return self._client_cache["subscriber"]

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        """Release the cached Pub/Sub clients (gRPC channels, the publisher's batch thread) at
        the end of the run -- Dagster calls this even when a step failed. A no-op if no client
        was created; a cleanup error is logged as a warning, never raised."""
        cache = self._client_cache
        publisher = cache.pop("publisher", None)
        subscriber = cache.pop("subscriber", None)
        if publisher is not None:
            # stop(): send anything still batched and end the batch thread; __exit__: the
            # publisher's documented way to release its transport (it has no close()).
            for step in ("stop", "__exit__"):
                fn = getattr(publisher, step, None)
                if fn is None:
                    continue
                try:
                    fn() if step == "stop" else fn(None, None, None)
                except Exception as e:  # never fail the run on cleanup
                    _warn(context, f"PubsubResource: publisher {step}() failed during teardown: {e}")
        if subscriber is not None and hasattr(subscriber, "close"):
            try:
                subscriber.close()
            except Exception as e:
                _warn(context, f"PubsubResource: subscriber close() failed during teardown: {e}")

    def ensure_topic(
        self,
        project_id: str,
        topic_id: str,
        labels: Optional[Dict[str, str]] = None,
        message_retention_duration_seconds: Optional[int] = None,
        fail_if_exists: bool = False,
    ) -> Dict[str, Any]:
        """Create the topic if missing (idempotent by default). Returns {"topic_path", "action": "created"|"none", "labels"}.

        `fail_if_exists=True` raises `dg.Failure` instead of silently no-op'ing
        when the topic already exists -- the Airflow
        `PubSubCreateTopicOperator(fail_if_exists=True)` equivalent.
        """
        from google.api_core import exceptions as gax_exceptions

        client = self._publisher_client()
        topic_path = client.topic_path(project_id, topic_id)
        request: Dict[str, Any] = {"name": topic_path}
        if labels:
            request["labels"] = labels
        if message_retention_duration_seconds is not None:
            request["message_retention_duration"] = timedelta(seconds=message_retention_duration_seconds)
        try:
            topic = client.create_topic(request=request)
            return {"topic_path": topic_path, "action": "created", "labels": dict(topic.labels)}
        except gax_exceptions.AlreadyExists:
            if fail_if_exists:
                raise dg.Failure(
                    description=f"Pub/Sub topic already exists: {topic_path!r} (fail_if_exists=True)",
                    metadata={"topic_path": dg.MetadataValue.text(topic_path)},
                )
            topic = client.get_topic(request={"topic": topic_path})
            return {"topic_path": topic_path, "action": "none", "labels": dict(topic.labels)}

    def delete_topic(self, project_id: str, topic_id: str, fail_if_not_exists: bool = False) -> Dict[str, Any]:
        """Delete the topic if present (idempotent by default). Returns {"topic_path", "action": "deleted"|"none"}.

        `fail_if_not_exists=True` raises `dg.Failure` instead of silently
        no-op'ing when the topic is already gone -- the Airflow
        `PubSubDeleteTopicOperator(fail_if_not_exists=True)` equivalent.
        """
        from google.api_core import exceptions as gax_exceptions

        client = self._publisher_client()
        topic_path = client.topic_path(project_id, topic_id)
        try:
            client.delete_topic(request={"topic": topic_path})
            return {"topic_path": topic_path, "action": "deleted"}
        except gax_exceptions.NotFound:
            if fail_if_not_exists:
                raise dg.Failure(
                    description=f"Pub/Sub topic does not exist: {topic_path!r} (fail_if_not_exists=True)",
                    metadata={"topic_path": dg.MetadataValue.text(topic_path)},
                )
            return {"topic_path": topic_path, "action": "none"}

    def ensure_subscription(
        self,
        project_id: str,
        topic_id: str,
        subscription_id: str,
        ack_deadline_seconds: int = 10,
        push_endpoint: Optional[str] = None,
        fail_if_exists: bool = False,
    ) -> Dict[str, Any]:
        """Create the subscription on topic_id if missing (idempotent by default).

        Omitting push_endpoint creates a pull subscription (the default).
        Returns {"subscription_path", "action": "created"|"none", "type": "push"|"pull"}.

        `fail_if_exists=True` raises `dg.Failure` instead of silently
        no-op'ing when the subscription already exists -- the Airflow
        `PubSubCreateSubscriptionOperator(fail_if_exists=True)` equivalent.
        """
        from google.api_core import exceptions as gax_exceptions

        client = self._subscriber_client()
        topic_path = client.topic_path(project_id, topic_id)
        subscription_path = client.subscription_path(project_id, subscription_id)
        request: Dict[str, Any] = {
            "name": subscription_path,
            "topic": topic_path,
            "ack_deadline_seconds": ack_deadline_seconds,
        }
        if push_endpoint:
            request["push_config"] = {"push_endpoint": push_endpoint}
        try:
            client.create_subscription(request=request)
            action = "created"
        except gax_exceptions.AlreadyExists:
            if fail_if_exists:
                raise dg.Failure(
                    description=f"Pub/Sub subscription already exists: {subscription_path!r} (fail_if_exists=True)",
                    metadata={"subscription_path": dg.MetadataValue.text(subscription_path)},
                )
            client.get_subscription(request={"subscription": subscription_path})
            action = "none"
        return {"subscription_path": subscription_path, "action": action, "type": "push" if push_endpoint else "pull"}

    def publish(
        self,
        project_id: str,
        topic_id: str,
        data: Any,
        attributes: Optional[Dict[str, str]] = None,
        ordering_key: Optional[str] = None,
    ) -> str:
        """Publish one message to a topic and block until it's acknowledged by the
        service (or the publish fails). `data` is encoded to bytes (UTF-8) if given as
        a str; pass bytes directly for binary payloads. Returns the real message id.
        """
        client = self._publisher_client()
        topic_path = client.topic_path(project_id, topic_id)
        payload = data.encode("utf-8") if isinstance(data, str) else data
        kwargs: Dict[str, Any] = dict(attributes or {})
        if ordering_key is not None:
            kwargs["ordering_key"] = ordering_key
        future = client.publish(topic_path, payload, **kwargs)
        return future.result()

    def delete_subscription(
        self, project_id: str, subscription_id: str, fail_if_not_exists: bool = False
    ) -> Dict[str, Any]:
        """Delete the subscription if present (idempotent by default). Returns {"subscription_path", "action": "deleted"|"none"}.

        `fail_if_not_exists=True` raises `dg.Failure` instead of silently
        no-op'ing when the subscription is already gone -- the Airflow
        `PubSubDeleteSubscriptionOperator(fail_if_not_exists=True)` equivalent.
        """
        from google.api_core import exceptions as gax_exceptions

        client = self._subscriber_client()
        subscription_path = client.subscription_path(project_id, subscription_id)
        try:
            client.delete_subscription(request={"subscription": subscription_path})
            return {"subscription_path": subscription_path, "action": "deleted"}
        except gax_exceptions.NotFound:
            if fail_if_not_exists:
                raise dg.Failure(
                    description=f"Pub/Sub subscription does not exist: {subscription_path!r} (fail_if_not_exists=True)",
                    metadata={"subscription_path": dg.MetadataValue.text(subscription_path)},
                )
            return {"subscription_path": subscription_path, "action": "none"}


class PubsubResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a PubsubResource (Pub/Sub topic/subscription lifecycle helper) for use by other components."""

    resource_key: str = Field(default="pubsub_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    credentials_env_var: Optional[str] = Field(
        default=None,
        description="Env var pointing to a GCP service account JSON path. If unset, uses Application Default Credentials.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Pub/Sub Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = PubsubResource(credentials_env_var=self.credentials_env_var)
        return dg.Definitions(resources={self.resource_key: resource})
