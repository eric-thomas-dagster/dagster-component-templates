"""Kafka Resource component."""
from typing import Optional
import dagster as dg
from pydantic import Field


class KafkaResource(dg.ConfigurableResource):
    bootstrap_servers: str
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = ""
    sasl_username: str = ""
    sasl_password: str = ""
    ssl_ca_file: str = ""
    ssl_cert_file: str = ""
    ssl_key_file: str = ""
    schema_registry_url: str = ""
    schema_registry_username: str = ""
    schema_registry_password: str = ""

    def schema_registry(self):
        """A confluent-kafka client of the schema registry that describes the topics' messages."""
        if not self.schema_registry_url:
            raise ValueError("This Kafka connection has no schema_registry_url.")
        from confluent_kafka.schema_registry import SchemaRegistryClient

        settings = {"url": self.schema_registry_url}
        if self.schema_registry_username:
            settings["basic.auth.user.info"] = f"{self.schema_registry_username}:{self.schema_registry_password}"
        return SchemaRegistryClient(settings)

    def client_settings(self) -> dict:
        """Everything kafka-python needs to connect: addresses, login and TLS.

        For code that opens its own client: `KafkaProducer(**kafka.client_settings(), value_serializer=...)`.
        It holds the password, so don't log it."""
        cfg = {
            "bootstrap_servers": self.bootstrap_servers.split(","),
            "security_protocol": self.security_protocol,
        }
        if self.sasl_mechanism:
            cfg["sasl_mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            cfg["sasl_plain_username"] = self.sasl_username
            cfg["sasl_plain_password"] = self.sasl_password
        for name, path in (("ssl_cafile", self.ssl_ca_file), ("ssl_certfile", self.ssl_cert_file), ("ssl_keyfile", self.ssl_key_file)):
            if path:
                cfg[name] = path
        return cfg

    def confluent_settings(self) -> dict:
        """The same as client_settings(), in the names confluent-kafka uses: `Consumer({**kafka.confluent_settings(), "group.id": ...})`."""
        names = {
            "security_protocol": "security.protocol", "sasl_mechanism": "sasl.mechanism",
            "sasl_plain_username": "sasl.username", "sasl_plain_password": "sasl.password",
            "ssl_cafile": "ssl.ca.location", "ssl_certfile": "ssl.certificate.location", "ssl_keyfile": "ssl.key.location",
        }
        settings = self.client_settings()
        return {"bootstrap.servers": ",".join(settings.pop("bootstrap_servers")), **{names[k]: v for k, v in settings.items()}}

    def get_producer(self, **kwargs):
        from kafka import KafkaProducer
        return KafkaProducer(**{**self.client_settings(), **kwargs})

    def get_consumer(self, *topics, **kwargs):
        from kafka import KafkaConsumer
        return KafkaConsumer(*topics, **{**self.client_settings(), **kwargs})

    def observe(self, topic: str, consumer_group: str = "") -> dict:
        """Shared client interface for external_kafka_asset's `resource_key` seam:
        `.observe(topic) -> {data_version, **metadata}`. Mirrors that component's
        own native kafka-python fallback exactly, so swapping a resource_key in
        changes nothing about the signal: per-partition end offsets, JSON-encoded
        as a repartition-safe data_version (a single summed counter would look
        unchanged if a producer rebalanced partitions while total volume held
        steady). With a consumer_group also `consumer_lag`: the messages it still has to read."""
        import json

        from kafka import KafkaConsumer, TopicPartition

        consumer = self.get_consumer(**({"group_id": consumer_group, "enable_auto_commit": False} if consumer_group else {}))
        try:
            partitions = consumer.partitions_for_topic(topic) or set()
            tps = [TopicPartition(topic, p) for p in partitions]
            end_offsets = consumer.end_offsets(tps) if tps else {}
            behind = {}
            if consumer_group:
                first = consumer.beginning_offsets(tps) if tps else {}
                # Nothing confirmed yet, or confirmed messages since deleted: it starts at the first one there is.
                behind = {"consumer_group": consumer_group, "consumer_lag": int(sum(end_offsets[t] - max(consumer.committed(t) or 0, first[t]) for t in tps))}
        finally:
            consumer.close()
        offsets_by_partition = {str(tp.partition): int(off) for tp, off in end_offsets.items()}
        return {
            "data_version": json.dumps(offsets_by_partition, sort_keys=True),
            "partition_count": len(partitions),
            "total_end_offset": sum(end_offsets.values()),
            "topic": topic,
            **behind,
        }


class KafkaResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Kafka resource providing producer and consumer factories."""

    resource_key: str = Field(default="kafka_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    bootstrap_servers: str = Field(description="Comma-separated Kafka broker addresses, e.g. 'broker1:9092,broker2:9092'")
    security_protocol: Optional[str] = Field(default="PLAINTEXT", description="Security protocol: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL")
    sasl_mechanism: Optional[str] = Field(default=None, description="SASL mechanism: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512")
    sasl_username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the SASL username", json_schema_extra={"ui:widget": "env_var"})
    sasl_password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the SASL password", json_schema_extra={"ui:widget": "env_var"})
    ssl_ca_file: Optional[str] = Field(default=None, description="File with the certificate authority that signed the brokers' certificate (PEM), for SSL and SASL_SSL with a private one. Unset: the system's own list.")
    ssl_cert_file: Optional[str] = Field(default=None, description="File with this client's certificate (PEM), for brokers that identify clients by certificate")
    ssl_key_file: Optional[str] = Field(default=None, description="File with the private key of ssl_cert_file (PEM)")

    schema_registry_url: Optional[str] = Field(default=None, description="Address of the schema registry, for topics with Avro messages, e.g. 'https://registry.example.com'")
    schema_registry_username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the schema registry's user name or API key", json_schema_extra={"ui:widget": "env_var"})
    schema_registry_password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the schema registry's password or API secret", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Kafka Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = KafkaResource(
            bootstrap_servers=self.bootstrap_servers,
            security_protocol=self.security_protocol or "PLAINTEXT",
            sasl_mechanism=self.sasl_mechanism or "",
            sasl_username=dg.EnvVar(self.sasl_username_env_var) if self.sasl_username_env_var else "",
            sasl_password=dg.EnvVar(self.sasl_password_env_var) if self.sasl_password_env_var else "",
            ssl_ca_file=self.ssl_ca_file or "",
            ssl_cert_file=self.ssl_cert_file or "",
            ssl_key_file=self.ssl_key_file or "",
            schema_registry_url=self.schema_registry_url or "",
            schema_registry_username=dg.EnvVar(self.schema_registry_username_env_var) if self.schema_registry_username_env_var else "",
            schema_registry_password=dg.EnvVar(self.schema_registry_password_env_var) if self.schema_registry_password_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})
