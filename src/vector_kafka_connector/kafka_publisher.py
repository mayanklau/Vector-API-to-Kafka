import json
from typing import Any

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from vector_kafka_connector.settings import Settings


class KafkaPublisher:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        kwargs: dict[str, Any] = {
            "bootstrap_servers": settings.kafka_bootstrap_servers,
            "client_id": settings.kafka_client_id,
            "security_protocol": settings.kafka_security_protocol,
            "value_serializer": lambda value: json.dumps(value, default=str).encode("utf-8"),
            "key_serializer": lambda value: value.encode("utf-8") if value else None,
            "acks": "all",
            "retries": 5,
        }
        if settings.kafka_username and settings.kafka_password:
            kwargs.update(
                {
                    "sasl_plain_username": settings.kafka_username,
                    "sasl_plain_password": settings.kafka_password,
                    "sasl_mechanism": "PLAIN",
                }
            )
        self.producer = KafkaProducer(**kwargs)

    def ensure_topics(self) -> None:
        admin = KafkaAdminClient(
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
            client_id=f"{self.settings.kafka_client_id}-admin",
        )
        topics = [
            self.settings.kafka_components_topic,
            self.settings.kafka_metrics_topic,
            self.settings.kafka_events_topic,
            self.settings.kafka_heartbeats_topic,
        ]
        existing = set(admin.list_topics())
        new_topics = [
            NewTopic(name=topic, num_partitions=3, replication_factor=1)
            for topic in topics
            if topic not in existing
        ]
        if not new_topics:
            admin.close()
            return
        try:
            admin.create_topics(new_topics=new_topics, validate_only=False)
        except TopicAlreadyExistsError:
            pass
        finally:
            admin.close()

    def publish(self, topic: str, key: str | None, value: dict[str, Any]) -> None:
        self.producer.send(topic, key=key, value=value)

    def flush(self) -> None:
        self.producer.flush()

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()

