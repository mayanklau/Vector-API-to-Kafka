from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    connector_name: str = "vector-api-to-kafka"
    log_level: str = "INFO"

    vector_api_target: str = "localhost:8686"
    vector_api_insecure: bool = True
    vector_api_timeout_seconds: float = 5.0
    vector_api_poll_interval_seconds: float = 10.0
    vector_component_limit: int = 0
    vector_stream_interval_ms: int = 1000
    vector_output_patterns: list[str] = Field(default_factory=lambda: ["*"])
    vector_tap_limit: int = 100

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_client_id: str = "vector-api-to-kafka"
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_username: str | None = None
    kafka_password: str | None = None
    kafka_components_topic: str = "vector.components"
    kafka_metrics_topic: str = "vector.metrics"
    kafka_events_topic: str = "vector.events"
    kafka_heartbeats_topic: str = "vector.heartbeats"

    enable_component_poll: bool = True
    enable_metric_streams: bool = True
    enable_event_tap: bool = False
    enable_heartbeat_stream: bool = True
    supported_metrics: list[str] = Field(
        default_factory=lambda: [
            "received_events_throughput",
            "sent_events_throughput",
            "received_bytes_throughput",
            "sent_bytes_throughput",
            "received_events_total",
            "sent_events_total",
            "received_bytes_total",
            "sent_bytes_total",
            "errors_total",
        ]
    )

    @field_validator("supported_metrics", "vector_output_patterns", mode="before")
    @classmethod
    def split_csv(cls, value: object) -> object:
        if isinstance(value, str):
            return [item.strip() for item in value.split(",") if item.strip()]
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()

