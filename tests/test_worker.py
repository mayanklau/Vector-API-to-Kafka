import asyncio
from typing import Any

import pytest

from vector_kafka_connector.settings import Settings
from vector_kafka_connector.worker import ConnectorWorker


class FakeVectorClient:
    def get_components(self) -> list[dict[str, Any]]:
        return [
            {
                "component_id": "demo",
                "component_type": "source",
                "on_type": "demo_logs",
                "outputs": [],
                "metrics": {},
            }
        ]


class FakePublisher:
    published: list[tuple[str, str | None, dict[str, Any]]] = []

    def __init__(self, _: Settings) -> None:
        self.closed = False

    def ensure_topics(self) -> None:
        return None

    def publish(self, topic: str, key: str | None, value: dict[str, Any]) -> None:
        self.published.append((topic, key, value))

    def flush(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_component_poll_publishes_component_snapshot() -> None:
    FakePublisher.published = []
    settings = Settings(
        enable_component_poll=True,
        enable_metric_streams=False,
        enable_heartbeat_stream=False,
        enable_event_tap=False,
        vector_api_poll_interval_seconds=0.05,
        kafka_components_topic="components",
    )
    worker = ConnectorWorker(settings, FakeVectorClient(), FakePublisher)

    await worker.start()
    await asyncio.sleep(0.08)
    await worker.stop()

    assert FakePublisher.published
    topic, key, payload = FakePublisher.published[0]
    assert topic == "components"
    assert key == "demo"
    assert payload["kind"] == "component_snapshot"
    assert payload["component"]["component_id"] == "demo"
