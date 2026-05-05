import asyncio
import logging
from collections.abc import Callable
from typing import Any

from grpc import RpcError

from vector_kafka_connector.kafka_publisher import KafkaPublisher
from vector_kafka_connector.schemas import envelope
from vector_kafka_connector.settings import Settings
from vector_kafka_connector.vector_client import VectorClient

LOGGER = logging.getLogger(__name__)


class ConnectorWorker:
    def __init__(
        self,
        settings: Settings,
        vector_client: VectorClient,
        publisher_factory: Callable[[Settings], KafkaPublisher] = KafkaPublisher,
    ) -> None:
        self.settings = settings
        self.vector_client = vector_client
        self.publisher_factory = publisher_factory
        self._tasks: list[asyncio.Task[Any]] = []
        self._stop = asyncio.Event()
        self.publisher: KafkaPublisher | None = None

    async def start(self) -> None:
        self.publisher = await asyncio.to_thread(self.publisher_factory, self.settings)
        await asyncio.to_thread(self.publisher.ensure_topics)

        if self.settings.enable_component_poll:
            self._tasks.append(asyncio.create_task(self._component_loop()))
        if self.settings.enable_metric_streams:
            for metric_name in self.settings.supported_metrics:
                self._tasks.append(asyncio.create_task(self._stream_metric_loop(metric_name)))
        if self.settings.enable_heartbeat_stream:
            self._tasks.append(asyncio.create_task(self._heartbeat_loop()))
        if self.settings.enable_event_tap:
            self._tasks.append(asyncio.create_task(self._event_tap_loop()))

    async def stop(self) -> None:
        self._stop.set()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self.publisher:
            await asyncio.to_thread(self.publisher.close)

    async def _component_loop(self) -> None:
        while not self._stop.is_set():
            try:
                components = await asyncio.to_thread(self.vector_client.get_components)
                for component in components:
                    self._publish(
                        self.settings.kafka_components_topic,
                        component["component_id"],
                        envelope(
                            self.settings.connector_name,
                            "component_snapshot",
                            {"component": component},
                        ),
                    )
                self._flush()
            except Exception:
                LOGGER.exception("failed to publish component snapshot")
            await asyncio.sleep(self.settings.vector_api_poll_interval_seconds)

    async def _stream_metric_loop(self, metric_name: str) -> None:
        while not self._stop.is_set():
            try:
                for metric in self.vector_client.stream_metric(metric_name):
                    if self._stop.is_set():
                        break
                    self._publish(
                        self.settings.kafka_metrics_topic,
                        metric.get("component_id"),
                        envelope(
                            self.settings.connector_name,
                            "component_metric",
                            {"metric": metric},
                        ),
                    )
            except RpcError:
                LOGGER.exception("Vector metric stream ended: %s", metric_name)
            except Exception:
                LOGGER.exception("failed to stream Vector metric: %s", metric_name)
            await asyncio.sleep(2)

    async def _heartbeat_loop(self) -> None:
        while not self._stop.is_set():
            try:
                for heartbeat in self.vector_client.stream_heartbeats():
                    if self._stop.is_set():
                        break
                    self._publish(
                        self.settings.kafka_heartbeats_topic,
                        None,
                        envelope(
                            self.settings.connector_name,
                            "heartbeat",
                            {"heartbeat": heartbeat},
                        ),
                    )
            except RpcError:
                LOGGER.exception("Vector heartbeat stream ended")
            except Exception:
                LOGGER.exception("failed to stream Vector heartbeat")
            await asyncio.sleep(2)

    async def _event_tap_loop(self) -> None:
        while not self._stop.is_set():
            try:
                for event in self.vector_client.stream_output_events():
                    if self._stop.is_set():
                        break
                    tapped = event.get("tapped_event", {})
                    self._publish(
                        self.settings.kafka_events_topic,
                        tapped.get("component_id"),
                        envelope(
                            self.settings.connector_name,
                            "output_event",
                            {"event": event},
                        ),
                    )
            except RpcError:
                LOGGER.exception("Vector output event stream ended")
            except Exception:
                LOGGER.exception("failed to stream Vector output events")
            await asyncio.sleep(2)

    def _publish(self, topic: str, key: str | None, value: dict[str, Any]) -> None:
        if not self.publisher:
            raise RuntimeError("publisher is not initialized")
        self.publisher.publish(topic, key, value)

    def _flush(self) -> None:
        if self.publisher:
            self.publisher.flush()

