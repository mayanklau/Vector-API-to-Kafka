import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import grpc
import httpx
from google.protobuf.json_format import MessageToDict

from vector_kafka_connector.settings import Settings

GENERATED_DIR = Path(__file__).with_name("generated")
if str(GENERATED_DIR) not in sys.path:
    sys.path.append(str(GENERATED_DIR))

from vector_kafka_connector.generated import observability_pb2, observability_pb2_grpc  # noqa: E402


METRIC_NAME_TO_PROTO = {
    "received_events_throughput": observability_pb2.METRIC_NAME_RECEIVED_EVENTS_THROUGHPUT,
    "sent_events_throughput": observability_pb2.METRIC_NAME_SENT_EVENTS_THROUGHPUT,
    "received_bytes_throughput": observability_pb2.METRIC_NAME_RECEIVED_BYTES_THROUGHPUT,
    "sent_bytes_throughput": observability_pb2.METRIC_NAME_SENT_BYTES_THROUGHPUT,
    "received_events_total": observability_pb2.METRIC_NAME_RECEIVED_EVENTS_TOTAL,
    "sent_events_total": observability_pb2.METRIC_NAME_SENT_EVENTS_TOTAL,
    "received_bytes_total": observability_pb2.METRIC_NAME_RECEIVED_BYTES_TOTAL,
    "sent_bytes_total": observability_pb2.METRIC_NAME_SENT_BYTES_TOTAL,
    "errors_total": observability_pb2.METRIC_NAME_ERRORS_TOTAL,
}

COMPONENT_TYPES = {
    observability_pb2.COMPONENT_TYPE_UNSPECIFIED: "unspecified",
    observability_pb2.COMPONENT_TYPE_SOURCE: "source",
    observability_pb2.COMPONENT_TYPE_TRANSFORM: "transform",
    observability_pb2.COMPONENT_TYPE_SINK: "sink",
}


class VectorClient:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        if settings.vector_api_insecure:
            self.channel = grpc.insecure_channel(settings.vector_api_target)
        else:
            self.channel = grpc.secure_channel(
                settings.vector_api_target, grpc.ssl_channel_credentials()
            )
        self.stub = observability_pb2_grpc.ObservabilityServiceStub(self.channel)

    async def http_health(self) -> dict[str, Any]:
        scheme = "http" if self.settings.vector_api_insecure else "https"
        url = f"{scheme}://{self.settings.vector_api_target}/health"
        async with httpx.AsyncClient(timeout=self.settings.vector_api_timeout_seconds) as client:
            response = await client.get(url)
            return {"status_code": response.status_code, "body": response.json()}

    def get_meta(self) -> dict[str, Any]:
        response = self.stub.GetMeta(
            observability_pb2.GetMetaRequest(),
            timeout=self.settings.vector_api_timeout_seconds,
        )
        return {"version": response.version, "hostname": response.hostname}

    def get_components(self, limit: int | None = None) -> list[dict[str, Any]]:
        response = self.stub.GetComponents(
            observability_pb2.GetComponentsRequest(
                limit=self.settings.vector_component_limit if limit is None else limit
            ),
            timeout=self.settings.vector_api_timeout_seconds,
        )
        return [self._component_to_dict(component) for component in response.components]

    def stream_heartbeats(self) -> Iterator[dict[str, Any]]:
        request = observability_pb2.StreamHeartbeatRequest(
            interval_ms=self.settings.vector_stream_interval_ms
        )
        for response in self.stub.StreamHeartbeat(request):
            yield MessageToDict(response, preserving_proto_field_name=True)

    def stream_metric(self, metric_name: str) -> Iterator[dict[str, Any]]:
        metric = METRIC_NAME_TO_PROTO[metric_name]
        request = observability_pb2.StreamComponentMetricsRequest(
            interval_ms=self.settings.vector_stream_interval_ms,
            metric=metric,
        )
        for response in self.stub.StreamComponentMetrics(request):
            payload = MessageToDict(response, preserving_proto_field_name=True)
            payload["metric_name"] = metric_name
            yield payload

    def stream_output_events(self) -> Iterator[dict[str, Any]]:
        request = observability_pb2.StreamOutputEventsRequest(
            outputs_patterns=self.settings.vector_output_patterns,
            limit=max(1, self.settings.vector_tap_limit),
            interval_ms=self.settings.vector_stream_interval_ms,
        )
        for response in self.stub.StreamOutputEvents(request):
            yield MessageToDict(response, preserving_proto_field_name=True)

    def _component_to_dict(self, component: Any) -> dict[str, Any]:
        metrics = component.metrics
        return {
            "component_id": component.component_id,
            "component_type": COMPONENT_TYPES.get(component.component_type, "unknown"),
            "on_type": component.on_type,
            "outputs": [
                {"output_id": output.output_id, "sent_events_total": output.sent_events_total}
                for output in component.outputs
            ],
            "metrics": {
                "received_bytes_total": metrics.received_bytes_total
                if metrics.HasField("received_bytes_total")
                else None,
                "received_events_total": metrics.received_events_total
                if metrics.HasField("received_events_total")
                else None,
                "sent_bytes_total": metrics.sent_bytes_total
                if metrics.HasField("sent_bytes_total")
                else None,
                "sent_events_total": metrics.sent_events_total
                if metrics.HasField("sent_events_total")
                else None,
            },
        }
