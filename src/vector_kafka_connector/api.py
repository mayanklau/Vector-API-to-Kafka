import logging
from contextlib import asynccontextmanager
from typing import Any

import grpc
from fastapi import FastAPI, HTTPException

from vector_kafka_connector.settings import get_settings
from vector_kafka_connector.vector_client import METRIC_NAME_TO_PROTO, VectorClient
from vector_kafka_connector.worker import ConnectorWorker

settings = get_settings()
logging.basicConfig(level=settings.log_level)
vector_client = VectorClient(settings)
worker = ConnectorWorker(settings, vector_client)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await worker.start()
    try:
        yield
    finally:
        await worker.stop()


app = FastAPI(
    title="Vector API to Kafka Connector",
    version="0.1.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/ready")
async def ready() -> dict[str, Any]:
    try:
        vector_health = await vector_client.http_health()
        return {
            "status": "ready",
            "vector": vector_health,
            "kafka": {"configured": bool(settings.kafka_bootstrap_servers)},
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@app.get("/v1/meta")
async def meta() -> dict[str, Any]:
    return _grpc_call(vector_client.get_meta)


@app.get("/v1/components")
async def components(limit: int | None = None) -> dict[str, Any]:
    return {"components": _grpc_call(vector_client.get_components, limit)}


@app.get("/v1/supported-metrics")
async def supported_metrics() -> dict[str, list[str]]:
    configured = [metric for metric in settings.supported_metrics if metric in METRIC_NAME_TO_PROTO]
    return {"metrics": configured}


@app.get("/v1/status")
async def status() -> dict[str, Any]:
    return {
        "connector": settings.connector_name,
        "vector_api_target": settings.vector_api_target,
        "kafka_bootstrap_servers": settings.kafka_bootstrap_servers,
        "topics": {
            "components": settings.kafka_components_topic,
            "metrics": settings.kafka_metrics_topic,
            "events": settings.kafka_events_topic,
            "heartbeats": settings.kafka_heartbeats_topic,
        },
        "enabled": {
            "component_poll": settings.enable_component_poll,
            "metric_streams": settings.enable_metric_streams,
            "event_tap": settings.enable_event_tap,
            "heartbeat_stream": settings.enable_heartbeat_stream,
        },
        "supported_metrics": settings.supported_metrics,
    }


def _grpc_call(fn, *args):
    try:
        return fn(*args)
    except grpc.RpcError as exc:
        raise HTTPException(status_code=502, detail=exc.details()) from exc

