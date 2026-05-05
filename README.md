# Vector API to Kafka Connector

Backend connector for exposing the supported Vector Observability API metrics to frontend consumers and Kafka.

Vector's current Observability API is gRPC. This service connects to that API, normalizes the supported component and metric payloads, publishes them to Kafka, and exposes a small HTTP API that the frontend can call without depending on Vector gRPC details.

## Supported Backend Functionality

- Vector health probe through the compatibility HTTP `/health` endpoint.
- Vector metadata through `GetMeta`.
- Vector component inventory through `GetComponents`.
- Component metric streams through `StreamComponentMetrics`.
- Heartbeat stream through `StreamHeartbeat`.
- Optional output event tap through `StreamOutputEvents`.
- Kafka publication for normalized components, metrics, events, and heartbeats.
- Frontend-facing HTTP endpoints for health, readiness, meta, components, supported metrics, and service status.

Unsupported Databahn UI functionality should stay out of the frontend integration until the matching API can be mapped here.

## Quick Start

```bash
cp .env.example .env
make init
make test
make run
```

The HTTP API starts on `http://localhost:8000`.

## Local End-to-End Stack

```bash
docker compose up --build
```

This starts:

- Redpanda Kafka-compatible broker on `localhost:9092`.
- Vector with its Observability API enabled on `localhost:8686`.
- The connector API on `localhost:8000`.

## HTTP API

- `GET /health` - connector process health.
- `GET /ready` - checks Vector and Kafka dependencies.
- `GET /v1/meta` - Vector version and hostname.
- `GET /v1/components` - Vector sources, transforms, sinks, outputs, and totals.
- `GET /v1/supported-metrics` - metric names this backend supports.
- `GET /v1/status` - connector configuration and runtime switches.

## Kafka Topics

Defaults:

- `vector.components`
- `vector.metrics`
- `vector.events`
- `vector.heartbeats`

Each record is JSON with `schema_version`, `connector`, `observed_at`, and a payload-specific body.

## Configuration

All configuration is environment-driven. Start from `.env.example`.

Important switches:

- `ENABLE_COMPONENT_POLL=true` publishes component snapshots.
- `ENABLE_METRIC_STREAMS=true` publishes supported metric streams.
- `ENABLE_EVENT_TAP=false` keeps event tapping off by default because not every frontend view needs raw event payloads.
- `SUPPORTED_METRICS=...` is the pick-and-choose list for what this backend commits to supporting.

## Notes

Vector's API does not support authentication and should only be exposed in isolated environments. Keep `VECTOR_API_TARGET` private to the connector network in production.

