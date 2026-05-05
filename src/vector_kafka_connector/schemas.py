from datetime import datetime, timezone
from typing import Any

SCHEMA_VERSION = "1.0"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def envelope(connector: str, kind: str, body: dict[str, Any]) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "connector": connector,
        "kind": kind,
        "observed_at": utc_now(),
        **body,
    }

