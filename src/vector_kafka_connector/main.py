import asyncio
import logging

from vector_kafka_connector.settings import get_settings
from vector_kafka_connector.vector_client import VectorClient
from vector_kafka_connector.worker import ConnectorWorker


async def main() -> None:
    settings = get_settings()
    logging.basicConfig(level=settings.log_level)
    worker = ConnectorWorker(settings, VectorClient(settings))
    await worker.start()
    try:
        await asyncio.Event().wait()
    finally:
        await worker.stop()


if __name__ == "__main__":
    asyncio.run(main())

