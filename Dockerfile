FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY proto ./proto
COPY src ./src

RUN pip install --no-cache-dir -e . && \
    python -m grpc_tools.protoc -I proto \
      --python_out=src/vector_kafka_connector/generated \
      --grpc_python_out=src/vector_kafka_connector/generated \
      proto/observability.proto proto/event.proto

EXPOSE 8000
CMD ["uvicorn", "vector_kafka_connector.api:app", "--host", "0.0.0.0", "--port", "8000"]

