.PHONY: init test run proto docker-up docker-down

init:
	python -m venv .venv
	. .venv/bin/activate && pip install -e ".[dev]"
	. .venv/bin/activate && python -m grpc_tools.protoc -I proto --python_out=src/vector_kafka_connector/generated --grpc_python_out=src/vector_kafka_connector/generated proto/observability.proto proto/event.proto

proto:
	python -m grpc_tools.protoc -I proto --python_out=src/vector_kafka_connector/generated --grpc_python_out=src/vector_kafka_connector/generated proto/observability.proto proto/event.proto

test:
	pytest -q

run:
	uvicorn vector_kafka_connector.api:app --host 0.0.0.0 --port 8000

docker-up:
	docker compose up --build

docker-down:
	docker compose down -v

