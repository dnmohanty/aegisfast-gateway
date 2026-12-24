.PHONY: sync infra-up infra-down dev mock lint typecheck test check docker-build sandbox

sync:
	uv sync

infra-up:
	docker compose up -d postgres redis

infra-down:
	docker compose down

dev:
	uv run uvicorn app.main:app --reload --host 0.0.0.0 --port 8000

mock:
	uv run uvicorn mock_upstream.server:app --reload --host 0.0.0.0 --port 9001

lint:
	uv run ruff check app mock_upstream scripts tests

typecheck:
	uv run mypy app mock_upstream scripts tests

test:
	uv run pytest -v

check: lint typecheck test

docker-build:
	docker build -t aegisfast-gateway:local .

sandbox:
	uv run python -m scripts.bootstrap_sandbox
