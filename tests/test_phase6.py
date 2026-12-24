import asyncio
import socket
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest_asyncio
import uvicorn

from app.config import Settings
from app.main import create_app
from app.metering.ledger import LedgerEntry
from scripts.bootstrap_sandbox import bootstrap_sandbox


class _NoSignalServer(uvicorn.Server):
    def __init__(self, config: uvicorn.Config) -> None:
        super().__init__(config)
        self.ready_event = asyncio.Event()

    def install_signal_handlers(self) -> None:
        pass

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        await super().startup(sockets=sockets)
        self.ready_event.set()


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@asynccontextmanager
async def _run_uvicorn(asgi_app: Any, port: int) -> AsyncIterator[str]:
    config = uvicorn.Config(asgi_app, host="127.0.0.1", port=port, log_level="error")
    server = _NoSignalServer(config)
    task = asyncio.create_task(server.serve())
    await asyncio.wait_for(server.ready_event.wait(), timeout=10.0)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await task


@pytest_asyncio.fixture
async def live_gateway() -> AsyncIterator[tuple[httpx.AsyncClient, Any]]:
    gw_port = _find_free_port()
    settings = Settings()
    gw_app = create_app(settings)
    async with _run_uvicorn(gw_app, gw_port) as gw_url:
        async with httpx.AsyncClient(base_url=gw_url, timeout=15.0) as client:
            yield client, gw_app


def test_dockerfile_pins_uv_non_root_and_healthcheck() -> None:
    content = Path("Dockerfile").read_text(encoding="utf-8")
    assert "ghcr.io/astral-sh/uv:0.13.15" in content
    assert "uv sync --locked --no-install-project" in content
    assert "USER appuser" in content
    assert "HEALTHCHECK" in content
    assert "http://127.0.0.1:8000/healthz" in content


def test_ci_workflow_has_valid_healthchecks_and_gates() -> None:
    content = Path(".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "pg_isready -U aegis -d aegisfast" in content
    assert "redis-cli ping" in content
    assert "astral-sh/setup-uv@v10.4.2" in content
    assert "uv run ruff check" in content
    assert "uv run mypy" in content
    assert "uv run pytest -v" in content
    assert "docker build" in content


def test_caddyfile_disables_sse_buffering_and_routes_grafana() -> None:
    content = Path("deploy/Caddyfile").read_text(encoding="utf-8")
    assert "handle /grafana*" in content
    assert "reverse_proxy grafana:3000" in content
    assert "reverse_proxy gateway:8000" in content
    assert "flush_interval -1" in content


def test_prod_compose_builds_locally_without_missing_registry_image() -> None:
    content = Path("deploy/docker-compose.prod.yml").read_text(encoding="utf-8")
    assert "dockerfile: Dockerfile" in content
    assert "ghcr.io/dnmohanty/" not in content
    assert "pg_isready -U ${POSTGRES_USER:-aegis} -d ${POSTGRES_DB:-aegisfast}" in content
    assert "./Caddyfile:/etc/caddy/Caddyfile:ro" in content


async def test_sandbox_bootstrap_is_idempotent(
    live_gateway: tuple[httpx.AsyncClient, Any],
) -> None:
    client, _ = live_gateway
    admin_key = Settings().admin_master_key
    tenant_name = f"sandbox-{uuid.uuid4().hex[:8]}"

    first = await bootstrap_sandbox(
        client=client,
        admin_key=admin_key,
        tenant_name=tenant_name,
    )
    second = await bootstrap_sandbox(
        client=client,
        admin_key=admin_key,
        tenant_name=tenant_name,
    )

    assert first["tenant_id"] == second["tenant_id"]
    assert first["id"] != second["id"]
    assert first["api_key"].startswith("agf_live_")
    assert first["budget_cap_usd"] == "0.500000"
    assert first["rpm_limit"] == 20

    models_resp = await client.get(
        "/v1/models",
        headers={"Authorization": f"Bearer {second['api_key']}"},
    )
    assert models_resp.status_code == 200


async def test_ledger_writer_batches_and_coalesces_idempotently(
    live_gateway: tuple[httpx.AsyncClient, Any],
) -> None:
    client, gw_app = live_gateway
    admin_key = Settings().admin_master_key
    created = await bootstrap_sandbox(
        client=client,
        admin_key=admin_key,
        tenant_name=f"batch-{uuid.uuid4().hex[:8]}",
    )
    tenant_id = uuid.UUID(str(created["tenant_id"]))
    key_id = uuid.UUID(str(created["id"]))
    dup_req_id = f"dup-{uuid.uuid4().hex[:8]}"

    entries = [
        LedgerEntry(
            request_id=dup_req_id,
            tenant_id=tenant_id,
            virtual_key_id=key_id,
            requested_model="mock-fast",
            primary_provider="mock",
            served_provider="mock",
            served_model="mock-fast",
            input_tokens=10,
            output_tokens=20,
            cost_usd=Decimal("0.001250"),
            status_code=200,
            ttft_ms=5.0,
            duration_ms=10.0,
        ),
        LedgerEntry(
            request_id=dup_req_id,
            tenant_id=tenant_id,
            virtual_key_id=key_id,
            requested_model="mock-fast",
            primary_provider="mock",
            served_provider="mock",
            served_model="mock-fast",
            input_tokens=10,
            output_tokens=20,
            cost_usd=Decimal("0.001250"),
            status_code=200,
            ttft_ms=5.0,
            duration_ms=10.0,
        ),
        LedgerEntry(
            request_id=f"uniq-{uuid.uuid4().hex[:8]}",
            tenant_id=tenant_id,
            virtual_key_id=key_id,
            requested_model="mock-fast",
            primary_provider="mock",
            served_provider="mock",
            served_model="mock-fast",
            input_tokens=10,
            output_tokens=30,
            cost_usd=Decimal("0.002500"),
            status_code=200,
            ttft_ms=6.0,
            duration_ms=12.0,
        ),
    ]

    for item in entries:
        await gw_app.state.ledger_writer.write(item)
    await gw_app.state.ledger_writer.drain()

    await gw_app.state.ledger_writer.write(entries[0])
    await gw_app.state.ledger_writer.drain()

    async with gw_app.state.db_pool.acquire() as conn:
        row_count = await conn.fetchval(
            "SELECT COUNT(*) FROM usage_ledger WHERE virtual_key_id = $1", key_id
        )
        spent_usd = await conn.fetchval(
            "SELECT spent_usd FROM virtual_keys WHERE id = $1", key_id
        )

    assert row_count == 2
    assert Decimal(str(spent_usd)) == Decimal("0.003750")
