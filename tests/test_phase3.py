import asyncio
import socket
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

import httpx
import pytest_asyncio
import uvicorn

from app.config import Settings
from app.main import create_app
from app.metering.limiter import BudgetManager
from app.metering.pricing import micros_to_usd, usd_to_micros
from mock_upstream.server import app as mock_app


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
async def live_stack() -> AsyncIterator[tuple[httpx.AsyncClient, httpx.AsyncClient, Any]]:
    mock_port = _find_free_port()
    gw_port = _find_free_port()
    async with _run_uvicorn(mock_app, mock_port) as mock_url:
        settings = Settings(mock_upstream_url=mock_url)
        gw_app = create_app(settings)
        async with _run_uvicorn(gw_app, gw_port) as gw_url:
            async with (
                httpx.AsyncClient(base_url=gw_url, timeout=20.0) as gw_client,
                httpx.AsyncClient(base_url=mock_url, timeout=20.0) as mock_client,
            ):
                await mock_client.post("/internal/reset")
                yield gw_client, mock_client, gw_app


async def _issue_key(
    gw_client: httpx.AsyncClient,
    rpm_limit: int = 200,
    budget_cap_usd: str = "1.000000",
) -> tuple[uuid.UUID, str]:
    admin_headers = {"X-Admin-Key": Settings().admin_master_key}
    t_resp = await gw_client.post(
        "/admin/tenants",
        json={"name": f"p3-{uuid.uuid4().hex[:8]}"},
        headers=admin_headers,
    )
    assert t_resp.status_code == 201
    tenant_id = t_resp.json()["id"]

    k_resp = await gw_client.post(
        "/admin/keys",
        json={
            "tenant_id": tenant_id,
            "name": "p3-key",
            "allowed_models": [],
            "rpm_limit": rpm_limit,
            "tpm_limit": 500000,
            "budget_cap_usd": budget_cap_usd,
        },
        headers=admin_headers,
    )
    assert k_resp.status_code == 201
    data = k_resp.json()
    return uuid.UUID(str(data["id"])), str(data["api_key"])


async def test_sliding_window_rpm_limiter(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, _, _ = live_stack
    _, api_key = await _issue_key(gw_client, rpm_limit=3, budget_cap_usd="5.000000")
    headers = {"Authorization": f"Bearer {api_key}", "X-Mock-TTFT-Ms": "0"}

    statuses: list[int] = []
    retry_after_values: list[int] = []
    for idx in range(5):
        resp = await gw_client.post(
            "/v1/chat/completions",
            headers=headers,
            json={
                "model": "mock-fast",
                "messages": [{"role": "user", "content": f"rpm test {idx}"}],
                "max_tokens": 4,
            },
        )
        statuses.append(resp.status_code)
        if resp.status_code == 429:
            retry_after_values.append(int(resp.headers["retry-after"]))

    assert statuses.count(200) == 3
    assert statuses.count(429) == 2
    assert all(val >= 1 for val in retry_after_values)


async def test_concurrent_two_phase_budget_integrity(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, _, gw_app = live_stack
    cap_usd = Decimal("0.002000")
    key_id, api_key = await _issue_key(
        gw_client, rpm_limit=500, budget_cap_usd=str(cap_usd)
    )
    headers = {"Authorization": f"Bearer {api_key}", "X-Mock-TTFT-Ms": "5"}

    async def send_one(idx: int) -> httpx.Response:
        return await gw_client.post(
            "/v1/chat/completions",
            headers=headers,
            json={
                "model": "mock-fast",
                "messages": [{"role": "user", "content": f"burst request number {idx}"}],
                "max_tokens": 1000,
            },
        )

    responses = await asyncio.gather(*(send_one(i) for i in range(50)))
    ok_count = sum(1 for r in responses if r.status_code == 200)
    blocked_count = sum(1 for r in responses if r.status_code == 402)

    assert ok_count > 0
    assert blocked_count > 0
    assert ok_count + blocked_count == 50

    await gw_app.state.ledger_writer.drain()

    budget_manager: BudgetManager = gw_app.state.budget_manager
    state = await budget_manager.get_state(key_id)
    assert state.reserved_micros == 0
    assert state.spent_micros <= usd_to_micros(cap_usd)
    assert state.spent_micros > 0

    async with gw_app.state.db_pool.acquire() as conn:
        db_spent = await conn.fetchval(
            "SELECT spent_usd FROM virtual_keys WHERE id = $1", key_id
        )
        ledger_sum = await conn.fetchval(
            "SELECT COALESCE(SUM(cost_usd), 0) FROM usage_ledger WHERE virtual_key_id = $1",
            key_id,
        )

    assert Decimal(str(db_spent)) == micros_to_usd(state.spent_micros)
    assert Decimal(str(ledger_sum)) == Decimal(str(db_spent))
    assert Decimal(str(db_spent)) <= cap_usd


async def test_failed_upstream_releases_budget_reservation(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, _, gw_app = live_stack
    key_id, api_key = await _issue_key(gw_client, budget_cap_usd="1.000000")

    resp = await gw_client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {api_key}",
            "X-Mock-Force-Status": "503",
        },
        json={
            "model": "mock-fast",
            "messages": [{"role": "user", "content": "fail cleanly"}],
            "max_tokens": 500,
        },
    )
    assert resp.status_code == 503

    budget_manager: BudgetManager = gw_app.state.budget_manager
    state = await budget_manager.get_state(key_id)
    assert state.reserved_micros == 0
    assert state.spent_micros == 0


async def test_lease_reaper_sweeps_orphaned_reservations(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    _, _, gw_app = live_stack
    budget_manager: BudgetManager = gw_app.state.budget_manager
    fake_key_id = uuid.uuid4()
    req_id = f"orphan-{uuid.uuid4().hex[:8]}"

    res = await budget_manager.reserve(
        virtual_key_id=fake_key_id,
        request_id=req_id,
        reserve_micros=5000,
        cap_micros=10000,
        initial_spent_micros=0,
        lease_ttl_seconds=0.05,
    )
    assert res.allowed is True
    assert res.reserved_micros == 5000

    await asyncio.sleep(0.08)
    reaped = await budget_manager.reap_expired_leases()
    assert reaped >= 1

    state = await budget_manager.get_state(fake_key_id)
    assert state.reserved_micros == 0
    assert state.spent_micros == 0


async def test_exact_canonical_hash_cache_hit_and_tenant_isolation(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, mock_client, gw_app = live_stack
    key1_id, api_key_1 = await _issue_key(gw_client, budget_cap_usd="1.000000")
    _, api_key_2 = await _issue_key(gw_client, budget_cap_usd="1.000000")

    payload = {
        "model": "mock-fast",
        "messages": [{"role": "user", "content": "deterministic cache prompt"}],
        "temperature": 0,
        "max_tokens": 10,
    }

    r1 = await gw_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key_1}", "X-Mock-TTFT-Ms": "0"},
        json=payload,
    )
    assert r1.status_code == 200
    assert r1.headers["x-cache"] == "MISS"
    cost_first = Decimal(r1.headers["x-cost-usd"])
    assert cost_first > 0

    r2 = await gw_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key_1}", "X-Mock-TTFT-Ms": "0"},
        json=payload,
    )
    assert r2.status_code == 200
    assert r2.headers["x-cache"] == "HIT"
    assert r2.headers["x-cost-usd"] == "0.000000"
    assert r2.json() == r1.json()

    r3 = await gw_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key_2}", "X-Mock-TTFT-Ms": "0"},
        json=payload,
    )
    assert r3.status_code == 200
    assert r3.headers["x-cache"] == "MISS"

    r4 = await gw_client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {api_key_1}",
            "X-Cache": "bypass",
            "X-Mock-TTFT-Ms": "0",
        },
        json=payload,
    )
    assert r4.status_code == 200
    assert r4.headers["x-cache"] == "BYPASS"

    stats = (await mock_client.get("/internal/stats")).json()
    assert stats["total_requests"] == 3

    await gw_app.state.ledger_writer.drain()

    async with gw_app.state.db_pool.acquire() as conn:
        hit_count = await conn.fetchval(
            "SELECT COUNT(*) FROM usage_ledger WHERE virtual_key_id = $1 AND cache_hit = TRUE",
            key1_id,
        )
    assert hit_count == 1
