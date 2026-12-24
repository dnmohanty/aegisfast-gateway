import asyncio
import json
import socket
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest_asyncio
import uvicorn

from app.config import Settings
from app.main import create_app
from app.metering.limiter import BudgetManager
from mock_upstream.server import create_mock_app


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
async def failover_stack() -> AsyncIterator[
    tuple[httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, Any]
]:
    primary_app = create_mock_app("mock-primary")
    secondary_app = create_mock_app("mock-secondary")
    p_port = _find_free_port()
    s_port = _find_free_port()
    gw_port = _find_free_port()

    async with (
        _run_uvicorn(primary_app, p_port) as p_url,
        _run_uvicorn(secondary_app, s_port) as s_url,
    ):
        settings = Settings(
            mock_upstream_url=p_url,
            mock_secondary_upstream_url=s_url,
            retry_max_attempts_per_target=2,
            retry_base_delay_ms=10,
            retry_max_delay_ms=50,
            circuit_failure_threshold=3,
            circuit_window_seconds=30,
            circuit_cooldown_seconds=0.25,
        )
        gw_app = create_app(settings)
        async with _run_uvicorn(gw_app, gw_port) as gw_url:
            async with (
                httpx.AsyncClient(base_url=gw_url, timeout=20.0) as gw_client,
                httpx.AsyncClient(base_url=p_url, timeout=20.0) as p_client,
                httpx.AsyncClient(base_url=s_url, timeout=20.0) as s_client,
            ):
                admin_headers = {"X-Admin-Key": settings.admin_master_key}
                await gw_client.post("/admin/circuits/reset", headers=admin_headers)
                await p_client.post("/internal/reset")
                await s_client.post("/internal/reset")
                yield gw_client, p_client, s_client, gw_app


async def _issue_key(gw_client: httpx.AsyncClient) -> tuple[uuid.UUID, str]:
    admin_headers = {"X-Admin-Key": Settings().admin_master_key}
    t_resp = await gw_client.post(
        "/admin/tenants",
        json={"name": f"p4-{uuid.uuid4().hex[:8]}"},
        headers=admin_headers,
    )
    assert t_resp.status_code == 201
    tenant_id = t_resp.json()["id"]

    k_resp = await gw_client.post(
        "/admin/keys",
        json={
            "tenant_id": tenant_id,
            "name": "p4-key",
            "allowed_models": [],
            "rpm_limit": 200,
            "tpm_limit": 500000,
            "budget_cap_usd": "5.000000",
        },
        headers=admin_headers,
    )
    assert k_resp.status_code == 201
    data = k_resp.json()
    return uuid.UUID(str(data["id"])), str(data["api_key"])


async def test_429_storm_fails_over_json_and_streaming(
    failover_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, p_client, s_client, gw_app = failover_stack
    _, api_key = await _issue_key(gw_client)
    auth = {
        "Authorization": f"Bearer {api_key}",
        "X-Mock-TTFT-Ms": "0",
        "X-Mock-Chunk-Delay-Ms": "0",
    }

    await p_client.post("/internal/chaos", json={"force_status": 429, "retry_after": 10})

    req_id_json = f"req-fo-json-{uuid.uuid4().hex[:8]}"
    resp = await gw_client.post(
        "/v1/chat/completions",
        headers={**auth, "X-Request-Id": req_id_json},
        json={
            "model": "chaos-chat",
            "messages": [{"role": "user", "content": "failover json"}],
            "max_tokens": 6,
        },
    )
    assert resp.status_code == 200
    assert resp.headers["x-gateway-primary-provider"] == "mock-primary"
    assert resp.headers["x-gateway-provider"] == "mock-secondary"
    assert resp.headers["x-gateway-attempts"] == "2"
    assert resp.headers["x-gateway-failover-reason"] == "mock-primary:http_429"

    req_id_sse = f"req-fo-sse-{uuid.uuid4().hex[:8]}"
    data_lines: list[str] = []
    async with gw_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={**auth, "X-Request-Id": req_id_sse},
        json={
            "model": "chaos-chat",
            "messages": [{"role": "user", "content": "failover sse"}],
            "stream": True,
            "max_tokens": 4,
        },
    ) as stream_resp:
        assert stream_resp.status_code == 200
        assert stream_resp.headers["x-gateway-primary-provider"] == "mock-primary"
        assert stream_resp.headers["x-gateway-provider"] == "mock-secondary"
        assert stream_resp.headers["x-gateway-failover-reason"] == "mock-primary:http_429"
        async for line in stream_resp.aiter_lines():
            if line.startswith("data: "):
                data_lines.append(line.removeprefix("data: "))

    assert data_lines[-1] == "[DONE]"
    usage_evt = json.loads(data_lines[-2])
    assert usage_evt["usage"]["completion_tokens"] == 4

    s_stats = (await s_client.get("/internal/stats")).json()
    assert s_stats["total_requests"] == 2

    await gw_app.state.ledger_writer.drain()

    async with gw_app.state.db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT primary_provider, served_provider, attempts, failover_reason
            FROM usage_ledger
            WHERE request_id = $1
            """,
            req_id_json,
        )
    assert row is not None
    assert row["primary_provider"] == "mock-primary"
    assert row["served_provider"] == "mock-secondary"
    assert row["attempts"] == 2
    assert row["failover_reason"] == "mock-primary:http_429"


async def test_transient_retry_recovers_and_400_does_not_retry(
    failover_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, p_client, s_client, _ = failover_stack
    _, api_key = await _issue_key(gw_client)
    auth = {"Authorization": f"Bearer {api_key}", "X-Mock-TTFT-Ms": "0"}

    await p_client.post("/internal/chaos", json={"force_status": 503, "fail_next_count": 1})
    recovered = await gw_client.post(
        "/v1/chat/completions",
        headers=auth,
        json={
            "model": "chaos-chat",
            "messages": [{"role": "user", "content": "transient 503"}],
            "max_tokens": 5,
        },
    )
    assert recovered.status_code == 200
    assert recovered.headers["x-gateway-provider"] == "mock-primary"
    assert recovered.headers["x-gateway-attempts"] == "2"
    assert "x-gateway-failover-reason" not in recovered.headers

    s_stats = (await s_client.get("/internal/stats")).json()
    assert s_stats["total_requests"] == 0

    await p_client.post("/internal/chaos", json={"force_status": 400})
    bad_req = await gw_client.post(
        "/v1/chat/completions",
        headers=auth,
        json={
            "model": "chaos-chat",
            "messages": [{"role": "user", "content": "non retryable 400"}],
            "max_tokens": 5,
        },
    )
    assert bad_req.status_code == 400
    assert bad_req.headers["x-gateway-attempts"] == "1"

    s_stats_after = (await s_client.get("/internal/stats")).json()
    assert s_stats_after["total_requests"] == 0


async def test_circuit_breaker_opens_sheds_load_and_half_open_recovers(
    failover_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, p_client, s_client, _ = failover_stack
    _, api_key = await _issue_key(gw_client)
    auth = {"Authorization": f"Bearer {api_key}", "X-Mock-TTFT-Ms": "0"}
    admin_headers = {"X-Admin-Key": Settings().admin_master_key}

    await p_client.post("/internal/chaos", json={"force_status": 503, "retry_after": 10})

    for idx in range(3):
        resp = await gw_client.post(
            "/v1/chat/completions",
            headers=auth,
            json={
                "model": "chaos-chat",
                "messages": [{"role": "user", "content": f"trip circuit {idx}"}],
                "max_tokens": 4,
            },
        )
        assert resp.status_code == 200
        assert resp.headers["x-gateway-provider"] == "mock-secondary"

    p_after_trip = (await p_client.get("/internal/stats")).json()["total_requests"]
    assert p_after_trip == 3

    circuits = (await gw_client.get("/admin/circuits", headers=admin_headers)).json()
    primary_cb = next(c for c in circuits if c["provider"] == "mock-primary")
    assert primary_cb["state"] == "OPEN"

    for idx in range(2):
        shed = await gw_client.post(
            "/v1/chat/completions",
            headers=auth,
            json={
                "model": "chaos-chat",
                "messages": [{"role": "user", "content": f"shed load {idx}"}],
                "max_tokens": 4,
            },
        )
        assert shed.status_code == 200
        assert shed.headers["x-gateway-provider"] == "mock-secondary"
        assert shed.headers["x-gateway-attempts"] == "1"
        assert shed.headers["x-gateway-failover-reason"] == "mock-primary:circuit_open"

    p_after_shed = (await p_client.get("/internal/stats")).json()["total_requests"]
    assert p_after_shed == 3

    await p_client.post("/internal/reset")
    await asyncio.sleep(0.30)

    probe = await gw_client.post(
        "/v1/chat/completions",
        headers=auth,
        json={
            "model": "chaos-chat",
            "messages": [{"role": "user", "content": "half open probe"}],
            "max_tokens": 4,
        },
    )
    assert probe.status_code == 200
    assert probe.headers["x-gateway-provider"] == "mock-primary"
    assert probe.headers["x-gateway-attempts"] == "1"

    circuits_after = (await gw_client.get("/admin/circuits", headers=admin_headers)).json()
    primary_after = next(c for c in circuits_after if c["provider"] == "mock-primary")
    assert primary_after["state"] == "CLOSED"

    s_stats = (await s_client.get("/internal/stats")).json()
    assert s_stats["total_requests"] == 5


async def test_all_circuits_open_returns_503_and_releases_budget(
    failover_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, p_client, s_client, gw_app = failover_stack
    key_id, api_key = await _issue_key(gw_client)
    auth = {"Authorization": f"Bearer {api_key}", "X-Mock-TTFT-Ms": "0"}

    await p_client.post("/internal/chaos", json={"force_status": 503, "retry_after": 10})
    await s_client.post("/internal/chaos", json={"force_status": 503, "retry_after": 10})

    for _ in range(3):
        failed = await gw_client.post(
            "/v1/chat/completions",
            headers=auth,
            json={
                "model": "chaos-chat",
                "messages": [{"role": "user", "content": "trip both"}],
                "max_tokens": 10,
            },
        )
        assert failed.status_code == 503

    p_before = (await p_client.get("/internal/stats")).json()["total_requests"]
    s_before = (await s_client.get("/internal/stats")).json()["total_requests"]

    rejected = await gw_client.post(
        "/v1/chat/completions",
        headers=auth,
        json={
            "model": "chaos-chat",
            "messages": [{"role": "user", "content": "both open"}],
            "max_tokens": 10,
        },
    )
    assert rejected.status_code == 503
    assert rejected.headers["x-gateway-attempts"] == "0"
    assert rejected.headers["x-gateway-failover-reason"] == "all_circuits_open"

    assert (await p_client.get("/internal/stats")).json()["total_requests"] == p_before
    assert (await s_client.get("/internal/stats")).json()["total_requests"] == s_before

    budget_manager: BudgetManager = gw_app.state.budget_manager
    state = await budget_manager.get_state(key_id)
    assert state.reserved_micros == 0
    assert state.spent_micros == 0
