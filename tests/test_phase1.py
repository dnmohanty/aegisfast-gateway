import json
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest
import pytest_asyncio

from app.config import Settings
from app.main import create_app
from mock_upstream.server import app as mock_app


@pytest_asyncio.fixture
async def gateway_client() -> AsyncIterator[httpx.AsyncClient]:
    settings = Settings()
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


@pytest_asyncio.fixture
async def mock_client() -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=mock_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://mock") as client:
        await client.post("/internal/reset")
        yield client


async def test_health_and_readiness(gateway_client: httpx.AsyncClient) -> None:
    health = await gateway_client.get("/healthz")
    assert health.status_code == 200
    assert health.json() == {"status": "ok"}

    ready = await gateway_client.get("/readyz")
    assert ready.status_code == 200
    assert ready.json()["status"] == "ready"
    assert ready.json()["checks"] == {"postgres": "ok", "redis": "ok"}


async def test_admin_auth_rejected_without_master_key(gateway_client: httpx.AsyncClient) -> None:
    resp = await gateway_client.get("/admin/keys")
    assert resp.status_code == 401


async def test_admin_tenant_and_key_lifecycle(gateway_client: httpx.AsyncClient) -> None:
    headers = {"X-Admin-Key": Settings().admin_master_key}
    tenant_name = f"tenant-{uuid.uuid4().hex[:8]}"

    t_resp = await gateway_client.post(
        "/admin/tenants", json={"name": tenant_name}, headers=headers
    )
    assert t_resp.status_code == 201
    tenant_id = t_resp.json()["id"]

    k_resp = await gateway_client.post(
        "/admin/keys",
        json={
            "tenant_id": tenant_id,
            "name": "primary-key",
            "allowed_models": ["fast-chat", "mock-fast"],
            "rpm_limit": 120,
            "tpm_limit": 200000,
            "budget_cap_usd": "5.000000",
        },
        headers=headers,
    )
    assert k_resp.status_code == 201
    created = k_resp.json()
    assert created["api_key"].startswith("agf_live_")
    assert created["key_prefix"] == created["api_key"][:16]
    key_id = created["id"]

    list_resp = await gateway_client.get(
        "/admin/keys", params={"tenant_id": tenant_id}, headers=headers
    )
    assert list_resp.status_code == 200
    items = list_resp.json()
    assert len(items) == 1
    assert "api_key" not in items[0]

    patch_resp = await gateway_client.patch(
        f"/admin/keys/{key_id}",
        json={"budget_cap_usd": "12.500000", "rpm_limit": 240},
        headers=headers,
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["budget_cap_usd"] == "12.500000"
    assert patch_resp.json()["rpm_limit"] == 240

    revoke_resp = await gateway_client.post(f"/admin/keys/{key_id}/revoke", headers=headers)
    assert revoke_resp.status_code == 200
    assert revoke_resp.json()["revoked_at"] is not None


async def test_mock_upstream_non_streaming_and_chaos(mock_client: httpx.AsyncClient) -> None:
    ok_resp = await mock_client.post(
        "/v1/chat/completions",
        json={
            "model": "mock-fast",
            "messages": [{"role": "user", "content": "hello gateway"}],
            "max_tokens": 8,
        },
    )
    assert ok_resp.status_code == 200
    body = ok_resp.json()
    assert body["usage"]["completion_tokens"] == 8

    err_resp = await mock_client.post(
        "/v1/chat/completions",
        params={"force_status": 429, "retry_after": 3},
        json={"model": "mock-fast", "messages": [{"role": "user", "content": "trigger 429"}]},
    )
    assert err_resp.status_code == 429
    assert err_resp.headers["retry-after"] == "3"


async def test_mock_upstream_streaming_with_usage(mock_client: httpx.AsyncClient) -> None:
    payload = {
        "model": "mock-fast",
        "messages": [{"role": "user", "content": "stream test"}],
        "stream": True,
        "max_tokens": 5,
        "stream_options": {"include_usage": True},
    }
    data_lines: list[str] = []
    async with mock_client.stream(
        "POST",
        "/v1/chat/completions",
        params={"ttft_ms": 0, "chunk_delay_ms": 0},
        json=payload,
    ) as resp:
        assert resp.status_code == 200
        async for line in resp.aiter_lines():
            if line.startswith("data: "):
                data_lines.append(line.removeprefix("data: "))

    assert data_lines[-1] == "[DONE]"
    usage_event = json.loads(data_lines[-2])
    assert usage_event["usage"]["completion_tokens"] == 5

    stats_resp = await mock_client.get("/internal/stats")
    assert stats_resp.json()["completed_streams"] == 1


async def test_mock_upstream_mid_stream_drop(mock_client: httpx.AsyncClient) -> None:
    payload = {
        "model": "mock-chaos",
        "messages": [{"role": "user", "content": "drop mid stream"}],
        "stream": True,
        "max_tokens": 10,
    }
    with pytest.raises(RuntimeError):
        async with mock_client.stream(
            "POST",
            "/v1/chat/completions",
            params={"ttft_ms": 0, "chunk_delay_ms": 0, "drop_after_chunks": 2},
            json=payload,
        ) as resp:
            async for _ in resp.aiter_lines():
                pass

    stats_resp = await mock_client.get("/internal/stats")
    assert stats_resp.json()["aborted_streams"] == 1
