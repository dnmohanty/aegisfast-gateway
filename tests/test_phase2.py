import asyncio
import json
import socket
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest_asyncio
import uvicorn

from app.config import Settings
from app.main import create_app
from app.routing.adapters import GeminiAdapter, GroqAdapter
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
                httpx.AsyncClient(base_url=gw_url, timeout=15.0) as gw_client,
                httpx.AsyncClient(base_url=mock_url, timeout=15.0) as mock_client,
            ):
                await mock_client.post("/internal/reset")
                yield gw_client, mock_client, gw_app


async def _issue_virtual_key(
    gw_client: httpx.AsyncClient,
    allowed_models: list[str] | None = None,
) -> tuple[str, str]:
    admin_headers = {"X-Admin-Key": Settings().admin_master_key}
    tenant_resp = await gw_client.post(
        "/admin/tenants",
        json={"name": f"t-{uuid.uuid4().hex[:8]}"},
        headers=admin_headers,
    )
    assert tenant_resp.status_code == 201
    tenant_id = tenant_resp.json()["id"]

    key_resp = await gw_client.post(
        "/admin/keys",
        json={
            "tenant_id": tenant_id,
            "name": "phase2-key",
            "allowed_models": allowed_models or [],
            "rpm_limit": 120,
            "tpm_limit": 200000,
            "budget_cap_usd": "10.000000",
        },
        headers=admin_headers,
    )
    assert key_resp.status_code == 201
    data = key_resp.json()
    return str(data["id"]), str(data["api_key"])


def test_provider_adapters_normalize_payloads() -> None:
    groq = GroqAdapter()
    groq_body = groq.prepare_payload(
        {
            "model": "groq-fast",
            "messages": [{"role": "user", "content": "hi"}],
            "temperature": 0,
            "logprobs": True,
            "top_logprobs": 2,
            "logit_bias": {"12": 1.0},
            "stream": True,
        },
        target_model="openai/gpt-oss-20b",
        stream=True,
    )
    assert groq_body["model"] == "openai/gpt-oss-20b"
    assert groq_body["temperature"] == 1e-8
    assert "logprobs" not in groq_body
    assert "top_logprobs" not in groq_body
    assert "logit_bias" not in groq_body
    assert groq_body["stream_options"] == {"include_usage": True}

    gemini = GeminiAdapter()
    gemini_body = gemini.prepare_payload(
        {
            "model": "gemini-flash",
            "messages": [{"role": "user", "content": "hi"}],
            "user": "u-123",
            "logit_bias": {"1": 0.5},
            "stream": True,
        },
        target_model="gemini-3.8-flash",
        stream=True,
    )
    assert gemini_body["model"] == "gemini-3.8-flash"
    assert "user" not in gemini_body
    assert "logit_bias" not in gemini_body
    assert gemini_body["stream_options"] == {"include_usage": True}


async def test_auth_cache_and_revocation_invalidation(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, _, _ = live_stack
    key_id, api_key = await _issue_virtual_key(gw_client, allowed_models=["mock-fast"])
    auth_headers = {"Authorization": f"Bearer {api_key}"}

    models_resp = await gw_client.get("/v1/models", headers=auth_headers)
    assert models_resp.status_code == 200
    assert [m["id"] for m in models_resp.json()["data"]] == ["mock-fast"]

    denied = await gw_client.post(
        "/v1/chat/completions",
        headers=auth_headers,
        json={"model": "mock-chaos", "messages": [{"role": "user", "content": "nope"}]},
    )
    assert denied.status_code == 403

    admin_headers = {"X-Admin-Key": Settings().admin_master_key}
    rev = await gw_client.post(f"/admin/keys/{key_id}/revoke", headers=admin_headers)
    assert rev.status_code == 200

    after_revoke = await gw_client.get("/v1/models", headers=auth_headers)
    assert after_revoke.status_code == 401


async def test_proxy_non_streaming_and_pre_first_byte_error(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, _, _ = live_stack
    _, api_key = await _issue_virtual_key(gw_client)
    headers = {"Authorization": f"Bearer {api_key}"}

    ok_resp = await gw_client.post(
        "/v1/chat/completions",
        headers={**headers, "X-Mock-TTFT-Ms": "0"},
        json={
            "model": "mock-fast",
            "messages": [{"role": "user", "content": "non stream"}],
            "max_tokens": 6,
        },
    )
    assert ok_resp.status_code == 200
    assert ok_resp.headers["x-gateway-provider"] == "mock"
    assert "x-gateway-ttft-ms" in ok_resp.headers
    assert ok_resp.json()["usage"]["completion_tokens"] == 6

    err_resp = await gw_client.post(
        "/v1/chat/completions",
        headers={**headers, "X-Mock-Force-Status": "429", "X-Mock-Retry-After": "4"},
        json={
            "model": "mock-fast",
            "messages": [{"role": "user", "content": "trigger pre-first-byte 429"}],
            "stream": True,
        },
    )
    assert err_resp.status_code == 429
    assert err_resp.headers["retry-after"] == "4"


async def test_proxy_sse_streaming_and_mid_stream_error_channel(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, _, _ = live_stack
    _, api_key = await _issue_virtual_key(gw_client)
    headers = {
        "Authorization": f"Bearer {api_key}",
        "X-Mock-TTFT-Ms": "0",
        "X-Mock-Chunk-Delay-Ms": "0",
    }

    lines: list[str] = []
    async with gw_client.stream(
        "POST",
        "/v1/chat/completions",
        headers=headers,
        json={
            "model": "mock-fast",
            "messages": [{"role": "user", "content": "stream through gateway"}],
            "stream": True,
            "max_tokens": 5,
        },
    ) as resp:
        assert resp.status_code == 200
        assert resp.headers["x-accel-buffering"] == "no"
        assert resp.headers["cache-control"] == "no-cache"
        async for line in resp.aiter_lines():
            if line.startswith("data: "):
                lines.append(line.removeprefix("data: "))

    assert lines[-1] == "[DONE]"
    usage_event = json.loads(lines[-2])
    assert usage_event["usage"]["completion_tokens"] == 5

    raw_events: list[str] = []
    async with gw_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={**headers, "X-Mock-Drop-After-Chunks": "2"},
        json={
            "model": "mock-chaos",
            "messages": [{"role": "user", "content": "mid stream failure"}],
            "stream": True,
            "max_tokens": 12,
        },
    ) as resp:
        assert resp.status_code == 200
        async for line in resp.aiter_lines():
            if line:
                raw_events.append(line)

    assert any(line == "event: error" for line in raw_events)
    assert raw_events[-1] == "data: [DONE]"


async def test_shielded_cancellation_aborts_upstream_promptly(
    live_stack: tuple[httpx.AsyncClient, httpx.AsyncClient, Any],
) -> None:
    gw_client, mock_client, gw_app = live_stack
    _, api_key = await _issue_virtual_key(gw_client)
    request_id = f"req-cancel-{uuid.uuid4().hex[:8]}"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "X-Request-Id": request_id,
        "X-Mock-TTFT-Ms": "0",
        "X-Mock-Chunk-Delay-Ms": "15",
    }

    received = 0
    async with gw_client.stream(
        "POST",
        "/v1/chat/completions",
        headers=headers,
        json={
            "model": "mock-fast",
            "messages": [{"role": "user", "content": "abort mid stream"}],
            "stream": True,
            "max_tokens": 200,
        },
    ) as resp:
        assert resp.status_code == 200
        async for line in resp.aiter_lines():
            if line.startswith("data: "):
                received += 1
                if received >= 3:
                    break

    disconnect_ts = time.perf_counter()
    abort_elapsed_ms: float | None = None
    for _ in range(60):
        stats = (await mock_client.get("/internal/stats")).json()
        if stats["aborted_streams"] >= 1 and stats["active_streams"] == 0:
            abort_elapsed_ms = (time.perf_counter() - disconnect_ts) * 1000.0
            break
        await asyncio.sleep(0.01)

    assert abort_elapsed_ms is not None
    assert abort_elapsed_ms < 250.0
    final_stats = (await mock_client.get("/internal/stats")).json()
    assert final_stats["total_output_tokens"] < 25

    row = None
    for _ in range(30):
        async with gw_app.state.db_pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT aborted_early, output_tokens FROM usage_ledger WHERE request_id = $1",
                request_id,
            )
        if row is not None:
            break
        await asyncio.sleep(0.02)

    assert row is not None
    assert row["aborted_early"] is True
    assert row["output_tokens"] >= 3
