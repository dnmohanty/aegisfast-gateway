import asyncio
import json
import socket
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest_asyncio
import uvicorn
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from app.config import Settings
from app.main import create_app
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
async def obs_stack() -> AsyncIterator[
    tuple[httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, InMemorySpanExporter]
]:
    exporter = InMemorySpanExporter()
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
            retry_max_attempts_per_target=1,
            circuit_failure_threshold=2,
            circuit_cooldown_seconds=5.0,
        )
        gw_app = create_app(settings, span_exporter=exporter)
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
                exporter.clear()
                yield gw_client, p_client, s_client, exporter


async def _issue_key(gw_client: httpx.AsyncClient) -> tuple[str, str]:
    admin_headers = {"X-Admin-Key": Settings().admin_master_key}
    t_resp = await gw_client.post(
        "/admin/tenants",
        json={"name": f"p5-{uuid.uuid4().hex[:8]}"},
        headers=admin_headers,
    )
    assert t_resp.status_code == 201
    tenant_id = t_resp.json()["id"]

    k_resp = await gw_client.post(
        "/admin/keys",
        json={
            "tenant_id": tenant_id,
            "name": "p5-key",
            "allowed_models": [],
            "rpm_limit": 200,
            "tpm_limit": 500000,
            "budget_cap_usd": "5.000000",
        },
        headers=admin_headers,
    )
    assert k_resp.status_code == 201
    data = k_resp.json()
    return str(data["key_prefix"]), str(data["api_key"])


async def test_otel_genai_span_attributes_and_metadata_privacy(
    obs_stack: tuple[
        httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, InMemorySpanExporter
    ],
) -> None:
    gw_client, _, _, exporter = obs_stack
    key_prefix, api_key = await _issue_key(gw_client)
    secret_prompt = "TOP-SECRET-PROMPT-DO-NOT-LOG-98765"

    resp = await gw_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}", "X-Mock-TTFT-Ms": "0"},
        json={
            "model": "mock-fast",
            "messages": [{"role": "user", "content": secret_prompt}],
            "temperature": 0,
            "max_tokens": 7,
        },
    )
    assert resp.status_code == 200

    spans = exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    assert span.name == "chat mock-fast"
    assert span.kind == SpanKind.CLIENT
    assert span.status.status_code == StatusCode.OK

    attrs = dict(span.attributes or {})
    assert attrs["gen_ai.operation.name"] == "chat"
    assert attrs["gen_ai.provider.name"] == "mock"
    assert attrs["gen_ai.request.model"] == "mock-fast"
    assert attrs["gen_ai.response.model"] == "mock-fast"
    assert attrs["gen_ai.usage.output_tokens"] == 7
    assert int(str(attrs["gen_ai.usage.input_tokens"])) > 0
    assert attrs["gateway.key_prefix"] == key_prefix
    assert attrs["gateway.cache_hit"] is False
    assert attrs["gateway.aborted_early"] is False
    assert secret_prompt not in json.dumps(attrs)


async def test_prometheus_metrics_cover_failover_cache_and_abort(
    obs_stack: tuple[
        httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, InMemorySpanExporter
    ],
) -> None:
    gw_client, p_client, _, exporter = obs_stack
    _, api_key = await _issue_key(gw_client)
    auth = {"Authorization": f"Bearer {api_key}", "X-Mock-TTFT-Ms": "0"}

    cache_payload = {
        "model": "mock-fast",
        "messages": [{"role": "user", "content": "cache metric check"}],
        "temperature": 0,
        "max_tokens": 6,
    }
    r1 = await gw_client.post("/v1/chat/completions", headers=auth, json=cache_payload)
    r2 = await gw_client.post("/v1/chat/completions", headers=auth, json=cache_payload)
    assert r1.status_code == 200 and r2.status_code == 200
    assert r2.headers["x-cache"] == "HIT"

    await p_client.post("/internal/chaos", json={"force_status": 429, "retry_after": 10})
    fo = await gw_client.post(
        "/v1/chat/completions",
        headers=auth,
        json={
            "model": "chaos-chat",
            "messages": [{"role": "user", "content": "failover metric check"}],
            "max_tokens": 5,
        },
    )
    assert fo.status_code == 200
    assert fo.headers["x-gateway-provider"] == "mock-secondary"

    await p_client.post("/internal/reset")
    received = 0
    async with gw_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={**auth, "X-Mock-Chunk-Delay-Ms": "15"},
        json={
            "model": "mock-fast",
            "messages": [{"role": "user", "content": "abort metric check"}],
            "stream": True,
            "max_tokens": 120,
        },
    ) as stream_resp:
        assert stream_resp.status_code == 200
        async for line in stream_resp.aiter_lines():
            if line.startswith("data: "):
                received += 1
                if received >= 2:
                    break

    await asyncio.sleep(0.15)
    metrics_resp = await gw_client.get("/metrics")
    assert metrics_resp.status_code == 200
    body = metrics_resp.text

    expected_series = [
        "gen_ai_client_token_usage_total",
        "gen_ai_client_operation_duration_seconds_bucket",
        "gen_ai_client_operation_time_to_first_chunk_seconds_bucket",
        "gateway_proxy_overhead_seconds_bucket",
        "gateway_requests_total",
        "gateway_spend_usd_total",
        "gateway_reserved_usd",
        "gateway_circuit_state",
        "gateway_failovers_total",
        "gateway_tokens_saved_on_abort_total",
    ]
    for metric_name in expected_series:
        assert metric_name in body

    spans = exporter.get_finished_spans()
    assert any(dict(s.attributes or {}).get("gateway.cache_hit") is True for s in spans)
    assert any(dict(s.attributes or {}).get("gateway.aborted_early") is True for s in spans)


def test_grafana_dashboard_json_is_valid() -> None:
    dashboard_path = Path("deploy/grafana/dashboards/aegisfast.json")
    data = json.loads(dashboard_path.read_text(encoding="utf-8"))
    assert data["uid"] == "aegisfast-overview"
    assert len(data["panels"]) >= 8
    raw = json.dumps(data)
    assert "gen_ai_client_operation_time_to_first_chunk_seconds_bucket" in raw
    assert "gateway_proxy_overhead_seconds_bucket" in raw
    assert "gateway_tokens_saved_on_abort_total" in raw
