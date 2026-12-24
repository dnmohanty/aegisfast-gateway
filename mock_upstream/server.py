import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

from fastapi import FastAPI, Query, Request, status
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field


class ChatMessage(BaseModel):
    role: str
    content: str


class StreamOptions(BaseModel):
    include_usage: bool = False


class ChatCompletionRequest(BaseModel):
    model: str = "mock-fast"
    messages: list[ChatMessage] = Field(min_length=1)
    stream: bool = False
    max_tokens: int | None = Field(default=None, gt=0)
    temperature: float | None = None
    stream_options: StreamOptions | None = None


class ChaosConfig(BaseModel):
    force_status: int | None = None
    fail_next_count: int | None = None
    ttft_ms: int = 10
    chunk_delay_ms: int = 5
    drop_after_chunks: int | None = None
    retry_after: int | None = None
    default_output_tokens: int = 24


class MockStats(BaseModel):
    total_requests: int = 0
    completed_streams: int = 0
    aborted_streams: int = 0
    active_streams: int = 0
    total_output_tokens: int = 0


def _parse_int_header(request: Request, name: str) -> int | None:
    raw = request.headers.get(name)
    if raw is None:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _pick_opt(primary: int | None, secondary: int | None, fallback: int | None) -> int | None:
    if primary is not None:
        return primary
    if secondary is not None:
        return secondary
    return fallback


def _pick_int(primary: int | None, secondary: int | None, fallback: int) -> int:
    if primary is not None:
        return primary
    if secondary is not None:
        return secondary
    return fallback


def _estimate_prompt_tokens(messages: list[ChatMessage]) -> int:
    words = sum(len(msg.content.split()) for msg in messages)
    return max(4, int(words * 1.3) + len(messages) * 4)


def create_mock_app(instance_name: str = "aegisfast-mock") -> FastAPI:
    mock_app = FastAPI(title=f"AegisFast Mock Upstream ({instance_name})", version="0.1.0")
    mock_app.state.chaos = ChaosConfig()
    mock_app.state.stats = MockStats()

    @mock_app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok", "instance": instance_name}

    @mock_app.get("/v1/models")
    async def list_models() -> dict[str, Any]:
        now = int(time.time())
        return {
            "object": "list",
            "data": [
                {"id": "mock-fast", "object": "model", "created": now, "owned_by": instance_name},
                {"id": "mock-chaos", "object": "model", "created": now, "owned_by": instance_name},
            ],
        }

    @mock_app.get("/internal/stats", response_model=MockStats)
    async def get_stats() -> MockStats:
        stats: MockStats = mock_app.state.stats
        return stats

    @mock_app.post("/internal/reset", response_model=MockStats)
    async def reset_state() -> MockStats:
        stats = MockStats()
        mock_app.state.chaos = ChaosConfig()
        mock_app.state.stats = stats
        return stats

    @mock_app.post("/internal/chaos", response_model=ChaosConfig)
    async def set_chaos(config: ChaosConfig) -> ChaosConfig:
        mock_app.state.chaos = config
        return config

    @mock_app.post("/v1/chat/completions", response_model=None)
    async def chat_completions(
        payload: ChatCompletionRequest,
        request: Request,
        force_status: int | None = Query(default=None),
        ttft_ms: int | None = Query(default=None),
        chunk_delay_ms: int | None = Query(default=None),
        drop_after_chunks: int | None = Query(default=None),
        retry_after: int | None = Query(default=None),
        output_tokens: int | None = Query(default=None),
    ) -> JSONResponse | StreamingResponse:
        stats: MockStats = mock_app.state.stats
        chaos: ChaosConfig = mock_app.state.chaos
        stats.total_requests += 1

        req_status = _pick_opt(
            force_status, _parse_int_header(request, "X-Mock-Force-Status"), None
        )
        eff_status = req_status
        if eff_status is None and chaos.force_status is not None:
            if chaos.fail_next_count is None:
                eff_status = chaos.force_status
            elif chaos.fail_next_count > 0:
                chaos.fail_next_count -= 1
                eff_status = chaos.force_status

        eff_ttft = _pick_int(ttft_ms, _parse_int_header(request, "X-Mock-TTFT-Ms"), chaos.ttft_ms)
        eff_delay = _pick_int(
            chunk_delay_ms,
            _parse_int_header(request, "X-Mock-Chunk-Delay-Ms"),
            chaos.chunk_delay_ms,
        )
        eff_drop = _pick_opt(
            drop_after_chunks,
            _parse_int_header(request, "X-Mock-Drop-After-Chunks"),
            chaos.drop_after_chunks,
        )
        eff_retry_after = _pick_opt(
            retry_after, _parse_int_header(request, "X-Mock-Retry-After"), chaos.retry_after
        )
        target_tokens = (
            output_tokens
            or _parse_int_header(request, "X-Mock-Output-Tokens")
            or payload.max_tokens
            or chaos.default_output_tokens
        )

        if eff_status is not None and eff_status >= 400:
            headers: dict[str, str] = {}
            if eff_retry_after is not None:
                headers["Retry-After"] = str(eff_retry_after)
            return JSONResponse(
                status_code=eff_status,
                headers=headers,
                content={
                    "error": {
                        "message": f"Injected upstream failure {eff_status}",
                        "type": "mock_upstream_error",
                        "code": str(eff_status),
                    }
                },
            )

        prompt_tokens = _estimate_prompt_tokens(payload.messages)
        completion_id = f"chatcmpl-{uuid.uuid4().hex[:16]}"
        created = int(time.time())

        if not payload.stream:
            if eff_ttft > 0:
                await asyncio.sleep(eff_ttft / 1000.0)
            tokens = [f"tok{i}" for i in range(target_tokens)]
            stats.total_output_tokens += target_tokens
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={
                    "id": completion_id,
                    "object": "chat.completion",
                    "created": created,
                    "model": payload.model,
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": " ".join(tokens)},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": target_tokens,
                        "total_tokens": prompt_tokens + target_tokens,
                    },
                },
            )

        include_usage = bool(payload.stream_options and payload.stream_options.include_usage)

        async def event_stream() -> AsyncIterator[str]:
            stats.active_streams += 1
            emitted = 0
            completed = False
            try:
                if eff_ttft > 0:
                    await asyncio.sleep(eff_ttft / 1000.0)
                for idx in range(target_tokens):
                    if await request.is_disconnected():
                        return
                    if eff_drop is not None and emitted >= eff_drop:
                        raise RuntimeError("Injected mid-stream upstream drop")
                    chunk = {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": payload.model,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"content": f"tok{idx} "},
                                "finish_reason": None,
                            }
                        ],
                    }
                    emitted += 1
                    stats.total_output_tokens += 1
                    yield f"data: {json.dumps(chunk)}\n\n"
                    if eff_delay > 0:
                        await asyncio.sleep(eff_delay / 1000.0)

                final_chunk: dict[str, Any] = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": payload.model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                }
                yield f"data: {json.dumps(final_chunk)}\n\n"

                if include_usage:
                    usage_chunk = {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": payload.model,
                        "choices": [],
                        "usage": {
                            "prompt_tokens": prompt_tokens,
                            "completion_tokens": emitted,
                            "total_tokens": prompt_tokens + emitted,
                        },
                    }
                    yield f"data: {json.dumps(usage_chunk)}\n\n"

                yield "data: [DONE]\n\n"
                completed = True
            finally:
                stats.active_streams -= 1
                if completed:
                    stats.completed_streams += 1
                else:
                    stats.aborted_streams += 1

        return StreamingResponse(
            event_stream(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return mock_app


app = create_mock_app()
