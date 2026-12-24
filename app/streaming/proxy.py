import asyncio
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any

import httpx
from fastapi import Request
from fastapi.responses import StreamingResponse


class UpstreamHTTPError(Exception):
    def __init__(self, status_code: int, body: bytes, headers: dict[str, str]) -> None:
        super().__init__(f"Upstream returned HTTP {status_code}")
        self.status_code = status_code
        self.body = body
        self.headers = headers


class UpstreamStreamError(Exception):
    pass


@dataclass
class PreparedStream:
    upstream_resp: httpx.Response
    line_iter: AsyncIterator[str]
    first_data_line: str
    ttft_ms: float
    start_ts: float


@dataclass(frozen=True)
class StreamMetrics:
    input_tokens: int
    output_tokens: int
    emitted_chunks: int
    ttft_ms: float
    duration_ms: float
    aborted_early: bool
    mid_stream_error: bool
    status_code: int


def _parse_data_payload(data_line: str) -> tuple[bool, int | None, int | None, bool]:
    raw = data_line.removeprefix("data:").strip()
    if raw == "[DONE]":
        return False, None, None, True
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return False, None, None, False
    if not isinstance(parsed, dict):
        return False, None, None, False

    has_delta = False
    choices = parsed.get("choices")
    if isinstance(choices, list) and choices:
        first = choices[0]
        if isinstance(first, dict):
            delta = first.get("delta")
            if isinstance(delta, dict) and delta.get("content"):
                has_delta = True

    in_tokens: int | None = None
    out_tokens: int | None = None
    usage = parsed.get("usage")
    if isinstance(usage, dict):
        prompt_val = usage.get("prompt_tokens")
        comp_val = usage.get("completion_tokens")
        if isinstance(prompt_val, int):
            in_tokens = prompt_val
        if isinstance(comp_val, int):
            out_tokens = comp_val

    return has_delta, in_tokens, out_tokens, False


async def _run_shielded_cleanup(
    coro: Coroutine[Any, Any, None], shield_seconds: float
) -> None:
    task: asyncio.Task[None] = asyncio.create_task(coro)
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=shield_seconds)
    except (asyncio.CancelledError, TimeoutError, Exception):
        pass


async def open_upstream_stream(
    http_client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
    body: dict[str, Any],
    shield_seconds: float,
) -> PreparedStream:
    start_ts = time.perf_counter()
    req = http_client.build_request("POST", url, headers=headers, json=body)
    try:
        upstream_resp = await http_client.send(req, stream=True)
    except httpx.HTTPError as exc:
        raise UpstreamStreamError(f"Failed to connect to upstream: {exc}") from exc

    if upstream_resp.status_code >= 400:
        err_body = await upstream_resp.aread()
        err_headers = dict(upstream_resp.headers)
        err_status = upstream_resp.status_code
        await _run_shielded_cleanup(upstream_resp.aclose(), shield_seconds)
        raise UpstreamHTTPError(status_code=err_status, body=err_body, headers=err_headers)

    line_iter = upstream_resp.aiter_lines()
    try:
        async for line in line_iter:
            if line.startswith("data:"):
                ttft_ms = (time.perf_counter() - start_ts) * 1000.0
                return PreparedStream(
                    upstream_resp=upstream_resp,
                    line_iter=line_iter,
                    first_data_line=line,
                    ttft_ms=ttft_ms,
                    start_ts=start_ts,
                )
    except Exception as exc:
        await _run_shielded_cleanup(upstream_resp.aclose(), shield_seconds)
        raise UpstreamStreamError(f"Upstream stream failed before first byte: {exc}") from exc

    await _run_shielded_cleanup(upstream_resp.aclose(), shield_seconds)
    raise UpstreamStreamError("Upstream closed stream before emitting first byte")


def build_sse_response(
    prepared: PreparedStream,
    request: Request,
    request_id: str,
    provider: str,
    model: str,
    shield_seconds: float,
    on_finish: Callable[[StreamMetrics], Awaitable[None]] | None = None,
) -> StreamingResponse:
    async def event_generator() -> AsyncIterator[str]:
        input_tokens = 0
        output_tokens = 0
        emitted_chunks = 0
        saw_done = False
        aborted_early = False
        mid_stream_error = False

        def track_line(line: str) -> None:
            nonlocal input_tokens, output_tokens, emitted_chunks, saw_done
            has_delta, in_tok, out_tok, is_done = _parse_data_payload(line)
            if has_delta:
                emitted_chunks += 1
            if in_tok is not None:
                input_tokens = in_tok
            if out_tok is not None:
                output_tokens = out_tok
            if is_done:
                saw_done = True

        try:
            track_line(prepared.first_data_line)
            yield f"{prepared.first_data_line}\n\n"

            if not saw_done:
                async for line in prepared.line_iter:
                    if await request.is_disconnected():
                        aborted_early = True
                        break
                    if not line:
                        continue
                    if line.startswith("data:"):
                        track_line(line)
                        yield f"{line}\n\n"
                        if saw_done:
                            break
        except (asyncio.CancelledError, GeneratorExit):
            aborted_early = True
            raise
        except Exception as exc:
            mid_stream_error = True
            err_payload = {
                "error": {
                    "message": str(exc) or "Upstream stream interrupted",
                    "type": "upstream_stream_error",
                    "request_id": request_id,
                }
            }
            yield f"event: error\ndata: {json.dumps(err_payload)}\n\n"
            yield "data: [DONE]\n\n"
        finally:
            if not saw_done and not mid_stream_error:
                aborted_early = True
            duration_ms = (time.perf_counter() - prepared.start_ts) * 1000.0
            final_output = output_tokens if output_tokens > 0 else emitted_chunks
            metrics = StreamMetrics(
                input_tokens=input_tokens,
                output_tokens=final_output,
                emitted_chunks=emitted_chunks,
                ttft_ms=prepared.ttft_ms,
                duration_ms=duration_ms,
                aborted_early=aborted_early,
                mid_stream_error=mid_stream_error,
                status_code=200,
            )

            async def _finalize() -> None:
                await prepared.upstream_resp.aclose()
                if on_finish is not None:
                    await on_finish(metrics)

            await _run_shielded_cleanup(_finalize(), shield_seconds)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "X-Request-Id": request_id,
            "X-Gateway-Provider": provider,
            "X-Gateway-Model": model,
            "X-Gateway-TTFT-Ms": f"{prepared.ttft_ms:.2f}",
        },
    )
