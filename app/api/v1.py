import json
import time
import uuid
from decimal import Decimal
from typing import Annotated, Any

import httpx
from fastapi import APIRouter, Depends, Request, Response, status
from fastapi.responses import JSONResponse, StreamingResponse

from app.auth.service import authenticate_virtual_key, enforce_model_access
from app.metering.ledger import LedgerEntry, record_usage_entry
from app.routing.adapters import list_catalog_models, resolve_target
from app.schemas.chat import ChatCompletionRequest, VirtualKeyContext
from app.streaming.proxy import (
    StreamMetrics,
    UpstreamHTTPError,
    UpstreamStreamError,
    build_sse_response,
    open_upstream_stream,
)

router = APIRouter(prefix="/v1", tags=["openai"])


@router.get("/models")
async def list_models(
    key_ctx: Annotated[VirtualKeyContext, Depends(authenticate_virtual_key)],
) -> dict[str, Any]:
    return {"object": "list", "data": list_catalog_models(key_ctx.allowed_models)}


def _extract_passthrough_headers(request: Request) -> dict[str, str]:
    return {k: v for k, v in request.headers.items() if k.lower().startswith("x-mock-")}


def _decode_error_body(raw: bytes, status_code: int) -> dict[str, Any]:
    try:
        parsed = json.loads(raw.decode("utf-8"))
        if isinstance(parsed, dict):
            return parsed
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass
    return {
        "error": {
            "message": f"Upstream error ({status_code})",
            "type": "upstream_error",
            "code": str(status_code),
        }
    }


@router.post("/chat/completions", response_model=None)
async def chat_completions(
    payload: ChatCompletionRequest,
    request: Request,
    key_ctx: Annotated[VirtualKeyContext, Depends(authenticate_virtual_key)],
) -> Response:
    enforce_model_access(key_ctx, payload.model)
    settings = request.app.state.settings
    adapter, target = resolve_target(payload.model, settings)
    request_id = request.headers.get("X-Request-Id") or f"req_{uuid.uuid4().hex}"
    url = adapter.build_url(target.base_url)
    headers = adapter.build_headers(target.api_key, _extract_passthrough_headers(request))
    raw_payload = payload.model_dump(exclude_none=True)
    upstream_body = adapter.prepare_payload(raw_payload, target.model, stream=payload.stream)
    http_client: httpx.AsyncClient = request.app.state.http_client
    db_pool = request.app.state.db_pool
    shield_seconds = float(settings.cleanup_shield_seconds)

    if payload.stream:
        try:
            prepared = await open_upstream_stream(
                http_client=http_client,
                url=url,
                headers=headers,
                body=upstream_body,
                shield_seconds=shield_seconds,
            )
        except UpstreamHTTPError as exc:
            resp_headers = {
                "X-Request-Id": request_id,
                "X-Gateway-Provider": target.provider,
                "X-Gateway-Model": target.model,
            }
            if "retry-after" in {k.lower() for k in exc.headers}:
                for hk, hv in exc.headers.items():
                    if hk.lower() == "retry-after":
                        resp_headers["Retry-After"] = hv
            return JSONResponse(
                status_code=exc.status_code,
                headers=resp_headers,
                content=_decode_error_body(exc.body, exc.status_code),
            )
        except UpstreamStreamError as exc:
            return JSONResponse(
                status_code=status.HTTP_502_BAD_GATEWAY,
                headers={
                    "X-Request-Id": request_id,
                    "X-Gateway-Provider": target.provider,
                    "X-Gateway-Model": target.model,
                },
                content={
                    "error": {
                        "message": str(exc),
                        "type": "upstream_stream_error",
                        "request_id": request_id,
                    }
                },
            )

        async def _record_stream(metrics: StreamMetrics) -> None:
            await record_usage_entry(
                db_pool,
                LedgerEntry(
                    request_id=request_id,
                    tenant_id=key_ctx.tenant_id,
                    virtual_key_id=key_ctx.id,
                    requested_model=payload.model,
                    primary_provider=target.provider,
                    served_provider=target.provider,
                    served_model=target.model,
                    input_tokens=metrics.input_tokens,
                    output_tokens=metrics.output_tokens,
                    cost_usd=Decimal("0"),
                    status_code=metrics.status_code,
                    ttft_ms=metrics.ttft_ms,
                    duration_ms=metrics.duration_ms,
                    aborted_early=metrics.aborted_early,
                ),
            )

        sse_response: StreamingResponse = build_sse_response(
            prepared=prepared,
            request=request,
            request_id=request_id,
            provider=target.provider,
            model=target.model,
            shield_seconds=shield_seconds,
            on_finish=_record_stream,
        )
        return sse_response

    start_ts = time.perf_counter()
    try:
        upstream_resp = await http_client.post(url, headers=headers, json=upstream_body)
    except httpx.HTTPError as exc:
        return JSONResponse(
            status_code=status.HTTP_502_BAD_GATEWAY,
            headers={
                "X-Request-Id": request_id,
                "X-Gateway-Provider": target.provider,
                "X-Gateway-Model": target.model,
            },
            content={
                "error": {
                    "message": f"Upstream request failed: {exc}",
                    "type": "upstream_connection_error",
                    "request_id": request_id,
                }
            },
        )

    duration_ms = (time.perf_counter() - start_ts) * 1000.0
    resp_headers = {
        "X-Request-Id": request_id,
        "X-Gateway-Provider": target.provider,
        "X-Gateway-Model": target.model,
        "X-Gateway-TTFT-Ms": f"{duration_ms:.2f}",
    }
    if "retry-after" in upstream_resp.headers:
        resp_headers["Retry-After"] = upstream_resp.headers["retry-after"]

    if upstream_resp.status_code >= 400:
        return JSONResponse(
            status_code=upstream_resp.status_code,
            headers=resp_headers,
            content=_decode_error_body(upstream_resp.content, upstream_resp.status_code),
        )

    body = upstream_resp.json()
    usage = body.get("usage") if isinstance(body, dict) else None
    in_tokens = int(usage.get("prompt_tokens", 0)) if isinstance(usage, dict) else 0
    out_tokens = int(usage.get("completion_tokens", 0)) if isinstance(usage, dict) else 0

    await record_usage_entry(
        db_pool,
        LedgerEntry(
            request_id=request_id,
            tenant_id=key_ctx.tenant_id,
            virtual_key_id=key_ctx.id,
            requested_model=payload.model,
            primary_provider=target.provider,
            served_provider=target.provider,
            served_model=target.model,
            input_tokens=in_tokens,
            output_tokens=out_tokens,
            cost_usd=Decimal("0"),
            status_code=upstream_resp.status_code,
            ttft_ms=duration_ms,
            duration_ms=duration_ms,
        ),
    )
    return JSONResponse(status_code=upstream_resp.status_code, headers=resp_headers, content=body)
