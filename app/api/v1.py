import json
import time
import uuid
from decimal import Decimal
from typing import Annotated, Any

import httpx
from fastapi import APIRouter, Depends, Request, Response, status
from fastapi.responses import JSONResponse, StreamingResponse

from app.auth.service import authenticate_virtual_key, enforce_model_access
from app.cache.exact import ExactRequestCache, build_cache_key, is_cacheable_request
from app.metering.ledger import LedgerEntry, LedgerWriter
from app.metering.limiter import BudgetManager, RateLimiter
from app.metering.pricing import (
    PricingService,
    compute_cost_micros,
    estimate_input_tokens,
    micros_to_usd,
    usd_to_micros,
)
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

    rate_limiter: RateLimiter = request.app.state.rate_limiter
    rpm_res = await rate_limiter.check_rpm(key_ctx.id, key_ctx.rpm_limit, request_id)
    if not rpm_res.allowed:
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            headers={
                "X-Request-Id": request_id,
                "Retry-After": str(rpm_res.retry_after_seconds),
                "X-RateLimit-Limit": str(rpm_res.limit),
                "X-RateLimit-Remaining": "0",
            },
            content={
                "error": {
                    "message": "Virtual key RPM limit exceeded",
                    "type": "rate_limit_exceeded",
                    "code": "rpm_limit_exceeded",
                    "request_id": request_id,
                }
            },
        )

    remaining_rpm = max(0, rpm_res.limit - rpm_res.current_count)
    ledger_writer: LedgerWriter = request.app.state.ledger_writer
    exact_cache: ExactRequestCache = request.app.state.exact_cache
    cache_header = request.headers.get("X-Cache")
    cacheable = is_cacheable_request(payload, cache_header)
    cache_key = build_cache_key(key_ctx.tenant_id, payload) if cacheable else ""

    if cacheable:
        hit_start = time.perf_counter()
        cached_body = await exact_cache.get(cache_key)
        if cached_body is not None:
            hit_ms = (time.perf_counter() - hit_start) * 1000.0
            await ledger_writer.write(
                LedgerEntry(
                    request_id=request_id,
                    tenant_id=key_ctx.tenant_id,
                    virtual_key_id=key_ctx.id,
                    requested_model=payload.model,
                    primary_provider=target.provider,
                    served_provider=target.provider,
                    served_model=target.model,
                    input_tokens=0,
                    output_tokens=0,
                    cost_usd=Decimal("0.000000"),
                    status_code=status.HTTP_200_OK,
                    ttft_ms=hit_ms,
                    duration_ms=hit_ms,
                    cache_hit=True,
                )
            )
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                headers={
                    "X-Request-Id": request_id,
                    "X-Gateway-Provider": target.provider,
                    "X-Gateway-Model": target.model,
                    "X-Gateway-TTFT-Ms": f"{hit_ms:.2f}",
                    "X-Cache": "HIT",
                    "X-Cost-Usd": "0.000000",
                    "X-RateLimit-Limit": str(rpm_res.limit),
                    "X-RateLimit-Remaining": str(remaining_rpm),
                },
                content=cached_body,
            )

    pricing_service: PricingService = request.app.state.pricing_service
    pricing = await pricing_service.get_pricing(target.provider, target.model)
    estimated_in = estimate_input_tokens(payload.messages)
    requested_out = payload.max_tokens or int(settings.default_max_output_tokens)
    capped_out = min(requested_out, int(settings.max_reservation_output_tokens))
    reserve_micros = compute_cost_micros(estimated_in, capped_out, pricing, round_up=True)
    cap_micros = usd_to_micros(key_ctx.budget_cap_usd)
    initial_spent_micros = usd_to_micros(key_ctx.spent_usd)

    budget_manager: BudgetManager = request.app.state.budget_manager
    reservation = await budget_manager.reserve(
        virtual_key_id=key_ctx.id,
        request_id=request_id,
        reserve_micros=reserve_micros,
        cap_micros=cap_micros,
        initial_spent_micros=initial_spent_micros,
    )
    if not reservation.allowed:
        return JSONResponse(
            status_code=status.HTTP_402_PAYMENT_REQUIRED,
            headers={
                "X-Request-Id": request_id,
                "X-Budget-Cap-Usd": str(micros_to_usd(cap_micros)),
                "X-Budget-Spent-Usd": str(micros_to_usd(reservation.spent_micros)),
                "X-RateLimit-Limit": str(rpm_res.limit),
                "X-RateLimit-Remaining": str(remaining_rpm),
            },
            content={
                "error": {
                    "message": "Virtual key USD budget cap exceeded",
                    "type": "budget_exceeded",
                    "code": "budget_cap_exceeded",
                    "request_id": request_id,
                }
            },
        )

    url = adapter.build_url(target.base_url)
    headers = adapter.build_headers(target.api_key, _extract_passthrough_headers(request))
    raw_payload = payload.model_dump(exclude_none=True)
    upstream_body = adapter.prepare_payload(raw_payload, target.model, stream=payload.stream)
    http_client: httpx.AsyncClient = request.app.state.http_client
    shield_seconds = float(settings.cleanup_shield_seconds)
    cache_status = "MISS" if cacheable else "BYPASS"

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
            await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=0)
            resp_headers = {
                "X-Request-Id": request_id,
                "X-Gateway-Provider": target.provider,
                "X-Gateway-Model": target.model,
                "X-Cache": cache_status,
                "X-RateLimit-Limit": str(rpm_res.limit),
                "X-RateLimit-Remaining": str(remaining_rpm),
            }
            for hk, hv in exc.headers.items():
                if hk.lower() == "retry-after":
                    resp_headers["Retry-After"] = hv
            return JSONResponse(
                status_code=exc.status_code,
                headers=resp_headers,
                content=_decode_error_body(exc.body, exc.status_code),
            )
        except UpstreamStreamError as exc:
            await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=0)
            return JSONResponse(
                status_code=status.HTTP_502_BAD_GATEWAY,
                headers={
                    "X-Request-Id": request_id,
                    "X-Gateway-Provider": target.provider,
                    "X-Gateway-Model": target.model,
                    "X-Cache": cache_status,
                    "X-RateLimit-Limit": str(rpm_res.limit),
                    "X-RateLimit-Remaining": str(remaining_rpm),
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
            final_in = metrics.input_tokens if metrics.input_tokens > 0 else estimated_in
            final_out = metrics.output_tokens
            actual_micros = compute_cost_micros(final_in, final_out, pricing, round_up=True)
            await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=actual_micros)
            await ledger_writer.write(
                LedgerEntry(
                    request_id=request_id,
                    tenant_id=key_ctx.tenant_id,
                    virtual_key_id=key_ctx.id,
                    requested_model=payload.model,
                    primary_provider=target.provider,
                    served_provider=target.provider,
                    served_model=target.model,
                    input_tokens=final_in,
                    output_tokens=final_out,
                    cost_usd=micros_to_usd(actual_micros),
                    status_code=metrics.status_code,
                    ttft_ms=metrics.ttft_ms,
                    duration_ms=metrics.duration_ms,
                    aborted_early=metrics.aborted_early,
                )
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
        sse_response.headers["X-Cache"] = cache_status
        sse_response.headers["X-RateLimit-Limit"] = str(rpm_res.limit)
        sse_response.headers["X-RateLimit-Remaining"] = str(remaining_rpm)
        return sse_response

    start_ts = time.perf_counter()
    try:
        upstream_resp = await http_client.post(url, headers=headers, json=upstream_body)
    except httpx.HTTPError as exc:
        await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=0)
        return JSONResponse(
            status_code=status.HTTP_502_BAD_GATEWAY,
            headers={
                "X-Request-Id": request_id,
                "X-Gateway-Provider": target.provider,
                "X-Gateway-Model": target.model,
                "X-Cache": cache_status,
                "X-RateLimit-Limit": str(rpm_res.limit),
                "X-RateLimit-Remaining": str(remaining_rpm),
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
        "X-Cache": cache_status,
        "X-RateLimit-Limit": str(rpm_res.limit),
        "X-RateLimit-Remaining": str(remaining_rpm),
    }
    if "retry-after" in upstream_resp.headers:
        resp_headers["Retry-After"] = upstream_resp.headers["retry-after"]

    if upstream_resp.status_code >= 400:
        await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=0)
        return JSONResponse(
            status_code=upstream_resp.status_code,
            headers=resp_headers,
            content=_decode_error_body(upstream_resp.content, upstream_resp.status_code),
        )

    body = upstream_resp.json()
    usage = body.get("usage") if isinstance(body, dict) else None
    in_tokens = int(usage.get("prompt_tokens", 0)) if isinstance(usage, dict) else estimated_in
    out_tokens = int(usage.get("completion_tokens", 0)) if isinstance(usage, dict) else 0
    actual_micros = compute_cost_micros(in_tokens, out_tokens, pricing, round_up=True)
    actual_usd = micros_to_usd(actual_micros)

    await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=actual_micros)
    if cacheable and isinstance(body, dict):
        await exact_cache.set(cache_key, body)

    await ledger_writer.write(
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
            cost_usd=actual_usd,
            status_code=upstream_resp.status_code,
            ttft_ms=duration_ms,
            duration_ms=duration_ms,
        )
    )
    resp_headers["X-Cost-Usd"] = str(actual_usd)
    return JSONResponse(status_code=upstream_resp.status_code, headers=resp_headers, content=body)
