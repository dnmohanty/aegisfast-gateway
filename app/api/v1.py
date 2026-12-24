import json
import time
import uuid
from decimal import Decimal
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Request, Response, status
from fastapi.responses import JSONResponse, StreamingResponse
from opentelemetry.trace import Tracer

from app.auth.service import authenticate_virtual_key, enforce_model_access
from app.cache.exact import ExactRequestCache, build_cache_key, is_cacheable_request
from app.metering.ledger import LedgerEntry, LedgerWriter
from app.metering.limiter import BudgetManager, RateLimiter
from app.metering.pricing import (
    ModelPricing,
    PricingService,
    compute_cost_micros,
    estimate_input_tokens,
    micros_to_usd,
    usd_to_micros,
)
from app.routing.adapters import list_catalog_models, resolve_route_chain
from app.routing.executor import FailoverExecutor, RouteExecutionError
from app.schemas.chat import ChatCompletionRequest, VirtualKeyContext
from app.streaming.proxy import StreamMetrics, build_sse_response
from app.telemetry.metrics import GatewayMetrics
from app.telemetry.otel import finish_genai_span, start_genai_span

router = APIRouter(prefix="/v1", tags=["openai"])


@router.get("/models")
async def list_models(
    key_ctx: Annotated[VirtualKeyContext, Depends(authenticate_virtual_key)],
) -> dict[str, Any]:
    return {"object": "list", "data": list_catalog_models(key_ctx.allowed_models)}


def _extract_passthrough_headers(request: Request) -> dict[str, str]:
    return {k: v for k, v in request.headers.items() if k.lower().startswith("x-mock-")}


def _decode_error_body(
    raw: bytes | None, status_code: int, fallback_message: str
) -> dict[str, Any]:
    if raw is not None:
        try:
            parsed = json.loads(raw.decode("utf-8"))
            if isinstance(parsed, dict):
                return parsed
        except (UnicodeDecodeError, json.JSONDecodeError):
            pass
    return {
        "error": {
            "message": fallback_message,
            "type": "upstream_error",
            "code": str(status_code),
        }
    }


def _route_error_response(
    exc: RouteExecutionError,
    request_id: str,
    cache_status: str,
    rpm_limit: int,
    remaining_rpm: int,
) -> JSONResponse:
    headers: dict[str, str] = {
        "X-Request-Id": request_id,
        "X-Gateway-Primary-Provider": exc.primary_provider,
        "X-Gateway-Provider": exc.last_target.provider,
        "X-Gateway-Model": exc.last_target.model,
        "X-Gateway-Attempts": str(exc.attempts),
        "X-Cache": cache_status,
        "X-RateLimit-Limit": str(rpm_limit),
        "X-RateLimit-Remaining": str(remaining_rpm),
    }
    if exc.failover_reason:
        headers["X-Gateway-Failover-Reason"] = exc.failover_reason
    for hk, hv in exc.headers.items():
        if hk.lower() == "retry-after":
            headers["Retry-After"] = hv
    return JSONResponse(
        status_code=exc.status_code,
        headers=headers,
        content=_decode_error_body(exc.body, exc.status_code, exc.message),
    )


@router.post("/chat/completions", response_model=None)
async def chat_completions(
    payload: ChatCompletionRequest,
    request: Request,
    key_ctx: Annotated[VirtualKeyContext, Depends(authenticate_virtual_key)],
) -> Response:
    req_start = time.perf_counter()
    enforce_model_access(key_ctx, payload.model)
    settings = request.app.state.settings
    chain = resolve_route_chain(payload.model, settings)
    primary_target = chain[0].target
    request_id = request.headers.get("X-Request-Id") or f"req_{uuid.uuid4().hex}"
    gw_metrics: GatewayMetrics = request.app.state.metrics
    tracer: Tracer = request.app.state.tracer

    span = start_genai_span(
        tracer=tracer,
        request_model=payload.model,
        primary_provider=primary_target.provider,
        key_prefix=key_ctx.key_prefix,
        stream=payload.stream,
    )

    rate_limiter: RateLimiter = request.app.state.rate_limiter
    rpm_res = await rate_limiter.check_rpm(key_ctx.id, key_ctx.rpm_limit, request_id)
    if not rpm_res.allowed:
        elapsed_s = time.perf_counter() - req_start
        finish_genai_span(
            span=span,
            served_provider=primary_target.provider,
            served_model=primary_target.model,
            input_tokens=0,
            output_tokens=0,
            cache_hit=False,
            aborted_early=False,
            attempts=0,
            error_type="rpm_limit_exceeded",
        )
        gw_metrics.record_completion(
            provider=primary_target.provider,
            request_model=payload.model,
            served_model=primary_target.model,
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            cache_status="BYPASS",
            mode="stream" if payload.stream else "json",
            key_prefix=key_ctx.key_prefix,
            input_tokens=0,
            output_tokens=0,
            cost_usd=0.0,
            duration_seconds=elapsed_s,
            overhead_seconds=elapsed_s,
            error_type="rpm_limit_exceeded",
        )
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
        cached_body = await exact_cache.get(cache_key)
        if cached_body is not None:
            hit_s = time.perf_counter() - req_start
            hit_ms = hit_s * 1000.0
            await ledger_writer.write(
                LedgerEntry(
                    request_id=request_id,
                    tenant_id=key_ctx.tenant_id,
                    virtual_key_id=key_ctx.id,
                    requested_model=payload.model,
                    primary_provider=primary_target.provider,
                    served_provider=primary_target.provider,
                    served_model=primary_target.model,
                    input_tokens=0,
                    output_tokens=0,
                    cost_usd=Decimal("0.000000"),
                    status_code=status.HTTP_200_OK,
                    ttft_ms=hit_ms,
                    duration_ms=hit_ms,
                    attempts=1,
                    cache_hit=True,
                )
            )
            finish_genai_span(
                span=span,
                served_provider=primary_target.provider,
                served_model=primary_target.model,
                input_tokens=0,
                output_tokens=0,
                cache_hit=True,
                aborted_early=False,
                attempts=1,
                ttft_ms=hit_ms,
            )
            gw_metrics.record_completion(
                provider=primary_target.provider,
                request_model=payload.model,
                served_model=primary_target.model,
                status_code=status.HTTP_200_OK,
                cache_status="HIT",
                mode="cache",
                key_prefix=key_ctx.key_prefix,
                input_tokens=0,
                output_tokens=0,
                cost_usd=0.0,
                duration_seconds=hit_s,
                overhead_seconds=hit_s,
                ttft_seconds=hit_s,
            )
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                headers={
                    "X-Request-Id": request_id,
                    "X-Gateway-Primary-Provider": primary_target.provider,
                    "X-Gateway-Provider": primary_target.provider,
                    "X-Gateway-Model": primary_target.model,
                    "X-Gateway-Attempts": "1",
                    "X-Gateway-TTFT-Ms": f"{hit_ms:.2f}",
                    "X-Cache": "HIT",
                    "X-Cost-Usd": "0.000000",
                    "X-RateLimit-Limit": str(rpm_res.limit),
                    "X-RateLimit-Remaining": str(remaining_rpm),
                },
                content=cached_body,
            )

    pricing_service: PricingService = request.app.state.pricing_service
    pricing_by_target: dict[tuple[str, str], ModelPricing] = {}
    estimated_in = estimate_input_tokens(payload.messages)
    requested_out = payload.max_tokens or int(settings.default_max_output_tokens)
    capped_out = min(requested_out, int(settings.max_reservation_output_tokens))

    reserve_micros = 0
    for candidate in chain:
        t = candidate.target
        p = await pricing_service.get_pricing(t.provider, t.model)
        pricing_by_target[(t.provider, t.model)] = p
        cand_micros = compute_cost_micros(estimated_in, capped_out, p, round_up=True)
        if cand_micros > reserve_micros:
            reserve_micros = cand_micros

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
    gw_metrics.set_reserved_usd(
        key_ctx.key_prefix, float(micros_to_usd(reservation.reserved_micros))
    )
    if not reservation.allowed:
        elapsed_s = time.perf_counter() - req_start
        finish_genai_span(
            span=span,
            served_provider=primary_target.provider,
            served_model=primary_target.model,
            input_tokens=0,
            output_tokens=0,
            cache_hit=False,
            aborted_early=False,
            attempts=0,
            error_type="budget_cap_exceeded",
        )
        gw_metrics.record_completion(
            provider=primary_target.provider,
            request_model=payload.model,
            served_model=primary_target.model,
            status_code=status.HTTP_402_PAYMENT_REQUIRED,
            cache_status="BYPASS",
            mode="stream" if payload.stream else "json",
            key_prefix=key_ctx.key_prefix,
            input_tokens=0,
            output_tokens=0,
            cost_usd=0.0,
            duration_seconds=elapsed_s,
            overhead_seconds=elapsed_s,
            error_type="budget_cap_exceeded",
        )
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

    raw_payload = payload.model_dump(exclude_none=True)
    passthrough_headers = _extract_passthrough_headers(request)
    executor: FailoverExecutor = request.app.state.failover_executor
    shield_seconds = float(settings.cleanup_shield_seconds)
    cache_status = "MISS" if cacheable else "BYPASS"
    pre_upstream_s = time.perf_counter() - req_start

    if payload.stream:
        try:
            stream_res = await executor.execute_stream(
                chain=chain,
                raw_payload=raw_payload,
                passthrough_headers=passthrough_headers,
            )
        except RouteExecutionError as exc:
            rec = await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=0)
            gw_metrics.set_reserved_usd(
                key_ctx.key_prefix, float(micros_to_usd(rec.reserved_micros))
            )
            elapsed_s = time.perf_counter() - req_start
            err_type = f"http_{exc.status_code}"
            finish_genai_span(
                span=span,
                served_provider=exc.last_target.provider,
                served_model=exc.last_target.model,
                input_tokens=0,
                output_tokens=0,
                cache_hit=False,
                aborted_early=False,
                attempts=exc.attempts,
                failover_reason=exc.failover_reason,
                error_type=err_type,
            )
            gw_metrics.record_completion(
                provider=exc.last_target.provider,
                request_model=payload.model,
                served_model=exc.last_target.model,
                status_code=exc.status_code,
                cache_status=cache_status,
                mode="stream",
                key_prefix=key_ctx.key_prefix,
                input_tokens=0,
                output_tokens=0,
                cost_usd=0.0,
                duration_seconds=elapsed_s,
                overhead_seconds=pre_upstream_s,
                error_type=err_type,
            )
            return _route_error_response(
                exc=exc,
                request_id=request_id,
                cache_status=cache_status,
                rpm_limit=rpm_res.limit,
                remaining_rpm=remaining_rpm,
            )

        served_target = stream_res.served_target
        served_pricing = pricing_by_target[(served_target.provider, served_target.model)]
        if stream_res.failover_reason:
            gw_metrics.record_failover(
                primary_provider=stream_res.primary_provider,
                served_provider=served_target.provider,
                reason=stream_res.failover_reason,
            )

        async def _record_stream(metrics: StreamMetrics) -> None:
            post_start = time.perf_counter()
            final_in = metrics.input_tokens if metrics.input_tokens > 0 else estimated_in
            final_out = metrics.output_tokens
            actual_micros = compute_cost_micros(final_in, final_out, served_pricing, round_up=True)
            actual_usd = micros_to_usd(actual_micros)
            rec = await budget_manager.reconcile(
                key_ctx.id, request_id, actual_micros=actual_micros
            )
            gw_metrics.set_reserved_usd(
                key_ctx.key_prefix, float(micros_to_usd(rec.reserved_micros))
            )
            await ledger_writer.write(
                LedgerEntry(
                    request_id=request_id,
                    tenant_id=key_ctx.tenant_id,
                    virtual_key_id=key_ctx.id,
                    requested_model=payload.model,
                    primary_provider=stream_res.primary_provider,
                    served_provider=served_target.provider,
                    served_model=served_target.model,
                    input_tokens=final_in,
                    output_tokens=final_out,
                    cost_usd=actual_usd,
                    status_code=metrics.status_code,
                    ttft_ms=metrics.ttft_ms,
                    duration_ms=metrics.duration_ms,
                    attempts=stream_res.attempts,
                    failover_reason=stream_res.failover_reason,
                    aborted_early=metrics.aborted_early,
                )
            )
            post_s = time.perf_counter() - post_start
            if metrics.aborted_early:
                saved = max(0, requested_out - final_out)
                gw_metrics.record_abort_savings(
                    served_target.provider, served_target.model, saved
                )
            err_type = "mid_stream_error" if metrics.mid_stream_error else None
            finish_genai_span(
                span=span,
                served_provider=served_target.provider,
                served_model=served_target.model,
                input_tokens=final_in,
                output_tokens=final_out,
                cache_hit=False,
                aborted_early=metrics.aborted_early,
                attempts=stream_res.attempts,
                ttft_ms=metrics.ttft_ms,
                failover_reason=stream_res.failover_reason,
                error_type=err_type,
            )
            gw_metrics.record_completion(
                provider=served_target.provider,
                request_model=payload.model,
                served_model=served_target.model,
                status_code=metrics.status_code,
                cache_status=cache_status,
                mode="stream",
                key_prefix=key_ctx.key_prefix,
                input_tokens=final_in,
                output_tokens=final_out,
                cost_usd=float(actual_usd),
                duration_seconds=metrics.duration_ms / 1000.0,
                overhead_seconds=pre_upstream_s + post_s,
                ttft_seconds=metrics.ttft_ms / 1000.0,
                aborted_early=metrics.aborted_early,
                error_type=err_type or "",
            )

        sse_response: StreamingResponse = build_sse_response(
            prepared=stream_res.prepared,
            request=request,
            request_id=request_id,
            provider=served_target.provider,
            model=served_target.model,
            shield_seconds=shield_seconds,
            on_finish=_record_stream,
        )
        sse_response.headers["X-Gateway-Primary-Provider"] = stream_res.primary_provider
        sse_response.headers["X-Gateway-Attempts"] = str(stream_res.attempts)
        if stream_res.failover_reason:
            sse_response.headers["X-Gateway-Failover-Reason"] = stream_res.failover_reason
        sse_response.headers["X-Cache"] = cache_status
        sse_response.headers["X-RateLimit-Limit"] = str(rpm_res.limit)
        sse_response.headers["X-RateLimit-Remaining"] = str(remaining_rpm)
        return sse_response

    try:
        json_res = await executor.execute_json(
            chain=chain,
            raw_payload=raw_payload,
            passthrough_headers=passthrough_headers,
        )
    except RouteExecutionError as exc:
        rec = await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=0)
        gw_metrics.set_reserved_usd(key_ctx.key_prefix, float(micros_to_usd(rec.reserved_micros)))
        elapsed_s = time.perf_counter() - req_start
        err_type = f"http_{exc.status_code}"
        finish_genai_span(
            span=span,
            served_provider=exc.last_target.provider,
            served_model=exc.last_target.model,
            input_tokens=0,
            output_tokens=0,
            cache_hit=False,
            aborted_early=False,
            attempts=exc.attempts,
            failover_reason=exc.failover_reason,
            error_type=err_type,
        )
        gw_metrics.record_completion(
            provider=exc.last_target.provider,
            request_model=payload.model,
            served_model=exc.last_target.model,
            status_code=exc.status_code,
            cache_status=cache_status,
            mode="json",
            key_prefix=key_ctx.key_prefix,
            input_tokens=0,
            output_tokens=0,
            cost_usd=0.0,
            duration_seconds=elapsed_s,
            overhead_seconds=pre_upstream_s,
            error_type=err_type,
        )
        return _route_error_response(
            exc=exc,
            request_id=request_id,
            cache_status=cache_status,
            rpm_limit=rpm_res.limit,
            remaining_rpm=remaining_rpm,
        )

    post_start = time.perf_counter()
    served_target = json_res.served_target
    served_pricing = pricing_by_target[(served_target.provider, served_target.model)]
    if json_res.failover_reason:
        gw_metrics.record_failover(
            primary_provider=json_res.primary_provider,
            served_provider=served_target.provider,
            reason=json_res.failover_reason,
        )

    body = json_res.response.json()
    usage = body.get("usage") if isinstance(body, dict) else None
    in_tokens = int(usage.get("prompt_tokens", 0)) if isinstance(usage, dict) else estimated_in
    out_tokens = int(usage.get("completion_tokens", 0)) if isinstance(usage, dict) else 0
    actual_micros = compute_cost_micros(in_tokens, out_tokens, served_pricing, round_up=True)
    actual_usd = micros_to_usd(actual_micros)

    rec = await budget_manager.reconcile(key_ctx.id, request_id, actual_micros=actual_micros)
    gw_metrics.set_reserved_usd(key_ctx.key_prefix, float(micros_to_usd(rec.reserved_micros)))
    if cacheable and isinstance(body, dict):
        await exact_cache.set(cache_key, body)

    await ledger_writer.write(
        LedgerEntry(
            request_id=request_id,
            tenant_id=key_ctx.tenant_id,
            virtual_key_id=key_ctx.id,
            requested_model=payload.model,
            primary_provider=json_res.primary_provider,
            served_provider=served_target.provider,
            served_model=served_target.model,
            input_tokens=in_tokens,
            output_tokens=out_tokens,
            cost_usd=actual_usd,
            status_code=json_res.response.status_code,
            ttft_ms=json_res.duration_ms,
            duration_ms=json_res.duration_ms,
            attempts=json_res.attempts,
            failover_reason=json_res.failover_reason,
        )
    )

    post_s = time.perf_counter() - post_start
    total_s = time.perf_counter() - req_start
    finish_genai_span(
        span=span,
        served_provider=served_target.provider,
        served_model=served_target.model,
        input_tokens=in_tokens,
        output_tokens=out_tokens,
        cache_hit=False,
        aborted_early=False,
        attempts=json_res.attempts,
        ttft_ms=json_res.duration_ms,
        failover_reason=json_res.failover_reason,
    )
    gw_metrics.record_completion(
        provider=served_target.provider,
        request_model=payload.model,
        served_model=served_target.model,
        status_code=json_res.response.status_code,
        cache_status=cache_status,
        mode="json",
        key_prefix=key_ctx.key_prefix,
        input_tokens=in_tokens,
        output_tokens=out_tokens,
        cost_usd=float(actual_usd),
        duration_seconds=total_s,
        overhead_seconds=pre_upstream_s + post_s,
        ttft_seconds=json_res.duration_ms / 1000.0,
    )

    resp_headers: dict[str, str] = {
        "X-Request-Id": request_id,
        "X-Gateway-Primary-Provider": json_res.primary_provider,
        "X-Gateway-Provider": served_target.provider,
        "X-Gateway-Model": served_target.model,
        "X-Gateway-Attempts": str(json_res.attempts),
        "X-Gateway-TTFT-Ms": f"{json_res.duration_ms:.2f}",
        "X-Cache": cache_status,
        "X-Cost-Usd": str(actual_usd),
        "X-RateLimit-Limit": str(rpm_res.limit),
        "X-RateLimit-Remaining": str(remaining_rpm),
    }
    if json_res.failover_reason:
        resp_headers["X-Gateway-Failover-Reason"] = json_res.failover_reason
    return JSONResponse(
        status_code=json_res.response.status_code,
        headers=resp_headers,
        content=body,
    )
