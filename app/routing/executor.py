import asyncio
import random
import time
from dataclasses import dataclass
from typing import Any

import httpx

from app.config import Settings
from app.routing.adapters import ProviderTarget, RouteCandidate
from app.routing.circuit_breaker import RedisCircuitBreaker
from app.streaming.proxy import (
    PreparedStream,
    UpstreamHTTPError,
    UpstreamStreamError,
    open_upstream_stream,
)
from app.telemetry.metrics import GatewayMetrics

RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})


class RouteExecutionError(Exception):
    def __init__(
        self,
        status_code: int,
        body: bytes | None,
        message: str,
        headers: dict[str, str],
        primary_provider: str,
        last_target: ProviderTarget,
        attempts: int,
        failover_reason: str | None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.body = body
        self.message = message
        self.headers = headers
        self.primary_provider = primary_provider
        self.last_target = last_target
        self.attempts = attempts
        self.failover_reason = failover_reason


@dataclass(frozen=True)
class StreamRouteResult:
    prepared: PreparedStream
    primary_provider: str
    served_target: ProviderTarget
    attempts: int
    failover_reason: str | None


@dataclass(frozen=True)
class JsonRouteResult:
    response: httpx.Response
    duration_ms: float
    primary_provider: str
    served_target: ProviderTarget
    attempts: int
    failover_reason: str | None


def _parse_retry_after_seconds(headers: dict[str, str]) -> float | None:
    for key, val in headers.items():
        if key.lower() == "retry-after":
            try:
                parsed = float(val.strip())
                return max(0.0, parsed)
            except ValueError:
                return None
    return None


def _compute_backoff_seconds(
    attempt_index: int,
    base_delay_ms: int,
    max_delay_ms: int,
    retry_after_s: float | None,
    remaining_deadline_s: float,
) -> float | None:
    if remaining_deadline_s <= 0.05:
        return None
    max_wait_s = min(max_delay_ms / 1000.0, remaining_deadline_s)
    if retry_after_s is not None:
        if retry_after_s > max_wait_s:
            return None
        return retry_after_s
    exp_ms = min(max_delay_ms, base_delay_ms * (2**attempt_index))
    jittered_s = (exp_ms / 1000.0) * random.uniform(0.5, 1.0)
    if jittered_s > remaining_deadline_s:
        return None
    return jittered_s


class FailoverExecutor:
    def __init__(
        self,
        http_client: httpx.AsyncClient,
        circuit_breaker: RedisCircuitBreaker,
        settings: Settings,
        metrics: GatewayMetrics | None = None,
    ) -> None:
        self._http_client = http_client
        self._cb = circuit_breaker
        self._settings = settings
        self._metrics = metrics

    def _set_cb_metric(self, target: ProviderTarget, state: str) -> None:
        if self._metrics is not None:
            self._metrics.set_circuit_state(target.provider, target.model, state)

    async def execute_stream(
        self,
        chain: list[RouteCandidate],
        raw_payload: dict[str, Any],
        passthrough_headers: dict[str, str],
    ) -> StreamRouteResult:
        primary_provider = chain[0].target.provider
        deadline = time.monotonic() + float(self._settings.request_deadline_seconds)
        shield_seconds = float(self._settings.cleanup_shield_seconds)
        max_attempts = max(1, int(self._settings.retry_max_attempts_per_target))

        attempts = 0
        failover_reasons: list[str] = []
        last_status = 503
        last_body: bytes | None = None
        last_headers: dict[str, str] = {}
        last_message = "All upstream providers unavailable"
        last_target = chain[0].target
        all_skipped_by_cb = True

        for candidate in chain:
            target = candidate.target
            decision = await self._cb.allow_request(target.provider, target.model)
            self._set_cb_metric(target, decision.state)
            if not decision.allowed:
                failover_reasons.append(f"{target.provider}:circuit_open")
                last_target = target
                continue

            all_skipped_by_cb = False
            url = candidate.adapter.build_url(target.base_url)
            headers = candidate.adapter.build_headers(target.api_key, passthrough_headers)
            body = candidate.adapter.prepare_payload(raw_payload, target.model, stream=True)

            for attempt_idx in range(max_attempts):
                if time.monotonic() >= deadline:
                    failover_reasons.append(f"{target.provider}:deadline_exceeded")
                    last_status = 504
                    last_message = "Request deadline exceeded"
                    last_target = target
                    break

                attempts += 1
                last_target = target
                try:
                    prepared = await open_upstream_stream(
                        http_client=self._http_client,
                        url=url,
                        headers=headers,
                        body=body,
                        shield_seconds=shield_seconds,
                    )
                    next_state = await self._cb.record_success(target.provider, target.model)
                    self._set_cb_metric(target, next_state)
                    reason = ";".join(failover_reasons) if failover_reasons else None
                    return StreamRouteResult(
                        prepared=prepared,
                        primary_provider=primary_provider,
                        served_target=target,
                        attempts=attempts,
                        failover_reason=reason,
                    )
                except UpstreamHTTPError as exc:
                    last_status = exc.status_code
                    last_body = exc.body
                    last_headers = exc.headers
                    last_message = f"Upstream returned HTTP {exc.status_code}"

                    if exc.status_code not in RETRYABLE_STATUS_CODES:
                        raise RouteExecutionError(
                            status_code=exc.status_code,
                            body=exc.body,
                            message=last_message,
                            headers=exc.headers,
                            primary_provider=primary_provider,
                            last_target=target,
                            attempts=attempts,
                            failover_reason=";".join(failover_reasons) or None,
                        ) from exc

                    next_state = await self._cb.record_failure(target.provider, target.model)
                    self._set_cb_metric(target, next_state)
                    retry_after_s = _parse_retry_after_seconds(exc.headers)
                    remaining = deadline - time.monotonic()
                    if attempt_idx + 1 < max_attempts:
                        wait_s = _compute_backoff_seconds(
                            attempt_index=attempt_idx,
                            base_delay_ms=self._settings.retry_base_delay_ms,
                            max_delay_ms=self._settings.retry_max_delay_ms,
                            retry_after_s=retry_after_s,
                            remaining_deadline_s=remaining,
                        )
                        if wait_s is not None:
                            await asyncio.sleep(wait_s)
                            continue
                    failover_reasons.append(f"{target.provider}:http_{exc.status_code}")
                    break
                except UpstreamStreamError as exc:
                    last_status = 502
                    last_body = None
                    last_headers = {}
                    last_message = str(exc)
                    next_state = await self._cb.record_failure(target.provider, target.model)
                    self._set_cb_metric(target, next_state)
                    remaining = deadline - time.monotonic()
                    if attempt_idx + 1 < max_attempts:
                        wait_s = _compute_backoff_seconds(
                            attempt_index=attempt_idx,
                            base_delay_ms=self._settings.retry_base_delay_ms,
                            max_delay_ms=self._settings.retry_max_delay_ms,
                            retry_after_s=None,
                            remaining_deadline_s=remaining,
                        )
                        if wait_s is not None:
                            await asyncio.sleep(wait_s)
                            continue
                    failover_reasons.append(f"{target.provider}:upstream_error")
                    break

        joined_reasons = ";".join(failover_reasons) or None
        final_reason = "all_circuits_open" if all_skipped_by_cb else joined_reasons
        err_msg = "All upstream provider circuits are open" if all_skipped_by_cb else last_message
        raise RouteExecutionError(
            status_code=503 if all_skipped_by_cb else last_status,
            body=None if all_skipped_by_cb else last_body,
            message=err_msg,
            headers={} if all_skipped_by_cb else last_headers,
            primary_provider=primary_provider,
            last_target=last_target,
            attempts=attempts,
            failover_reason=final_reason,
        )

    async def execute_json(
        self,
        chain: list[RouteCandidate],
        raw_payload: dict[str, Any],
        passthrough_headers: dict[str, str],
    ) -> JsonRouteResult:
        primary_provider = chain[0].target.provider
        deadline = time.monotonic() + float(self._settings.request_deadline_seconds)
        max_attempts = max(1, int(self._settings.retry_max_attempts_per_target))

        attempts = 0
        failover_reasons: list[str] = []
        last_status = 503
        last_body: bytes | None = None
        last_headers: dict[str, str] = {}
        last_message = "All upstream providers unavailable"
        last_target = chain[0].target
        all_skipped_by_cb = True

        for candidate in chain:
            target = candidate.target
            decision = await self._cb.allow_request(target.provider, target.model)
            self._set_cb_metric(target, decision.state)
            if not decision.allowed:
                failover_reasons.append(f"{target.provider}:circuit_open")
                last_target = target
                continue

            all_skipped_by_cb = False
            url = candidate.adapter.build_url(target.base_url)
            headers = candidate.adapter.build_headers(target.api_key, passthrough_headers)
            body = candidate.adapter.prepare_payload(raw_payload, target.model, stream=False)

            for attempt_idx in range(max_attempts):
                if time.monotonic() >= deadline:
                    failover_reasons.append(f"{target.provider}:deadline_exceeded")
                    last_status = 504
                    last_message = "Request deadline exceeded"
                    last_target = target
                    break

                attempts += 1
                last_target = target
                start_ts = time.perf_counter()
                try:
                    resp = await self._http_client.post(url, headers=headers, json=body)
                except httpx.HTTPError as exc:
                    last_status = 502
                    last_body = None
                    last_headers = {}
                    last_message = f"Upstream request failed: {exc}"
                    next_state = await self._cb.record_failure(target.provider, target.model)
                    self._set_cb_metric(target, next_state)
                    remaining = deadline - time.monotonic()
                    if attempt_idx + 1 < max_attempts:
                        wait_s = _compute_backoff_seconds(
                            attempt_index=attempt_idx,
                            base_delay_ms=self._settings.retry_base_delay_ms,
                            max_delay_ms=self._settings.retry_max_delay_ms,
                            retry_after_s=None,
                            remaining_deadline_s=remaining,
                        )
                        if wait_s is not None:
                            await asyncio.sleep(wait_s)
                            continue
                    failover_reasons.append(f"{target.provider}:upstream_error")
                    break

                duration_ms = (time.perf_counter() - start_ts) * 1000.0
                if resp.status_code < 400:
                    next_state = await self._cb.record_success(target.provider, target.model)
                    self._set_cb_metric(target, next_state)
                    reason = ";".join(failover_reasons) if failover_reasons else None
                    return JsonRouteResult(
                        response=resp,
                        duration_ms=duration_ms,
                        primary_provider=primary_provider,
                        served_target=target,
                        attempts=attempts,
                        failover_reason=reason,
                    )

                resp_headers = dict(resp.headers)
                last_status = resp.status_code
                last_body = resp.content
                last_headers = resp_headers
                last_message = f"Upstream returned HTTP {resp.status_code}"

                if resp.status_code not in RETRYABLE_STATUS_CODES:
                    raise RouteExecutionError(
                        status_code=resp.status_code,
                        body=resp.content,
                        message=last_message,
                        headers=resp_headers,
                        primary_provider=primary_provider,
                        last_target=target,
                        attempts=attempts,
                        failover_reason=";".join(failover_reasons) or None,
                    )

                next_state = await self._cb.record_failure(target.provider, target.model)
                self._set_cb_metric(target, next_state)
                retry_after_s = _parse_retry_after_seconds(resp_headers)
                remaining = deadline - time.monotonic()
                if attempt_idx + 1 < max_attempts:
                    wait_s = _compute_backoff_seconds(
                        attempt_index=attempt_idx,
                        base_delay_ms=self._settings.retry_base_delay_ms,
                        max_delay_ms=self._settings.retry_max_delay_ms,
                        retry_after_s=retry_after_s,
                        remaining_deadline_s=remaining,
                    )
                    if wait_s is not None:
                        await asyncio.sleep(wait_s)
                        continue
                failover_reasons.append(f"{target.provider}:http_{resp.status_code}")
                break

        joined_reasons = ";".join(failover_reasons) or None
        final_reason = "all_circuits_open" if all_skipped_by_cb else joined_reasons
        err_msg = "All upstream provider circuits are open" if all_skipped_by_cb else last_message
        raise RouteExecutionError(
            status_code=503 if all_skipped_by_cb else last_status,
            body=None if all_skipped_by_cb else last_body,
            message=err_msg,
            headers={} if all_skipped_by_cb else last_headers,
            primary_provider=primary_provider,
            last_target=last_target,
            attempts=attempts,
            failover_reason=final_reason,
        )
