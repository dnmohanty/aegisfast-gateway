from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

CIRCUIT_STATE_MAP: dict[str, int] = {
    "CLOSED": 0,
    "HALF_OPEN": 1,
    "OPEN": 2,
}

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0)
OVERHEAD_BUCKETS = (0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25)


class GatewayMetrics:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()

        self.token_usage = Counter(
            "gen_ai_client_token_usage_total",
            "Total input and output tokens processed by the gateway",
            [
                "gen_ai_operation_name",
                "gen_ai_provider_name",
                "gen_ai_request_model",
                "gen_ai_token_type",
            ],
            registry=self.registry,
        )

        self.operation_duration = Histogram(
            "gen_ai_client_operation_duration_seconds",
            "End-to-end GenAI client operation duration in seconds",
            [
                "gen_ai_operation_name",
                "gen_ai_provider_name",
                "gen_ai_request_model",
                "error_type",
            ],
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )

        self.ttft_seconds = Histogram(
            "gen_ai_client_operation_time_to_first_chunk_seconds",
            "Time to first chunk for GenAI completions in seconds",
            ["gen_ai_provider_name", "gen_ai_request_model"],
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )

        self.proxy_overhead = Histogram(
            "gateway_proxy_overhead_seconds",
            "Internal gateway overhead excluding upstream execution time",
            ["mode"],
            buckets=OVERHEAD_BUCKETS,
            registry=self.registry,
        )

        self.requests_total = Counter(
            "gateway_requests_total",
            "Total chat completion requests handled by the gateway",
            ["provider", "model", "status_code", "cache_status", "aborted_early"],
            registry=self.registry,
        )

        self.spend_usd = Counter(
            "gateway_spend_usd_total",
            "Settled USD spend across virtual keys and providers",
            ["key_prefix", "provider", "model"],
            registry=self.registry,
        )

        self.reserved_usd = Gauge(
            "gateway_reserved_usd",
            "Currently leased USD budget in flight per virtual key",
            ["key_prefix"],
            registry=self.registry,
        )

        self.circuit_state = Gauge(
            "gateway_circuit_state",
            "Circuit breaker state per provider and model (0=CLOSED, 1=HALF_OPEN, 2=OPEN)",
            ["provider", "model"],
            registry=self.registry,
        )

        self.failovers_total = Counter(
            "gateway_failovers_total",
            "Total upstream failovers triggered by the gateway",
            ["primary_provider", "served_provider", "reason"],
            registry=self.registry,
        )

        self.tokens_saved_on_abort = Counter(
            "gateway_tokens_saved_on_abort_total",
            "Estimated upstream output tokens avoided via shielded client abort",
            ["provider", "model"],
            registry=self.registry,
        )

    def record_completion(
        self,
        provider: str,
        request_model: str,
        served_model: str,
        status_code: int,
        cache_status: str,
        mode: str,
        key_prefix: str,
        input_tokens: int,
        output_tokens: int,
        cost_usd: float,
        duration_seconds: float,
        overhead_seconds: float,
        ttft_seconds: float | None = None,
        aborted_early: bool = False,
        error_type: str = "",
    ) -> None:
        self.requests_total.labels(
            provider=provider,
            model=served_model,
            status_code=str(status_code),
            cache_status=cache_status,
            aborted_early=str(aborted_early).lower(),
        ).inc()

        self.operation_duration.labels(
            gen_ai_operation_name="chat",
            gen_ai_provider_name=provider,
            gen_ai_request_model=request_model,
            error_type=error_type,
        ).observe(max(0.0, duration_seconds))

        if ttft_seconds is not None:
            self.ttft_seconds.labels(
                gen_ai_provider_name=provider,
                gen_ai_request_model=request_model,
            ).observe(max(0.0, ttft_seconds))

        self.proxy_overhead.labels(mode=mode).observe(max(0.0, overhead_seconds))

        if input_tokens > 0:
            self.token_usage.labels(
                gen_ai_operation_name="chat",
                gen_ai_provider_name=provider,
                gen_ai_request_model=request_model,
                gen_ai_token_type="input",
            ).inc(input_tokens)

        if output_tokens > 0:
            self.token_usage.labels(
                gen_ai_operation_name="chat",
                gen_ai_provider_name=provider,
                gen_ai_request_model=request_model,
                gen_ai_token_type="output",
            ).inc(output_tokens)

        if cost_usd > 0:
            self.spend_usd.labels(
                key_prefix=key_prefix,
                provider=provider,
                model=served_model,
            ).inc(cost_usd)

    def set_reserved_usd(self, key_prefix: str, amount_usd: float) -> None:
        self.reserved_usd.labels(key_prefix=key_prefix).set(max(0.0, amount_usd))

    def set_circuit_state(self, provider: str, model: str, state: str) -> None:
        self.circuit_state.labels(provider=provider, model=model).set(
            CIRCUIT_STATE_MAP.get(state, 0)
        )

    def record_failover(
        self, primary_provider: str, served_provider: str, reason: str
    ) -> None:
        self.failovers_total.labels(
            primary_provider=primary_provider,
            served_provider=served_provider,
            reason=reason,
        ).inc()

    def record_abort_savings(self, provider: str, model: str, saved_tokens: int) -> None:
        if saved_tokens > 0:
            self.tokens_saved_on_abort.labels(provider=provider, model=model).inc(
                saved_tokens
            )

    def render_prometheus(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST
