import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import httpx
from fastapi import FastAPI
from opentelemetry.sdk.trace.export import SpanExporter

from app.api.admin import router as admin_router
from app.api.health import router as health_router
from app.api.metrics import router as metrics_router
from app.api.v1 import router as v1_router
from app.cache.exact import ExactRequestCache
from app.config import Settings, get_settings
from app.db import apply_migrations, create_db_pool
from app.metering.ledger import LedgerWriter
from app.metering.limiter import BudgetManager, RateLimiter
from app.metering.pricing import PricingService
from app.redis_client import create_redis_client
from app.routing.circuit_breaker import RedisCircuitBreaker
from app.routing.executor import FailoverExecutor
from app.telemetry.metrics import GatewayMetrics
from app.telemetry.otel import create_tracer_provider


async def _maintenance_loop(
    stop_event: asyncio.Event,
    budget_manager: BudgetManager,
    ledger_writer: LedgerWriter,
    interval_seconds: float,
) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
            break
        except TimeoutError:
            with suppress(Exception):
                await budget_manager.reap_expired_leases()
            with suppress(Exception):
                await ledger_writer.flush_retries()


def create_app(
    settings: Settings | None = None,
    http_client: httpx.AsyncClient | None = None,
    span_exporter: SpanExporter | None = None,
) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = cfg
        app.state.metrics = GatewayMetrics()
        app.state.tracer_provider = create_tracer_provider(
            service_name=cfg.otel_service_name,
            otlp_endpoint=cfg.otel_exporter_otlp_endpoint,
            span_exporter=span_exporter,
        )
        app.state.tracer = app.state.tracer_provider.get_tracer("aegisfast-gateway")
        app.state.db_pool = await create_db_pool(cfg.database_url)
        if cfg.auto_migrate:
            await apply_migrations(app.state.db_pool, cfg.migrations_dir)
        app.state.redis = create_redis_client(cfg.redis_url)
        app.state.pricing_service = PricingService(
            app.state.db_pool, ttl_seconds=cfg.pricing_cache_ttl_seconds
        )
        app.state.rate_limiter = RateLimiter(app.state.redis)
        app.state.budget_manager = BudgetManager(
            app.state.redis, default_lease_ttl_seconds=cfg.budget_lease_ttl_seconds
        )
        app.state.exact_cache = ExactRequestCache(
            app.state.redis, ttl_seconds=cfg.exact_cache_ttl_seconds
        )
        app.state.ledger_writer = LedgerWriter(
            app.state.db_pool,
            max_batch_size=cfg.ledger_batch_max_size,
            flush_interval_ms=cfg.ledger_flush_interval_ms,
            max_queue_size=cfg.ledger_queue_max_size,
        )
        app.state.ledger_writer.start()
        app.state.circuit_breaker = RedisCircuitBreaker(
            redis=app.state.redis,
            failure_threshold=cfg.circuit_failure_threshold,
            window_seconds=cfg.circuit_window_seconds,
            cooldown_seconds=cfg.circuit_cooldown_seconds,
        )

        owns_client = http_client is None
        if http_client is not None:
            app.state.http_client = http_client
        else:
            limits = httpx.Limits(
                max_connections=cfg.httpx_max_connections,
                max_keepalive_connections=cfg.httpx_max_keepalive_connections,
            )
            timeout = httpx.Timeout(
                connect=cfg.upstream_connect_timeout_seconds,
                read=cfg.upstream_read_timeout_seconds,
                write=10.0,
                pool=5.0,
            )
            app.state.http_client = httpx.AsyncClient(limits=limits, timeout=timeout)

        app.state.failover_executor = FailoverExecutor(
            http_client=app.state.http_client,
            circuit_breaker=app.state.circuit_breaker,
            settings=cfg,
            metrics=app.state.metrics,
        )

        stop_event = asyncio.Event()
        maintenance_task = asyncio.create_task(
            _maintenance_loop(
                stop_event=stop_event,
                budget_manager=app.state.budget_manager,
                ledger_writer=app.state.ledger_writer,
                interval_seconds=cfg.lease_reaper_interval_seconds,
            )
        )
        try:
            yield
        finally:
            stop_event.set()
            maintenance_task.cancel()
            with suppress(asyncio.CancelledError):
                await maintenance_task
            with suppress(Exception):
                await app.state.ledger_writer.stop()
            if owns_client:
                await app.state.http_client.aclose()
            await app.state.redis.aclose()
            await app.state.db_pool.close()
            app.state.tracer_provider.shutdown()

    application = FastAPI(title="AegisFast LLM Gateway", version="0.1.0", lifespan=lifespan)
    application.include_router(health_router)
    application.include_router(metrics_router)
    application.include_router(admin_router)
    application.include_router(v1_router)
    return application


app = create_app()
