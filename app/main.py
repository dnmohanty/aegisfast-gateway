from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from app.api.admin import router as admin_router
from app.api.health import router as health_router
from app.api.v1 import router as v1_router
from app.config import Settings, get_settings
from app.db import apply_migrations, create_db_pool
from app.redis_client import create_redis_client


def create_app(
    settings: Settings | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = cfg
        app.state.db_pool = await create_db_pool(cfg.database_url)
        if cfg.auto_migrate:
            await apply_migrations(app.state.db_pool, cfg.migrations_dir)
        app.state.redis = create_redis_client(cfg.redis_url)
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
        try:
            yield
        finally:
            if owns_client:
                await app.state.http_client.aclose()
            await app.state.redis.aclose()
            await app.state.db_pool.close()

    application = FastAPI(title="AegisFast LLM Gateway", version="0.1.0", lifespan=lifespan)
    application.include_router(health_router)
    application.include_router(admin_router)
    application.include_router(v1_router)
    return application


app = create_app()
