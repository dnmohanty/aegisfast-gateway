from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.admin import router as admin_router
from app.api.health import router as health_router
from app.config import Settings, get_settings
from app.db import apply_migrations, create_db_pool
from app.redis_client import create_redis_client


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = cfg
        app.state.db_pool = await create_db_pool(cfg.database_url)
        if cfg.auto_migrate:
            await apply_migrations(app.state.db_pool, cfg.migrations_dir)
        app.state.redis = create_redis_client(cfg.redis_url)
        try:
            yield
        finally:
            await app.state.redis.aclose()
            await app.state.db_pool.close()

    application = FastAPI(title="AegisFast LLM Gateway", version="0.1.0", lifespan=lifespan)
    application.include_router(health_router)
    application.include_router(admin_router)
    return application


app = create_app()
