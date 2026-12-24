import asyncio
from pathlib import Path

import asyncpg


async def create_db_pool(database_url: str) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn=database_url, min_size=2, max_size=20)


def _load_migrations(migrations_dir: Path) -> list[tuple[str, str]]:
    return [
        (sql_file.name, sql_file.read_text(encoding="utf-8"))
        for sql_file in sorted(migrations_dir.glob("*.sql"))
    ]


async def apply_migrations(pool: asyncpg.Pool, migrations_dir: Path) -> list[str]:
    migrations = await asyncio.to_thread(_load_migrations, migrations_dir)
    applied: list[str] = []
    async with pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        rows = await conn.fetch("SELECT version FROM schema_migrations")
        existing = {str(row["version"]) for row in rows}
        for version, sql in migrations:
            if version in existing:
                continue
            async with conn.transaction():
                await conn.execute(sql)
                await conn.execute(
                    "INSERT INTO schema_migrations (version) VALUES ($1)",
                    version,
                )
            applied.append(version)
    return applied
