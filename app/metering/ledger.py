from collections import deque
from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

import asyncpg


@dataclass(frozen=True)
class LedgerEntry:
    request_id: str
    tenant_id: UUID
    virtual_key_id: UUID
    requested_model: str
    primary_provider: str
    served_provider: str
    served_model: str
    input_tokens: int
    output_tokens: int
    cost_usd: Decimal
    status_code: int
    ttft_ms: float | None
    duration_ms: float
    attempts: int = 1
    failover_reason: str | None = None
    cache_hit: bool = False
    aborted_early: bool = False


async def record_usage_entry(pool: asyncpg.Pool, entry: LedgerEntry) -> None:
    async with pool.acquire() as conn:
        async with conn.transaction():
            inserted_id = await conn.fetchval(
                """
                INSERT INTO usage_ledger (
                    request_id, tenant_id, virtual_key_id, requested_model,
                    primary_provider, served_provider, served_model,
                    input_tokens, output_tokens, cost_usd, status_code,
                    ttft_ms, duration_ms, attempts, failover_reason,
                    cache_hit, aborted_early
                )
                VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9,
                    $10, $11, $12, $13, $14, $15, $16, $17
                )
                ON CONFLICT (request_id) DO NOTHING
                RETURNING id
                """,
                entry.request_id,
                entry.tenant_id,
                entry.virtual_key_id,
                entry.requested_model,
                entry.primary_provider,
                entry.served_provider,
                entry.served_model,
                entry.input_tokens,
                entry.output_tokens,
                entry.cost_usd,
                entry.status_code,
                entry.ttft_ms,
                entry.duration_ms,
                entry.attempts,
                entry.failover_reason,
                entry.cache_hit,
                entry.aborted_early,
            )
            if inserted_id is not None and entry.cost_usd > 0:
                await conn.execute(
                    """
                    UPDATE virtual_keys
                    SET spent_usd = spent_usd + $1, updated_at = NOW()
                    WHERE id = $2
                    """,
                    entry.cost_usd,
                    entry.virtual_key_id,
                )


class LedgerWriter:
    def __init__(self, pool: asyncpg.Pool, max_buffer_size: int = 1000) -> None:
        self._pool = pool
        self._retry_buffer: deque[LedgerEntry] = deque(maxlen=max_buffer_size)

    @property
    def pending_count(self) -> int:
        return len(self._retry_buffer)

    async def write(self, entry: LedgerEntry) -> bool:
        try:
            await record_usage_entry(self._pool, entry)
            return True
        except Exception:
            self._retry_buffer.append(entry)
            return False

    async def flush_retries(self, max_items: int = 50) -> int:
        flushed = 0
        for _ in range(min(max_items, len(self._retry_buffer))):
            entry = self._retry_buffer.popleft()
            try:
                await record_usage_entry(self._pool, entry)
                flushed += 1
            except Exception:
                self._retry_buffer.appendleft(entry)
                break
        return flushed
