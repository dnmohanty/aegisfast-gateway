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
        await conn.execute(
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
