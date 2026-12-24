import asyncio
from collections import deque
from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

import asyncpg

BATCH_UPSERT_SQL = """
WITH incoming AS (
    SELECT *
    FROM UNNEST(
        $1::text[],
        $2::uuid[],
        $3::uuid[],
        $4::text[],
        $5::text[],
        $6::text[],
        $7::text[],
        $8::int4[],
        $9::int4[],
        $10::numeric(14, 6)[],
        $11::int4[],
        $12::float8[],
        $13::float8[],
        $14::int4[],
        $15::text[],
        $16::bool[],
        $17::bool[]
    ) AS t(
        request_id, tenant_id, virtual_key_id, requested_model,
        primary_provider, served_provider, served_model,
        input_tokens, output_tokens, cost_usd, status_code,
        ttft_ms, duration_ms, attempts, failover_reason,
        cache_hit, aborted_early
    )
),
inserted AS (
    INSERT INTO usage_ledger (
        request_id, tenant_id, virtual_key_id, requested_model,
        primary_provider, served_provider, served_model,
        input_tokens, output_tokens, cost_usd, status_code,
        ttft_ms, duration_ms, attempts, failover_reason,
        cache_hit, aborted_early
    )
    SELECT
        request_id, tenant_id, virtual_key_id, requested_model,
        primary_provider, served_provider, served_model,
        input_tokens, output_tokens, cost_usd, status_code,
        ttft_ms, duration_ms, attempts, failover_reason,
        cache_hit, aborted_early
    FROM incoming
    ON CONFLICT (request_id) DO NOTHING
    RETURNING virtual_key_id, cost_usd
),
deltas AS (
    SELECT virtual_key_id, SUM(cost_usd) AS delta_usd
    FROM inserted
    WHERE cost_usd > 0
    GROUP BY virtual_key_id
)
UPDATE virtual_keys vk
SET spent_usd = vk.spent_usd + d.delta_usd,
    updated_at = NOW()
FROM deltas d
WHERE vk.id = d.virtual_key_id
"""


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


async def record_usage_batch(pool: asyncpg.Pool, entries: list[LedgerEntry]) -> None:
    if not entries:
        return
    deduped: list[LedgerEntry] = []
    seen_ids: set[str] = set()
    for entry in entries:
        if entry.request_id not in seen_ids:
            seen_ids.add(entry.request_id)
            deduped.append(entry)

    async with pool.acquire() as conn:
        await conn.execute(
            BATCH_UPSERT_SQL,
            [e.request_id for e in deduped],
            [e.tenant_id for e in deduped],
            [e.virtual_key_id for e in deduped],
            [e.requested_model for e in deduped],
            [e.primary_provider for e in deduped],
            [e.served_provider for e in deduped],
            [e.served_model for e in deduped],
            [e.input_tokens for e in deduped],
            [e.output_tokens for e in deduped],
            [e.cost_usd for e in deduped],
            [e.status_code for e in deduped],
            [e.ttft_ms for e in deduped],
            [e.duration_ms for e in deduped],
            [e.attempts for e in deduped],
            [e.failover_reason for e in deduped],
            [e.cache_hit for e in deduped],
            [e.aborted_early for e in deduped],
        )


async def record_usage_entry(pool: asyncpg.Pool, entry: LedgerEntry) -> None:
    await record_usage_batch(pool, [entry])


class LedgerWriter:
    def __init__(
        self,
        pool: asyncpg.Pool,
        max_batch_size: int = 100,
        flush_interval_ms: int = 50,
        max_queue_size: int = 10000,
        max_buffer_size: int = 5000,
    ) -> None:
        self._pool = pool
        self._max_batch_size = max(1, max_batch_size)
        self._flush_interval_s = max(0.005, flush_interval_ms / 1000.0)
        self._queue: asyncio.Queue[LedgerEntry] = asyncio.Queue(maxsize=max_queue_size)
        self._retry_buffer: deque[LedgerEntry] = deque(maxlen=max_buffer_size)
        self._batch_ready = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._flush_lock = asyncio.Lock()
        self._worker_task: asyncio.Task[None] | None = None

    @property
    def pending_count(self) -> int:
        return self._queue.qsize() + len(self._retry_buffer)

    def start(self) -> None:
        if self._worker_task is None or self._worker_task.done():
            self._stop_event.clear()
            self._worker_task = asyncio.create_task(self._worker_loop())

    async def stop(self) -> None:
        self._stop_event.set()
        self._batch_ready.set()
        if self._worker_task is not None:
            with suppress(asyncio.CancelledError):
                await self._worker_task
            self._worker_task = None
        await self.drain()

    async def write(self, entry: LedgerEntry) -> bool:
        try:
            self._queue.put_nowait(entry)
        except asyncio.QueueFull:
            self._retry_buffer.append(entry)
            self._batch_ready.set()
            return False
        if self._queue.qsize() >= self._max_batch_size:
            self._batch_ready.set()
        return True

    async def flush_once(self) -> int:
        async with self._flush_lock:
            batch: list[LedgerEntry] = []
            while self._retry_buffer and len(batch) < self._max_batch_size:
                batch.append(self._retry_buffer.popleft())
            while len(batch) < self._max_batch_size:
                try:
                    batch.append(self._queue.get_nowait())
                except asyncio.QueueEmpty:
                    break
            if not batch:
                return 0
            try:
                await record_usage_batch(self._pool, batch)
                return len(batch)
            except Exception:
                for entry in reversed(batch):
                    self._retry_buffer.appendleft(entry)
                return 0

    async def flush_retries(self, max_items: int = 50) -> int:
        del max_items
        return await self.flush_once()

    async def drain(self) -> int:
        total = 0
        while True:
            flushed = await self.flush_once()
            if flushed == 0:
                break
            total += flushed
        return total

    async def _worker_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._batch_ready.wait(),
                    timeout=self._flush_interval_s,
                )
            except TimeoutError:
                pass
            self._batch_ready.clear()
            while self.pending_count > 0:
                flushed = await self.flush_once()
                if flushed == 0:
                    break
