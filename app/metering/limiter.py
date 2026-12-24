import math
import time
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from redis.asyncio import Redis

from app.metering.scripts import (
    RECONCILE_BUDGET_LUA,
    RESERVE_BUDGET_LUA,
    SLIDING_RPM_LUA,
)

LEASE_EXP_KEY = "budget:lease_exp"


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    current_count: int
    limit: int
    retry_after_seconds: int


@dataclass(frozen=True)
class ReservationResult:
    allowed: bool
    spent_micros: int
    reserved_micros: int
    leased_micros: int


@dataclass(frozen=True)
class ReconcileResult:
    reconciled: bool
    spent_micros: int
    reserved_micros: int
    released_micros: int


@dataclass(frozen=True)
class BudgetState:
    spent_micros: int
    reserved_micros: int


class RateLimiter:
    def __init__(self, redis: Redis) -> None:
        self._redis = redis

    async def check_rpm(
        self, virtual_key_id: UUID, rpm_limit: int, request_id: str
    ) -> RateLimitResult:
        now_ms = int(time.time() * 1000)
        key = f"ratelimit:rpm:{virtual_key_id}"
        member = f"{now_ms}:{request_id}"
        raw: list[Any] = await self._redis.eval(
            SLIDING_RPM_LUA,
            1,
            key,
            now_ms,
            60000,
            rpm_limit,
            member,
        )
        allowed = int(raw[0]) == 1
        current = int(raw[1])
        retry_ms = int(raw[2])
        retry_seconds = max(1, math.ceil(retry_ms / 1000.0)) if not allowed else 0
        return RateLimitResult(
            allowed=allowed,
            current_count=current,
            limit=rpm_limit,
            retry_after_seconds=retry_seconds,
        )


class BudgetManager:
    def __init__(self, redis: Redis, default_lease_ttl_seconds: int = 120) -> None:
        self._redis = redis
        self._default_lease_ttl_seconds = default_lease_ttl_seconds

    @staticmethod
    def _state_key(virtual_key_id: str) -> str:
        return f"budget:state:{virtual_key_id}"

    @staticmethod
    def _leases_key(virtual_key_id: str) -> str:
        return f"budget:leases:{virtual_key_id}"

    async def reserve(
        self,
        virtual_key_id: UUID,
        request_id: str,
        reserve_micros: int,
        cap_micros: int,
        initial_spent_micros: int,
        lease_ttl_seconds: float | None = None,
    ) -> ReservationResult:
        vk_str = str(virtual_key_id)
        ttl_sec = (
            lease_ttl_seconds
            if lease_ttl_seconds is not None
            else float(self._default_lease_ttl_seconds)
        )
        expires_at_ms = int((time.time() + ttl_sec) * 1000)
        raw: list[Any] = await self._redis.eval(
            RESERVE_BUDGET_LUA,
            3,
            self._state_key(vk_str),
            self._leases_key(vk_str),
            LEASE_EXP_KEY,
            request_id,
            reserve_micros,
            cap_micros,
            initial_spent_micros,
            expires_at_ms,
            vk_str,
        )
        return ReservationResult(
            allowed=int(raw[0]) == 1,
            spent_micros=int(raw[1]),
            reserved_micros=int(raw[2]),
            leased_micros=int(raw[3]),
        )

    async def reconcile(
        self,
        virtual_key_id: UUID | str,
        request_id: str,
        actual_micros: int,
    ) -> ReconcileResult:
        vk_str = str(virtual_key_id)
        raw: list[Any] = await self._redis.eval(
            RECONCILE_BUDGET_LUA,
            3,
            self._state_key(vk_str),
            self._leases_key(vk_str),
            LEASE_EXP_KEY,
            request_id,
            max(0, actual_micros),
            vk_str,
        )
        return ReconcileResult(
            reconciled=int(raw[0]) == 1,
            spent_micros=int(raw[1]),
            reserved_micros=int(raw[2]),
            released_micros=int(raw[3]),
        )

    async def reap_expired_leases(self, batch_size: int = 100) -> int:
        now_ms = int(time.time() * 1000)
        expired = await self._redis.zrangebyscore(
            LEASE_EXP_KEY, "-inf", now_ms, start=0, num=batch_size
        )
        reaped = 0
        for item in expired:
            if not isinstance(item, str | bytes):
                continue
            member = item.decode("utf-8") if isinstance(item, bytes) else item
            if "|" not in member:
                await self._redis.zrem(LEASE_EXP_KEY, member)
                continue
            vk_str, req_id = member.split("|", 1)
            res = await self.reconcile(vk_str, req_id, actual_micros=0)
            if res.reconciled:
                reaped += 1
            else:
                await self._redis.zrem(LEASE_EXP_KEY, member)
        return reaped

    async def get_state(self, virtual_key_id: UUID) -> BudgetState:
        data = await self._redis.hgetall(self._state_key(str(virtual_key_id)))
        spent_raw = data.get("spent_micros", "0")
        reserved_raw = data.get("reserved_micros", "0")
        return BudgetState(
            spent_micros=int(spent_raw),
            reserved_micros=int(reserved_raw),
        )
