import time
import uuid
from dataclasses import dataclass
from typing import Any

from redis.asyncio import Redis

CB_REGISTRY_KEY = "cb:registry"

CB_ALLOW_LUA = """
local state_key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local cooldown_ms = tonumber(ARGV[2])

local state = redis.call('HGET', state_key, 'state')
if not state or state == 'CLOSED' then
    return {1, 'CLOSED'}
end

if state == 'OPEN' then
    local opened_at = tonumber(redis.call('HGET', state_key, 'opened_at_ms') or '0')
    if (now_ms - opened_at) >= cooldown_ms then
        redis.call(
            'HSET',
            state_key,
            'state', 'HALF_OPEN',
            'probe_in_flight', '1',
            'probe_started_ms', now_ms
        )
        return {1, 'HALF_OPEN'}
    end
    return {0, 'OPEN'}
end

if state == 'HALF_OPEN' then
    local in_flight = tonumber(redis.call('HGET', state_key, 'probe_in_flight') or '0')
    local probe_started = tonumber(redis.call('HGET', state_key, 'probe_started_ms') or '0')
    if in_flight == 0 or (now_ms - probe_started) >= cooldown_ms then
        redis.call('HSET', state_key, 'probe_in_flight', '1', 'probe_started_ms', now_ms)
        return {1, 'HALF_OPEN'}
    end
    return {0, 'HALF_OPEN'}
end

return {1, 'CLOSED'}
"""

CB_RECORD_SUCCESS_LUA = """
local state_key = KEYS[1]
local fail_key = KEYS[2]
local registry_key = KEYS[3]
local circuit_id = ARGV[1]

redis.call('SADD', registry_key, circuit_id)
redis.call(
    'HSET',
    state_key,
    'state', 'CLOSED',
    'probe_in_flight', '0',
    'consecutive_failures', '0',
    'opened_at_ms', '0'
)
redis.call('DEL', fail_key)
return 'CLOSED'
"""

CB_RECORD_FAILURE_LUA = """
local state_key = KEYS[1]
local fail_key = KEYS[2]
local registry_key = KEYS[3]

local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local threshold = tonumber(ARGV[3])
local member = ARGV[4]
local circuit_id = ARGV[5]

redis.call('SADD', registry_key, circuit_id)
local state = redis.call('HGET', state_key, 'state') or 'CLOSED'

redis.call('ZADD', fail_key, now_ms, member)
redis.call('ZREMRANGEBYSCORE', fail_key, '-inf', now_ms - window_ms)
redis.call('PEXPIRE', fail_key, window_ms + 5000)
local window_failures = redis.call('ZCARD', fail_key)
local consecutive = redis.call('HINCRBY', state_key, 'consecutive_failures', 1)

if state == 'HALF_OPEN' then
    redis.call(
        'HSET',
        state_key,
        'state', 'OPEN',
        'opened_at_ms', now_ms,
        'probe_in_flight', '0'
    )
    return {'OPEN', window_failures, consecutive}
end

if window_failures >= threshold then
    redis.call(
        'HSET',
        state_key,
        'state', 'OPEN',
        'opened_at_ms', now_ms,
        'probe_in_flight', '0'
    )
    return {'OPEN', window_failures, consecutive}
end

redis.call('HSET', state_key, 'state', 'CLOSED', 'probe_in_flight', '0')
return {'CLOSED', window_failures, consecutive}
"""


@dataclass(frozen=True)
class CircuitDecision:
    allowed: bool
    state: str


@dataclass(frozen=True)
class CircuitSnapshot:
    provider: str
    model: str
    state: str
    consecutive_failures: int
    window_failures: int
    opened_at_ms: int


class RedisCircuitBreaker:
    def __init__(
        self,
        redis: Redis,
        failure_threshold: int = 5,
        window_seconds: int = 30,
        cooldown_seconds: float = 15.0,
    ) -> None:
        self._redis = redis
        self._failure_threshold = failure_threshold
        self._window_ms = int(window_seconds * 1000)
        self._cooldown_ms = int(cooldown_seconds * 1000)

    @staticmethod
    def _circuit_id(provider: str, model: str) -> str:
        return f"{provider}|{model}"

    @staticmethod
    def _state_key(circuit_id: str) -> str:
        return f"cb:state:{circuit_id}"

    @staticmethod
    def _fail_key(circuit_id: str) -> str:
        return f"cb:fail:{circuit_id}"

    async def allow_request(self, provider: str, model: str) -> CircuitDecision:
        circuit_id = self._circuit_id(provider, model)
        now_ms = int(time.time() * 1000)
        raw: list[Any] = await self._redis.eval(
            CB_ALLOW_LUA,
            1,
            self._state_key(circuit_id),
            now_ms,
            self._cooldown_ms,
        )
        return CircuitDecision(allowed=int(raw[0]) == 1, state=str(raw[1]))

    async def record_success(self, provider: str, model: str) -> str:
        circuit_id = self._circuit_id(provider, model)
        raw = await self._redis.eval(
            CB_RECORD_SUCCESS_LUA,
            3,
            self._state_key(circuit_id),
            self._fail_key(circuit_id),
            CB_REGISTRY_KEY,
            circuit_id,
        )
        return str(raw)

    async def record_failure(self, provider: str, model: str) -> str:
        circuit_id = self._circuit_id(provider, model)
        now_ms = int(time.time() * 1000)
        member = f"{now_ms}:{uuid.uuid4().hex[:8]}"
        raw: list[Any] = await self._redis.eval(
            CB_RECORD_FAILURE_LUA,
            3,
            self._state_key(circuit_id),
            self._fail_key(circuit_id),
            CB_REGISTRY_KEY,
            now_ms,
            self._window_ms,
            self._failure_threshold,
            member,
            circuit_id,
        )
        return str(raw[0])

    async def get_snapshot(self, provider: str, model: str) -> CircuitSnapshot:
        circuit_id = self._circuit_id(provider, model)
        now_ms = int(time.time() * 1000)
        data = await self._redis.hgetall(self._state_key(circuit_id))
        await self._redis.zremrangebyscore(
            self._fail_key(circuit_id), "-inf", now_ms - self._window_ms
        )
        window_failures = int(await self._redis.zcard(self._fail_key(circuit_id)))
        state = str(data.get("state", "CLOSED"))
        opened_at_ms = int(data.get("opened_at_ms", "0"))
        if state == "OPEN" and (now_ms - opened_at_ms) >= self._cooldown_ms:
            state = "HALF_OPEN"
        return CircuitSnapshot(
            provider=provider,
            model=model,
            state=state,
            consecutive_failures=int(data.get("consecutive_failures", "0")),
            window_failures=window_failures,
            opened_at_ms=opened_at_ms,
        )

    async def list_snapshots(self) -> list[CircuitSnapshot]:
        members = await self._redis.smembers(CB_REGISTRY_KEY)
        snapshots: list[CircuitSnapshot] = []
        for item in sorted(str(m) for m in members):
            if "|" not in item:
                continue
            provider, model = item.split("|", 1)
            snapshots.append(await self.get_snapshot(provider, model))
        return snapshots

    async def reset(self, provider: str, model: str) -> None:
        circuit_id = self._circuit_id(provider, model)
        await self._redis.delete(self._state_key(circuit_id), self._fail_key(circuit_id))

    async def reset_all(self) -> int:
        members = await self._redis.smembers(CB_REGISTRY_KEY)
        count = 0
        for item in members:
            cid = item.decode("utf-8") if isinstance(item, bytes) else str(item)
            await self._redis.delete(self._state_key(cid), self._fail_key(cid))
            count += 1
        await self._redis.delete(CB_REGISTRY_KEY)
        return count
