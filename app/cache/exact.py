import hashlib
import json
from typing import Any
from uuid import UUID

from redis.asyncio import Redis

from app.schemas.chat import ChatCompletionRequest


def is_cacheable_request(
    payload: ChatCompletionRequest, cache_header: str | None
) -> bool:
    if payload.stream:
        return False
    directive = (cache_header or "").strip().lower()
    if directive == "bypass":
        return False
    if directive == "enable":
        return True
    return payload.temperature is not None and payload.temperature == 0


def build_cache_key(tenant_id: UUID, payload: ChatCompletionRequest) -> str:
    canonical_messages = [
        {"role": msg.role.strip().lower(), "content": msg.content}
        for msg in payload.messages
    ]
    fingerprint = {
        "tenant_id": str(tenant_id),
        "model": payload.model,
        "messages": canonical_messages,
        "temperature": payload.temperature,
        "max_tokens": payload.max_tokens,
        "top_p": payload.top_p,
        "stop": payload.stop,
    }
    encoded = json.dumps(fingerprint, sort_keys=True, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(encoded).hexdigest()
    return f"cache:exact:{digest}"


class ExactRequestCache:
    def __init__(self, redis: Redis, ttl_seconds: int = 300) -> None:
        self._redis = redis
        self._ttl_seconds = ttl_seconds

    async def get(self, cache_key: str) -> dict[str, Any] | None:
        raw = await self._redis.get(cache_key)
        if not isinstance(raw, str):
            return None
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return None
        return parsed if isinstance(parsed, dict) else None

    async def set(self, cache_key: str, response_body: dict[str, Any]) -> None:
        await self._redis.set(
            cache_key,
            json.dumps(response_body, separators=(",", ":")),
            ex=self._ttl_seconds,
        )
