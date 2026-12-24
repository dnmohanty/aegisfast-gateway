from typing import Annotated

from fastapi import Header, HTTPException, Request, status

from app.auth.keys import hash_virtual_key
from app.schemas.chat import VirtualKeyContext


def _extract_bearer_token(authorization: str | None) -> str:
    if not authorization:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing Authorization header",
        )
    parts = authorization.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid Authorization header format",
        )
    return parts[1].strip()


async def authenticate_virtual_key(
    request: Request,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> VirtualKeyContext:
    plaintext = _extract_bearer_token(authorization)
    key_hash = hash_virtual_key(plaintext)
    cache_key = f"auth:key:{key_hash}"
    redis = request.app.state.redis

    cached = await redis.get(cache_key)
    if isinstance(cached, str):
        key_ctx = VirtualKeyContext.model_validate_json(cached)
        if key_ctx.revoked_at is not None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Virtual key has been revoked",
            )
        return key_ctx

    async with request.app.state.db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT id, tenant_id, name, key_prefix, key_hash, allowed_models,
                   rpm_limit, tpm_limit, budget_cap_usd, spent_usd, revoked_at
            FROM virtual_keys
            WHERE key_hash = $1
            """,
            key_hash,
        )

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid virtual key",
        )

    key_ctx = VirtualKeyContext(
        id=row["id"],
        tenant_id=row["tenant_id"],
        name=row["name"],
        key_prefix=row["key_prefix"],
        key_hash=row["key_hash"],
        allowed_models=list(row["allowed_models"]),
        rpm_limit=row["rpm_limit"],
        tpm_limit=row["tpm_limit"],
        budget_cap_usd=row["budget_cap_usd"],
        spent_usd=row["spent_usd"],
        revoked_at=row["revoked_at"],
    )

    if key_ctx.revoked_at is not None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Virtual key has been revoked",
        )

    ttl = int(request.app.state.settings.auth_cache_ttl_seconds)
    await redis.set(cache_key, key_ctx.model_dump_json(), ex=ttl)
    return key_ctx


def enforce_model_access(key_ctx: VirtualKeyContext, requested_model: str) -> None:
    if key_ctx.allowed_models and requested_model not in key_ctx.allowed_models:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Model '{requested_model}' is not allowed for this virtual key",
        )
