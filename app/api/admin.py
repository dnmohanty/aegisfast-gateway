from typing import Annotated, Any
from uuid import UUID

import asyncpg
from fastapi import APIRouter, Depends, Header, HTTPException, Request, status

from app.auth.keys import generate_virtual_key, verify_master_key
from app.routing.circuit_breaker import RedisCircuitBreaker
from app.schemas.admin import (
    CircuitStateResponse,
    TenantCreate,
    TenantResponse,
    VirtualKeyCreate,
    VirtualKeyCreatedResponse,
    VirtualKeyResponse,
    VirtualKeyUpdate,
)


async def require_admin_key(
    request: Request,
    x_admin_key: Annotated[str | None, Header(alias="X-Admin-Key")] = None,
) -> None:
    expected = str(request.app.state.settings.admin_master_key)
    if not verify_master_key(x_admin_key, expected):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid admin key")


router = APIRouter(
    prefix="/admin",
    tags=["admin"],
    dependencies=[Depends(require_admin_key)],
)


def _row_to_key(row: asyncpg.Record) -> VirtualKeyResponse:
    return VirtualKeyResponse(
        id=row["id"],
        tenant_id=row["tenant_id"],
        name=row["name"],
        key_prefix=row["key_prefix"],
        allowed_models=list(row["allowed_models"]),
        rpm_limit=row["rpm_limit"],
        tpm_limit=row["tpm_limit"],
        budget_cap_usd=row["budget_cap_usd"],
        spent_usd=row["spent_usd"],
        revoked_at=row["revoked_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


@router.post("/tenants", response_model=TenantResponse, status_code=status.HTTP_201_CREATED)
async def create_tenant(payload: TenantCreate, request: Request) -> TenantResponse:
    try:
        async with request.app.state.db_pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO tenants (name)
                VALUES ($1)
                RETURNING id, name, created_at
                """,
                payload.name,
            )
    except asyncpg.UniqueViolationError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail="Tenant already exists"
        ) from exc
    return TenantResponse(id=row["id"], name=row["name"], created_at=row["created_at"])


@router.get("/tenants", response_model=list[TenantResponse])
async def list_tenants(request: Request) -> list[TenantResponse]:
    async with request.app.state.db_pool.acquire() as conn:
        rows = await conn.fetch("SELECT id, name, created_at FROM tenants ORDER BY created_at DESC")
    return [TenantResponse(id=r["id"], name=r["name"], created_at=r["created_at"]) for r in rows]


@router.post("/keys", response_model=VirtualKeyCreatedResponse, status_code=status.HTTP_201_CREATED)
async def create_virtual_key(
    payload: VirtualKeyCreate, request: Request
) -> VirtualKeyCreatedResponse:
    plaintext, prefix, key_hash = generate_virtual_key()
    try:
        async with request.app.state.db_pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO virtual_keys (
                    tenant_id, name, key_prefix, key_hash,
                    allowed_models, rpm_limit, tpm_limit, budget_cap_usd
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                RETURNING id, tenant_id, name, key_prefix, allowed_models,
                          rpm_limit, tpm_limit, budget_cap_usd, spent_usd,
                          revoked_at, created_at, updated_at
                """,
                payload.tenant_id,
                payload.name,
                prefix,
                key_hash,
                payload.allowed_models,
                payload.rpm_limit,
                payload.tpm_limit,
                payload.budget_cap_usd,
            )
    except asyncpg.ForeignKeyViolationError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Tenant not found"
        ) from exc

    base = _row_to_key(row)
    return VirtualKeyCreatedResponse(**base.model_dump(), api_key=plaintext)


@router.get("/keys", response_model=list[VirtualKeyResponse])
async def list_virtual_keys(
    request: Request, tenant_id: UUID | None = None
) -> list[VirtualKeyResponse]:
    async with request.app.state.db_pool.acquire() as conn:
        if tenant_id is not None:
            rows = await conn.fetch(
                """
                SELECT id, tenant_id, name, key_prefix, allowed_models,
                       rpm_limit, tpm_limit, budget_cap_usd, spent_usd,
                       revoked_at, created_at, updated_at
                FROM virtual_keys
                WHERE tenant_id = $1
                ORDER BY created_at DESC
                """,
                tenant_id,
            )
        else:
            rows = await conn.fetch(
                """
                SELECT id, tenant_id, name, key_prefix, allowed_models,
                       rpm_limit, tpm_limit, budget_cap_usd, spent_usd,
                       revoked_at, created_at, updated_at
                FROM virtual_keys
                ORDER BY created_at DESC
                """
            )
    return [_row_to_key(row) for row in rows]


@router.patch("/keys/{key_id}", response_model=VirtualKeyResponse)
async def update_virtual_key(
    key_id: UUID, payload: VirtualKeyUpdate, request: Request
) -> VirtualKeyResponse:
    updates: list[str] = []
    values: list[Any] = []
    idx = 1

    if payload.allowed_models is not None:
        updates.append(f"allowed_models = ${idx}")
        values.append(payload.allowed_models)
        idx += 1
    if payload.rpm_limit is not None:
        updates.append(f"rpm_limit = ${idx}")
        values.append(payload.rpm_limit)
        idx += 1
    if payload.tpm_limit is not None:
        updates.append(f"tpm_limit = ${idx}")
        values.append(payload.tpm_limit)
        idx += 1
    if payload.budget_cap_usd is not None:
        updates.append(f"budget_cap_usd = ${idx}")
        values.append(payload.budget_cap_usd)
        idx += 1

    if not updates:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="No fields provided for update"
        )

    updates.append("updated_at = NOW()")
    values.append(key_id)
    query = f"""
        UPDATE virtual_keys
        SET {", ".join(updates)}
        WHERE id = ${idx}
        RETURNING id, tenant_id, name, key_prefix, key_hash, allowed_models,
                  rpm_limit, tpm_limit, budget_cap_usd, spent_usd,
                  revoked_at, created_at, updated_at
    """
    async with request.app.state.db_pool.acquire() as conn:
        row = await conn.fetchrow(query, *values)

    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Virtual key not found")

    await request.app.state.redis.delete(f"auth:key:{row['key_hash']}")
    return _row_to_key(row)


@router.post("/keys/{key_id}/revoke", response_model=VirtualKeyResponse)
async def revoke_virtual_key(key_id: UUID, request: Request) -> VirtualKeyResponse:
    async with request.app.state.db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE virtual_keys
            SET revoked_at = COALESCE(revoked_at, NOW()), updated_at = NOW()
            WHERE id = $1
            RETURNING id, tenant_id, name, key_prefix, key_hash, allowed_models,
                      rpm_limit, tpm_limit, budget_cap_usd, spent_usd,
                      revoked_at, created_at, updated_at
            """,
            key_id,
        )
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Virtual key not found")

    await request.app.state.redis.delete(f"auth:key:{row['key_hash']}")
    return _row_to_key(row)


@router.get("/circuits", response_model=list[CircuitStateResponse])
async def list_circuits(request: Request) -> list[CircuitStateResponse]:
    cb: RedisCircuitBreaker = request.app.state.circuit_breaker
    snapshots = await cb.list_snapshots()
    return [
        CircuitStateResponse(
            provider=s.provider,
            model=s.model,
            state=s.state,
            consecutive_failures=s.consecutive_failures,
            window_failures=s.window_failures,
            opened_at_ms=s.opened_at_ms,
        )
        for s in snapshots
    ]


@router.post("/circuits/reset")
async def reset_circuits(request: Request) -> dict[str, int]:
    cb: RedisCircuitBreaker = request.app.state.circuit_breaker
    cleared = await cb.reset_all()
    return {"cleared": cleared}
