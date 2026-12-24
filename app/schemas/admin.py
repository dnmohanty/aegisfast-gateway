from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, Field


class TenantCreate(BaseModel):
    name: str = Field(min_length=2, max_length=120)


class TenantResponse(BaseModel):
    id: UUID
    name: str
    created_at: datetime


class VirtualKeyCreate(BaseModel):
    tenant_id: UUID
    name: str = Field(min_length=2, max_length=120)
    allowed_models: list[str] = Field(default_factory=list)
    rpm_limit: int = Field(default=60, gt=0, le=100000)
    tpm_limit: int = Field(default=100000, gt=0, le=100000000)
    budget_cap_usd: Decimal = Field(ge=Decimal("0"), max_digits=14, decimal_places=6)


class VirtualKeyResponse(BaseModel):
    id: UUID
    tenant_id: UUID
    name: str
    key_prefix: str
    allowed_models: list[str]
    rpm_limit: int
    tpm_limit: int
    budget_cap_usd: Decimal
    spent_usd: Decimal
    revoked_at: datetime | None
    created_at: datetime
    updated_at: datetime


class VirtualKeyCreatedResponse(VirtualKeyResponse):
    api_key: str


class VirtualKeyUpdate(BaseModel):
    allowed_models: list[str] | None = None
    rpm_limit: int | None = Field(default=None, gt=0, le=100000)
    tpm_limit: int | None = Field(default=None, gt=0, le=100000000)
    budget_cap_usd: Decimal | None = Field(
        default=None, ge=Decimal("0"), max_digits=14, decimal_places=6
    )


class CircuitStateResponse(BaseModel):
    provider: str
    model: str
    state: str
    consecutive_failures: int
    window_failures: int
    opened_at_ms: int
