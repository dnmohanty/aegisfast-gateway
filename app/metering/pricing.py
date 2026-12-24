import math
import time
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_HALF_UP, Decimal

import asyncpg

from app.schemas.chat import ChatMessage

MICRO_UNIT = Decimal("1000000")
ONE_MILLION = Decimal("1000000")
USD_QUANT = Decimal("0.000001")


@dataclass(frozen=True)
class ModelPricing:
    provider: str
    model: str
    input_cost_per_1m_usd: Decimal
    output_cost_per_1m_usd: Decimal


DEFAULT_PRICING = ModelPricing(
    provider="default",
    model="default",
    input_cost_per_1m_usd=Decimal("0.200000"),
    output_cost_per_1m_usd=Decimal("0.600000"),
)


def usd_to_micros(amount: Decimal) -> int:
    scaled = (amount * MICRO_UNIT).to_integral_value(rounding=ROUND_HALF_UP)
    return int(scaled)


def micros_to_usd(micros: int) -> Decimal:
    return (Decimal(micros) / MICRO_UNIT).quantize(USD_QUANT, rounding=ROUND_HALF_UP)


def estimate_input_tokens(messages: list[ChatMessage]) -> int:
    total_chars = 0
    for msg in messages:
        if isinstance(msg.content, str):
            total_chars += len(msg.content)
        else:
            for block in msg.content:
                text_val = block.get("text")
                if isinstance(text_val, str):
                    total_chars += len(text_val)
    return max(4, math.ceil(total_chars / 3.5) + len(messages) * 4)


def compute_cost_micros(
    input_tokens: int,
    output_tokens: int,
    pricing: ModelPricing,
    round_up: bool = False,
) -> int:
    if input_tokens <= 0 and output_tokens <= 0:
        return 0
    in_usd = (Decimal(max(0, input_tokens)) * pricing.input_cost_per_1m_usd) / ONE_MILLION
    out_usd = (Decimal(max(0, output_tokens)) * pricing.output_cost_per_1m_usd) / ONE_MILLION
    total_usd = in_usd + out_usd
    rounding = ROUND_CEILING if round_up else ROUND_HALF_UP
    micros = int((total_usd * MICRO_UNIT).to_integral_value(rounding=rounding))
    if round_up and total_usd > 0 and micros == 0:
        return 1
    return micros


class PricingService:
    def __init__(self, db_pool: asyncpg.Pool, ttl_seconds: int = 60) -> None:
        self._db_pool = db_pool
        self._ttl_seconds = ttl_seconds
        self._cache: dict[tuple[str, str], tuple[float, ModelPricing]] = {}

    async def get_pricing(self, provider: str, model: str) -> ModelPricing:
        key = (provider, model)
        now = time.monotonic()
        cached = self._cache.get(key)
        if cached is not None and cached[0] > now:
            return cached[1]

        async with self._db_pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT provider, model, input_cost_per_1m_usd, output_cost_per_1m_usd
                FROM model_pricing
                WHERE provider = $1 AND model = $2
                """,
                provider,
                model,
            )

        if row is None:
            pricing = DEFAULT_PRICING
        else:
            pricing = ModelPricing(
                provider=str(row["provider"]),
                model=str(row["model"]),
                input_cost_per_1m_usd=Decimal(str(row["input_cost_per_1m_usd"])),
                output_cost_per_1m_usd=Decimal(str(row["output_cost_per_1m_usd"])),
            )

        self._cache[key] = (now + self._ttl_seconds, pricing)
        return pricing
