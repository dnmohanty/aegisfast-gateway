import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException, status

from app.config import Settings

GROQ_UNSUPPORTED_FIELDS = frozenset({"logprobs", "top_logprobs", "logit_bias"})
GEMINI_UNSUPPORTED_FIELDS = frozenset({"logprobs", "top_logprobs", "logit_bias", "user"})


@dataclass(frozen=True)
class ProviderTarget:
    provider: str
    model: str
    base_url: str
    api_key: str


class ProviderAdapter(ABC):
    name: str

    def build_url(self, base_url: str) -> str:
        return f"{base_url.rstrip('/')}/chat/completions"

    def build_headers(self, api_key: str, passthrough_headers: dict[str, str]) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        return headers

    @abstractmethod
    def prepare_payload(
        self, payload: dict[str, Any], target_model: str, stream: bool
    ) -> dict[str, Any]:
        raise NotImplementedError


@dataclass(frozen=True)
class RouteCandidate:
    adapter: ProviderAdapter
    target: ProviderTarget


class MockAdapter(ProviderAdapter):
    name = "mock"

    def build_headers(self, api_key: str, passthrough_headers: dict[str, str]) -> dict[str, str]:
        headers = super().build_headers(api_key, passthrough_headers)
        for key, value in passthrough_headers.items():
            if key.lower().startswith("x-mock-"):
                headers[key] = value
        return headers

    def prepare_payload(
        self, payload: dict[str, Any], target_model: str, stream: bool
    ) -> dict[str, Any]:
        body = dict(payload)
        body["model"] = target_model
        if stream:
            body["stream_options"] = {"include_usage": True}
        return body


class GroqAdapter(ProviderAdapter):
    name = "groq"

    def prepare_payload(
        self, payload: dict[str, Any], target_model: str, stream: bool
    ) -> dict[str, Any]:
        body = {k: v for k, v in payload.items() if k not in GROQ_UNSUPPORTED_FIELDS}
        body["model"] = target_model
        if body.get("temperature") == 0:
            body["temperature"] = 1e-8
        if stream:
            body["stream_options"] = {"include_usage": True}
        return body


class GeminiAdapter(ProviderAdapter):
    name = "gemini"

    def prepare_payload(
        self, payload: dict[str, Any], target_model: str, stream: bool
    ) -> dict[str, Any]:
        body = {k: v for k, v in payload.items() if k not in GEMINI_UNSUPPORTED_FIELDS}
        body["model"] = target_model
        if stream:
            body["stream_options"] = {"include_usage": True}
        return body


_MOCK_ADAPTER = MockAdapter()
_GROQ_ADAPTER = GroqAdapter()
_GEMINI_ADAPTER = GeminiAdapter()


def resolve_route_chain(requested_model: str, settings: Settings) -> list[RouteCandidate]:
    if requested_model in {"mock-fast", "mock-chaos"}:
        return [
            RouteCandidate(
                adapter=_MOCK_ADAPTER,
                target=ProviderTarget(
                    provider="mock",
                    model=requested_model,
                    base_url=f"{settings.mock_upstream_url.rstrip('/')}/v1",
                    api_key="mock-local-key",
                ),
            )
        ]

    if requested_model == "chaos-chat":
        return [
            RouteCandidate(
                adapter=_MOCK_ADAPTER,
                target=ProviderTarget(
                    provider="mock-primary",
                    model="mock-fast",
                    base_url=f"{settings.mock_upstream_url.rstrip('/')}/v1",
                    api_key="mock-primary-key",
                ),
            ),
            RouteCandidate(
                adapter=_MOCK_ADAPTER,
                target=ProviderTarget(
                    provider="mock-secondary",
                    model="mock-fast",
                    base_url=f"{settings.mock_secondary_upstream_url.rstrip('/')}/v1",
                    api_key="mock-secondary-key",
                ),
            ),
        ]

    if requested_model in {"groq-fast", "openai/gpt-oss-20b"}:
        if not settings.groq_api_key:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Groq API key is not configured",
            )
        return [
            RouteCandidate(
                adapter=_GROQ_ADAPTER,
                target=ProviderTarget(
                    provider="groq",
                    model="openai/gpt-oss-20b",
                    base_url=settings.groq_base_url,
                    api_key=settings.groq_api_key,
                ),
            )
        ]

    if requested_model in {"groq-large", "openai/gpt-oss-120b"}:
        if not settings.groq_api_key:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Groq API key is not configured",
            )
        return [
            RouteCandidate(
                adapter=_GROQ_ADAPTER,
                target=ProviderTarget(
                    provider="groq",
                    model="openai/gpt-oss-120b",
                    base_url=settings.groq_base_url,
                    api_key=settings.groq_api_key,
                ),
            )
        ]

    if requested_model in {"gemini-flash", "gemini-3.8-flash"}:
        if not settings.gemini_api_key:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Gemini API key is not configured",
            )
        return [
            RouteCandidate(
                adapter=_GEMINI_ADAPTER,
                target=ProviderTarget(
                    provider="gemini",
                    model="gemini-3.8-flash",
                    base_url=settings.gemini_base_url,
                    api_key=settings.gemini_api_key,
                ),
            )
        ]

    if requested_model == "fast-chat":
        chain: list[RouteCandidate] = []
        if settings.groq_api_key:
            chain.append(
                RouteCandidate(
                    adapter=_GROQ_ADAPTER,
                    target=ProviderTarget(
                        provider="groq",
                        model="openai/gpt-oss-20b",
                        base_url=settings.groq_base_url,
                        api_key=settings.groq_api_key,
                    ),
                )
            )
        if settings.gemini_api_key:
            chain.append(
                RouteCandidate(
                    adapter=_GEMINI_ADAPTER,
                    target=ProviderTarget(
                        provider="gemini",
                        model="gemini-3.8-flash",
                        base_url=settings.gemini_base_url,
                        api_key=settings.gemini_api_key,
                    ),
                )
            )
        if chain:
            return chain
        return [
            RouteCandidate(
                adapter=_MOCK_ADAPTER,
                target=ProviderTarget(
                    provider="mock",
                    model="mock-fast",
                    base_url=f"{settings.mock_upstream_url.rstrip('/')}/v1",
                    api_key="mock-local-key",
                ),
            )
        ]

    raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=f"Unsupported model: {requested_model}",
    )


def resolve_target(
    requested_model: str, settings: Settings
) -> tuple[ProviderAdapter, ProviderTarget]:
    first = resolve_route_chain(requested_model, settings)[0]
    return first.adapter, first.target


def list_catalog_models(allowed_models: list[str]) -> list[dict[str, Any]]:
    now = int(time.time())
    catalog = [
        ("fast-chat", "aegisfast-alias"),
        ("chaos-chat", "aegisfast-alias"),
        ("mock-fast", "mock"),
        ("mock-chaos", "mock"),
        ("groq-fast", "groq"),
        ("groq-large", "groq"),
        ("gemini-flash", "gemini"),
    ]
    allowed = set(allowed_models)
    return [
        {"id": model_id, "object": "model", "created": now, "owned_by": owner}
        for model_id, owner in catalog
        if not allowed or model_id in allowed
    ]
