from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_env: str = "development"
    app_host: str = "0.0.0.0"
    app_port: int = 8000
    database_url: str = "postgresql://aegis:aegis@localhost:5432/aegisfast"
    redis_url: str = "redis://localhost:6379/0"
    admin_master_key: str = "dev-master-key-change-me"
    auto_migrate: bool = True
    migrations_dir: Path = Path("migrations")
    mock_upstream_url: str = "http://localhost:9001"
    mock_secondary_upstream_url: str = "http://localhost:9002"
    groq_api_key: str = ""
    groq_base_url: str = "https://api.groq.com/openai/v1"
    gemini_api_key: str = ""
    gemini_base_url: str = "https://generativelanguage.googleapis.com/v1beta/openai"
    auth_cache_ttl_seconds: int = 60
    upstream_connect_timeout_seconds: float = 5.0
    upstream_read_timeout_seconds: float = 60.0
    cleanup_shield_seconds: float = 2.0
    httpx_max_connections: int = 200
    httpx_max_keepalive_connections: int = 50
    default_max_output_tokens: int = 512
    max_reservation_output_tokens: int = 4096
    budget_lease_ttl_seconds: int = 120
    lease_reaper_interval_seconds: float = 5.0
    exact_cache_ttl_seconds: int = 300
    pricing_cache_ttl_seconds: int = 60
    request_deadline_seconds: float = 30.0
    retry_max_attempts_per_target: int = 2
    retry_base_delay_ms: int = 50
    retry_max_delay_ms: int = 500
    circuit_failure_threshold: int = 5
    circuit_window_seconds: int = 30
    circuit_cooldown_seconds: float = 15.0
    otel_service_name: str = "aegisfast-gateway"
    otel_exporter_otlp_endpoint: str = ""
    ledger_batch_max_size: int = 100
    ledger_flush_interval_ms: int = 50
    ledger_queue_max_size: int = 10000


@lru_cache
def get_settings() -> Settings:
    return Settings()
