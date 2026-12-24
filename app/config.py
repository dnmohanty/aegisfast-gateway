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


@lru_cache
def get_settings() -> Settings:
    return Settings()
