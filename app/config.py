"""Application configuration loaded from environment variables / .env."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "SaaS ETL Connector"

    database_url: str = "mysql+pymysql://etl:etl@localhost:3306/etl"
    db_pool_size: int = 5
    db_pool_recycle: int = 3600

    http_timeout: float = 30.0
    http_max_retries: int = 5
    http_backoff_min: float = 2.0
    http_backoff_max: float = 60.0
    http_jitter: float = 1.0
    batch_size: int = 500

    github_token: str | None = None
    github_api_url: str = "https://api.github.com"
    github_owner: str = "encode"
    github_repo: str = "httpx"
    github_per_page: int = 100

    stripe_api_key: str | None = None
    stripe_api_url: str = "https://api.stripe.com/v1"
    stripe_page_size: int = 100

    hubspot_token: str | None = None
    hubspot_api_url: str = "https://api.hubapi.com"
    hubspot_page_size: int = 100


@lru_cache
def get_settings() -> Settings:
    return Settings()
