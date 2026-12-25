"""Environment-based settings. No credentials are hard-coded: DATABASE_URL must be provided
(see .env.example)."""
import os
from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "TrafficFlow AI API"
    environment: str = Field("development", description="development | test | production")
    log_level: str = "INFO"
    log_json: bool = True

    database_url: str = Field(..., description="SQLAlchemy URL, e.g. postgresql+psycopg://user:pwd@host:5432/db")
    db_pool_size: int = 5
    db_max_overflow: int = 10
    db_pool_recycle_s: int = 1800

    cors_origins: list[str] = ["http://localhost:5173", "http://127.0.0.1:5173"]

    # Pipeline artifacts produced by src/ (read-only for the API)
    project_root: str = PROJECT_ROOT
    models_dir: str = os.path.join(PROJECT_ROOT, "models")
    metrics_dir: str = os.path.join(PROJECT_ROOT, "outputs", "metrics")

    # Online prediction through Spark ML models (needs Java + pyspark in the API environment)
    enable_model_serving: bool = True

    # Pagination
    default_page_size: int = 168
    max_page_size: int = 5000

    @field_validator("cors_origins", mode="before")
    @classmethod
    def _split_origins(cls, v):
        if isinstance(v, str) and not v.strip().startswith("["):
            return [o.strip() for o in v.split(",") if o.strip()]
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
