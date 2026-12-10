"""Configuration for ComputeFlux."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Environment configuration for ComputeFlux ML DAGs."""

    model_config = SettingsConfigDict(env_prefix="COMPUTEFLUX_", env_file=".env", extra="ignore")

    db_path: str = "data/computeflux.db"
    api_key: str = "dev-computeflux-key-change-me"
    host: str = "127.0.0.1"
    port: int = 8000
    max_pod_retries: int = 3
    retry_backoff_seconds: float = 0.01


def get_settings() -> Settings:
    """Return configured Settings instance."""
    return Settings()
