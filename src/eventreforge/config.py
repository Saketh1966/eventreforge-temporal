"""Runtime configuration for EventReforge."""

from __future__ import annotations

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="EVENTREFORGE_",
        env_file=".env",
        extra="ignore",
    )

    env: str = "local"
    host: str = "127.0.0.1"
    port: int = 8000
    db_path: Path = Path("data/runtime/eventreforge.db")
    api_key: str = "dev-local-eventreforge-key-change-me"
    require_api_key: bool = False
    temporal_target: str = "localhost:7233"
    temporal_namespace: str = "default"
    task_queue: str = "eventreforge-saga-queue"
    simulate_payments: bool = True
    hitl_threshold_usd: float = 5000.0


def get_settings() -> Settings:
    return Settings()
