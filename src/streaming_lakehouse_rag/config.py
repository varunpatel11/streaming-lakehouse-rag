"""Configuration settings for the Streaming Lakehouse & AI/RAG platform."""

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration supporting both local dev and containerized execution."""

    model_config = SettingsConfigDict(env_prefix="SLR_", env_file=".env", extra="ignore")

    project_root: Path = Path(__file__).resolve().parents[2]
    data_dir: Path = Path("data")
    warehouse_dir: Path = Path("warehouse")
    lancedb_dir: Path = Path("lancedb_data")
    duckdb_path: Path = Path("warehouse/analytics.duckdb")
    dbt_project_dir: Path = Path("dbt_project")

    kafka_bootstrap_servers: str = "localhost:19092"
    kafka_topic: str = "retail.market.events"
    iceberg_rest_uri: str | None = None
    s3_endpoint: str | None = None

    embedding_dim: int = 256
    chunk_size: int = 320
    chunk_overlap: int = 48
    openai_api_key: str | None = None

    def resolve_path(self, path: Path) -> Path:
        """Resolve relative paths against project_root."""
        return path if path.is_absolute() else (self.project_root / path)


def get_settings() -> Settings:
    """Return a Settings instance."""
    return Settings()
