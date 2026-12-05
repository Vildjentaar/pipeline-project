"""Configuration loader for the AIE 335 Git Repository Data Pipeline.

Loads structured settings from ``config/settings.yaml`` and secrets (such as
``GITHUB_TOKEN``) from ``.env`` / environment variables without hardcoding
configuration inside pipeline modules.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "settings.yaml"
DEFAULT_ENV_PATH = PROJECT_ROOT / ".env"


@dataclass(frozen=True)
class RepositoryConfig:
    owner: str
    name: str
    primary_language: str
    license: str
    reason: str

    @property
    def full_name(self) -> str:
        return f"{self.owner}/{self.name}"


@dataclass(frozen=True)
class GitHubAPIConfig:
    base_url: str
    api_version: str
    user_agent: str
    per_page: int
    connect_timeout_seconds: float
    read_timeout_seconds: float
    request_pause_seconds: float
    max_retries: int
    backoff_base_seconds: float
    max_backoff_seconds: float
    detail_per_page: int
    max_rate_limit_wait_seconds: float


@dataclass(frozen=True)
class ExtractionConfig:
    initial_window_days: int
    overlap_hours: int


@dataclass(frozen=True)
class StorageConfig:
    raw_dir: Path
    processed_dir: Path
    warehouse_path: Path
    logs_dir: Path
    raw_retention_days: int
    parquet_partition_by: str


@dataclass(frozen=True)
class PipelineConfig:
    project_root: Path
    github_api: GitHubAPIConfig
    extraction: ExtractionConfig
    storage: StorageConfig
    repositories: tuple[RepositoryConfig, ...]


def _resolve_path(base: Path, raw_path: str) -> Path:
    path = Path(raw_path)
    return path if path.is_absolute() else (base / path).resolve()


def load_config(
    config_path: Path | str | None = None,
    env_path: Path | str | None = None,
) -> PipelineConfig:
    """Load YAML configuration and environment variables."""
    resolved_env = Path(env_path) if env_path is not None else DEFAULT_ENV_PATH
    if resolved_env.exists():
        load_dotenv(dotenv_path=resolved_env, override=False)

    resolved_config = (
        Path(config_path) if config_path is not None else DEFAULT_CONFIG_PATH
    )
    if not resolved_config.exists():
        raise FileNotFoundError(f"Configuration file not found: {resolved_config}")

    with resolved_config.open("r", encoding="utf-8") as fh:
        data: dict[str, Any] = yaml.safe_load(fh) or {}

    api_raw = data["github_api"]
    github_api = GitHubAPIConfig(
        base_url=str(api_raw["base_url"]).rstrip("/"),
        api_version=str(api_raw["api_version"]),
        user_agent=str(api_raw["user_agent"]),
        per_page=int(api_raw["per_page"]),
        connect_timeout_seconds=float(api_raw["connect_timeout_seconds"]),
        read_timeout_seconds=float(api_raw["read_timeout_seconds"]),
        request_pause_seconds=float(api_raw["request_pause_seconds"]),
        max_retries=int(api_raw["max_retries"]),
        backoff_base_seconds=float(api_raw["backoff_base_seconds"]),
        max_backoff_seconds=float(api_raw["max_backoff_seconds"]),
        detail_per_page=int(api_raw.get("detail_per_page", 300)),
        max_rate_limit_wait_seconds=float(
            api_raw.get("max_rate_limit_wait_seconds", 900)
        ),
    )

    ext_raw = data["extraction"]
    extraction = ExtractionConfig(
        initial_window_days=int(ext_raw["initial_window_days"]),
        overlap_hours=int(ext_raw["overlap_hours"]),
    )

    storage_raw = data["storage"]
    storage = StorageConfig(
        raw_dir=_resolve_path(PROJECT_ROOT, str(storage_raw["raw_dir"])),
        processed_dir=_resolve_path(PROJECT_ROOT, str(storage_raw["processed_dir"])),
        warehouse_path=_resolve_path(
            PROJECT_ROOT, str(storage_raw["warehouse_path"])
        ),
        logs_dir=_resolve_path(PROJECT_ROOT, str(storage_raw["logs_dir"])),
        raw_retention_days=int(storage_raw["raw_retention_days"]),
        parquet_partition_by=str(storage_raw["parquet_partition_by"]),
    )

    repos_raw = data.get("repositories", [])
    if not repos_raw:
        raise ValueError("At least one repository must be configured in settings.yaml")

    repositories = tuple(
        RepositoryConfig(
            owner=str(repo["owner"]),
            name=str(repo["name"]),
            primary_language=str(repo["primary_language"]),
            license=str(repo.get("license", "Unknown")),
            reason=str(repo.get("reason", "")),
        )
        for repo in repos_raw
    )

    return PipelineConfig(
        project_root=PROJECT_ROOT,
        github_api=github_api,
        extraction=extraction,
        storage=storage,
        repositories=repositories,
    )


def get_github_token(required: bool = False) -> str | None:
    """Read GITHUB_TOKEN from the environment without ever printing its value."""
    load_dotenv(dotenv_path=DEFAULT_ENV_PATH, override=False)
    token = os.getenv("GITHUB_TOKEN", "").strip()
    if not token or token == "your_github_personal_access_token_here":
        if required:
            raise EnvironmentError(
                "GITHUB_TOKEN is not set. Add a valid token to project/.env "
                "(see project/.env.example)."
            )
        return None
    return token


def _main() -> None:
    cfg = load_config()
    token_present = get_github_token(required=False) is not None
    print(f"Project root: {cfg.project_root}")
    print(f"GitHub API base URL: {cfg.github_api.base_url}")
    print(
        f"Extraction window: {cfg.extraction.initial_window_days} days "
        f"(overlap: {cfg.extraction.overlap_hours} hours)"
    )
    print(f"GITHUB_TOKEN configured: {token_present}")
    print("Configured repositories:")
    for repo in cfg.repositories:
        print(f"  - {repo.full_name} ({repo.primary_language}, {repo.license})")


if __name__ == "__main__":
    _main()
