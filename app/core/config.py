"""Service configuration, loaded from environment variables (and an optional .env file)."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal
from urllib.parse import urlparse
from uuid import UUID

from pydantic import Field, SecretStr, ValidationError, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

SERVICE_NAME = "activity-service"
SERVICE_TITLE = "Activity Service"
SERVICE_VERSION = "0.1.0"

DATABASE_URL_SCHEME = "postgresql+psycopg://"


class ConfigurationError(RuntimeError):
    """Raised at startup when required configuration is missing or invalid."""


class Settings(BaseSettings):
    """All runtime settings. Field names map to upper-case environment variables."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_env: Literal["local", "test", "dev", "prod"] = "local"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    database_url: str = Field(
        description="SQLAlchemy URL of this service's own database (postgresql+psycopg://...).",
    )
    db_connect_timeout_seconds: int = Field(default=3, ge=1, le=30)

    # Microsoft Entra External ID access-token validation.
    auth_tenant_id: str = Field(description="Directory (tenant) ID of the External ID tenant.")
    auth_oidc_metadata_url: str = Field(description="Tenant OpenID Connect metadata URL.")
    auth_audience: str = Field(
        description="Accepted token audience(s), comma-separated: the API application (client) ID."
    )
    auth_required_scopes: str = Field(
        default="RunCloud.Access", description="Space-separated delegated scopes required."
    )
    auth_jwks_cache_seconds: int = Field(default=3600, ge=60, le=86400)
    auth_http_timeout_seconds: float = Field(default=5, gt=0, le=30)

    # Garmin credentials at rest: comma-separated Fernet keys. The first key encrypts; all keys
    # decrypt (key rotation). Generate one with:
    #   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
    credentials_encryption_keys: str = Field(
        description="Fernet key(s) protecting stored Garmin credentials."
    )
    # Shared secret for internal (service-to-service) endpoints such as the scheduled-sync
    # trigger. Never routed through Kong.
    internal_service_token: str = Field(min_length=32)

    # gRPC API for other services (runcloud.activity.v1.ActivityService, Milestone 6). Served by
    # the API process next to REST; never routed through Kong.
    grpc_enabled: bool = True
    grpc_port: int = Field(default=50051, ge=1, le=65535)
    grpc_max_workers: int = Field(default=8, ge=1, le=64)
    # Callers: "<service name>=<secret>" pairs, comma-separated (each secret >= 32 characters).
    grpc_client_tokens: SecretStr | None = None
    # Service grants: "<service name>=<grant>[|<grant>]" (read_any_user: read any user's
    # normalized activities for analytics recovery, with an x-purpose). Without a grant a caller
    # needs the user's own access token.
    grpc_client_grants: str = ""

    # Kafka (used by the worker's outbox publisher).
    kafka_bootstrap_servers: str = "localhost:9094"
    kafka_activities_topic: str = "runcloud.activities"

    # Garmin Connect Personal API (official). Trusted configuration only: never taken from users.
    garmin_api_base_url: str = "https://personal.connectapi.garmin.com"
    garmin_http_timeout_seconds: float = Field(default=15, gt=0, le=60)
    garmin_max_retries: int = Field(default=3, ge=0, le=6)
    garmin_page_size: int = Field(default=100, ge=1, le=200)
    # Providers users may connect: garmin_personal (official API) and/or demo (mock data).
    activity_providers: str = "garmin_personal,demo"

    # Synchronization.
    sync_initial_days: int = Field(default=30, ge=1, le=90)
    sync_overlap_days: int = Field(default=3, ge=0, le=14)
    sync_max_range_days: int = Field(default=90, ge=1, le=366)
    sync_concurrency: int = Field(default=2, ge=1, le=16)
    sync_max_retries: int = Field(default=3, ge=0, le=10)
    sync_retry_base_seconds: int = Field(default=30, ge=1, le=3600)
    sync_lease_seconds: int = Field(default=300, ge=30, le=3600)
    manual_sync_min_interval_seconds: int = Field(default=60, ge=0, le=3600)

    # Worker loop.
    worker_poll_seconds: float = Field(default=1.0, gt=0, le=60)
    outbox_batch_size: int = Field(default=100, ge=1, le=1000)

    @field_validator("database_url")
    @classmethod
    def _check_database_url(cls, value: str) -> str:
        if not value.startswith(DATABASE_URL_SCHEME):
            raise ValueError(
                f"must start with '{DATABASE_URL_SCHEME}', e.g. "
                f"{DATABASE_URL_SCHEME}activity_app:<password>@localhost:5432/activity_db"
            )
        return value

    @field_validator("auth_tenant_id")
    @classmethod
    def _check_tenant_id(cls, value: str) -> str:
        try:
            return str(UUID(value))
        except ValueError:
            raise ValueError("must be the tenant's directory ID (a GUID)") from None

    @field_validator("auth_audience", "auth_required_scopes")
    @classmethod
    def _check_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty")
        return value

    @field_validator("grpc_client_tokens")
    @classmethod
    def _check_grpc_clients(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        for part in value.get_secret_value().split(","):
            if not part.strip():
                continue
            name, sep, secret = part.strip().partition("=")
            if not sep or not name.strip():
                raise ValueError("use '<service name>=<secret>' pairs, comma-separated")
            if len(secret.strip()) < 32:
                raise ValueError(
                    f"the secret for '{name.strip()}' must have at least 32 characters"
                )
        return value

    @field_validator("credentials_encryption_keys")
    @classmethod
    def _check_encryption_keys(cls, value: str) -> str:
        from cryptography.fernet import Fernet

        keys = [part.strip() for part in value.split(",") if part.strip()]
        if not keys:
            raise ValueError("at least one Fernet key is required")
        for key in keys:
            try:
                Fernet(key)
            except ValueError:
                raise ValueError(
                    "each key must be a urlsafe-base64 32-byte Fernet key "
                    "(see the generate command in .env.example)"
                ) from None
        return value

    @field_validator("activity_providers")
    @classmethod
    def _check_providers(cls, value: str) -> str:
        allowed = {"garmin_personal", "demo"}
        names = {part.strip() for part in value.split(",") if part.strip()}
        if not names or not names <= allowed:
            raise ValueError(f"must be a comma-separated subset of {sorted(allowed)}")
        return value

    @model_validator(mode="after")
    def _check_garmin_base_url(self) -> Settings:
        # SSRF guard: the Garmin endpoint is trusted configuration and must be Garmin's HTTPS
        # host. Tests may point it at a local stub (APP_ENV=test only).
        parsed = urlparse(self.garmin_api_base_url)
        host = parsed.hostname or ""
        is_garmin = parsed.scheme == "https" and (
            host == "garmin.com"
            or host.endswith(".garmin.com")
            or host == "garmin.cn"
            or host.endswith(".garmin.cn")
        )
        if not is_garmin and self.app_env != "test":
            raise ValueError(
                "GARMIN_API_BASE_URL must be an https URL on garmin.com or garmin.cn "
                "(other hosts are accepted only when APP_ENV=test)"
            )
        return self

    @property
    def enabled_providers(self) -> frozenset[str]:
        return frozenset(p.strip() for p in self.activity_providers.split(",") if p.strip())

    @property
    def grpc_clients(self) -> dict[str, str]:
        """Caller name -> secret."""
        raw = self.grpc_client_tokens.get_secret_value() if self.grpc_client_tokens else ""
        return dict(part.strip().split("=", 1) for part in raw.split(",") if part.strip())

    @property
    def grpc_grants(self) -> dict[str, frozenset[str]]:
        grants: dict[str, frozenset[str]] = {}
        for part in self.grpc_client_grants.split(","):
            if part.strip():
                name, _, values = part.strip().partition("=")
                grants[name.strip()] = frozenset(v.strip() for v in values.split("|") if v.strip())
        return grants

    @property
    def encryption_keys(self) -> list[str]:
        return [
            part.strip() for part in self.credentials_encryption_keys.split(",") if part.strip()
        ]

    @model_validator(mode="after")
    def _check_metadata_url(self) -> Settings:
        scheme = urlparse(self.auth_oidc_metadata_url).scheme
        if scheme != "https" and not (scheme == "http" and self.app_env == "test"):
            raise ValueError(
                "AUTH_OIDC_METADATA_URL must use https (http is accepted only when APP_ENV=test)"
            )
        return self

    @property
    def auth_audiences(self) -> tuple[str, ...]:
        return tuple(part.strip() for part in self.auth_audience.split(",") if part.strip())

    @property
    def auth_required_scope_set(self) -> frozenset[str]:
        return frozenset(self.auth_required_scopes.split())


def load_settings(**overrides: object) -> Settings:
    """Build settings, turning validation errors into one actionable message."""
    try:
        return Settings(**overrides)  # type: ignore[arg-type]
    except ValidationError as exc:
        problems = []
        for error in exc.errors():
            variable = "_".join(str(part) for part in error["loc"]).upper() or "SETTINGS"
            problems.append(f"  - {variable}: {error['msg']}")
        raise ConfigurationError(
            f"{SERVICE_NAME}: invalid configuration\n"
            + "\n".join(problems)
            + "\nSet these environment variables or add them to a .env file (see .env.example)."
        ) from None


@lru_cache
def get_settings() -> Settings:
    return load_settings()
