from functools import lru_cache
import os
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env.local", extra="ignore")

    service_name: str = "vorvik-service"
    database_url: str = "postgresql+asyncpg://vorvik:vorvik_dev_password@localhost:5432/vorvik_pms"
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap_servers: str = "localhost:19092"
    s3_endpoint_url: str = "http://localhost:9000"
    s3_access_key: str = "vorvik_minio"
    s3_secret_key: str = "vorvik_minio_secret"
    s3_bucket: str = "vorvik-private"

    # First-party JWT + Rotating Refresh Cookie Auth (Argon2id)
    jwt_secret_key: str = "change-me-in-production-min-32-chars-vorvik-pms-secret"
    jwt_algorithm: str = "HS256"
    access_token_expire_minutes: int = 15
    refresh_token_expire_days: int = 7
    cookie_secure: bool = False
    cookie_domain: str | None = None
    cookie_samesite: str = "lax"

    # Transactional Email (Gmail SMTP primary from vorwiktechnical@gmail.com; Resend fallback)
    smtp_host: str = "smtp.gmail.com"
    smtp_port: int = 587
    smtp_user: str = "vorwiktechnical@gmail.com"
    smtp_password: str = ""
    gmail_app_password: str = ""
    smtp_from_email: str = "VORWIK Hospitality <vorwiktechnical@gmail.com>"
    resend_api_key: str = ""
    resend_from_email: str = "VORWIK Reservations <reservations@vorwik.com>"
    sales_notify_email: str = "sachinigunasekara2004@gmail.com"
    public_app_url: str = "https://vorwik.com"

    @property
    def is_production(self) -> bool:
        return (
            os.getenv("VERCEL") == "1"
            or os.getenv("VORWIK_ENV", "").strip().lower() == "production"
            or os.getenv("ENVIRONMENT", "").strip().lower() == "production"
        )

    @property
    def effective_cookie_secure(self) -> bool:
        return bool(self.cookie_secure or self.is_production)


@lru_cache
def get_settings() -> Settings:
    return Settings()
