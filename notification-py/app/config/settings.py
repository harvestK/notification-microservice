from typing import Optional
from pydantic_settings import BaseSettings
from pydantic import field_validator

class Settings(BaseSettings):
    """Application settings using Pydantic for validation"""

    # Application
    app_name: str = "Notification Microservice"
    app_version: str = "2.0.0"
    debug: bool = False
    base_url: str = "https://seg.guot.cg"
    support_phone: str = "+242 XXX XXX XXX"

    # Admin UI
    admin_user: str = "admin"
    admin_password: Optional[str] = None

    # API Key (protects /notifications endpoints)
    api_key: Optional[str] = None

    # Database
    database_url: str = "postgresql+psycopg2://postgres:postgres@localhost:5432/notifydb"
    database_echo: bool = False

    # RabbitMQ
    rabbit_url: str = "amqp://guest:guest@rabbitmq:5672/"
    rabbit_queue_name: str = "notifications"
    rabbit_dlx_name: str = "notifications_dlx"
    rabbit_dlx_routing_key: str = "notifications_dlq"
    rabbit_connection_pool_size: int = 10
    rabbit_max_channels_per_connection: int = 10

    # Email (for future implementation)
    smtp_host: Optional[str] = None
    smtp_port: int = 587
    smtp_username: Optional[str] = None
    smtp_password: Optional[str] = None
    smtp_use_tls: bool = True
    email_from: Optional[str] = None

    # SMS Gateway
    sms_gateway_url: Optional[str] = None
    sms_gateway_api_key: Optional[str] = None

    # Logging
    log_level: str = "INFO"
    log_format: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"

    # Worker
    worker_max_retries: int = 3
    worker_retry_delay: int = 5           # seconds (base, then exponential back-off)
    worker_batch_size: int = 10
    worker_concurrent_consumers: int = 3  # number of concurrent consumer coroutines
    worker_prefetch_count: int = 10       # QoS prefetch per consumer channel

    # Health Check
    health_check_interval: int = 30  # seconds

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, v):
        """Validate database URL format"""
        if not v.startswith(("postgresql://", "postgresql+psycopg2://")):
            raise ValueError("Database URL must start with postgresql:// or postgresql+psycopg2://")
        return v

    @field_validator("rabbit_url")
    @classmethod
    def validate_rabbit_url(cls, v):
        """Validate RabbitMQ URL format"""
        if not v.startswith("amqp://") and not v.startswith("amqps://"):
            raise ValueError("RabbitMQ URL must start with amqp:// or amqps://")
        return v

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, v):
        """Validate log level"""
        valid_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        if v.upper() not in valid_levels:
            raise ValueError(f"Log level must be one of: {valid_levels}")
        return v.upper()

    @field_validator("smtp_host", "smtp_username", "smtp_password", "email_from", mode='before')
    @classmethod
    def validate_smtp_config(cls, v, info):
        """Validate SMTP configuration"""
        smtp_fields = ["smtp_host", "smtp_username", "smtp_password", "email_from"]
        if info.field_name in smtp_fields and v is not None:
            # If one SMTP field is set, all should be set
            for other_field in smtp_fields:
                if other_field != info.field_name and info.data.get(other_field) is None:
                    raise ValueError(f"If {info.field_name} is set, {other_field} must also be set")
        return v

    @field_validator("sms_gateway_url", "sms_gateway_api_key", mode='before')
    @classmethod
    def validate_sms_config(cls, v, info):
        """Validate SMS Gateway configuration"""
        sms_fields = ["sms_gateway_url", "sms_gateway_api_key"]
        if info.field_name in sms_fields and v is not None:
            # If one SMS field is set, all should be set
            for other_field in sms_fields:
                if other_field != info.field_name and info.data.get(other_field) is None:
                    raise ValueError(f"If {info.field_name} is set, {other_field} must also be set")
        return v

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False

# Global settings instance
_settings: Optional[Settings] = None

def get_settings() -> Settings:
    """Get application settings (singleton pattern)"""
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings

def reload_settings():
    """Reload settings (useful for testing)"""
    global _settings
    _settings = None
