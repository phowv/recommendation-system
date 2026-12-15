from pydantic import SecretStr, Field, AliasChoices
from pydantic_settings import BaseSettings, SettingsConfigDict


class PostgresSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    postgres_host: str
    postgres_port: int = 5432
    postgres_ml_db: str


class TrainingSettings(PostgresSettings):
    postgres_db: str
    postgres_analytics_db: str

    postgres_photos_view_user: str = Field(
        validation_alias=AliasChoices(
            "POSTGRES_PHOTOS_ML_VIEW_USER",
            "POSTGRES_PHOTOS_VIEW_USER",
        )
    )
    postgres_photos_view_password: SecretStr = Field(
        validation_alias=AliasChoices(
            "POSTGRES_PHOTOS_ML_VIEW_PASSWORD",
            "POSTGRES_PHOTOS_VIEW_PASSWORD",
        )
    )

    postgres_analytics_view_user: str
    postgres_analytics_view_password: SecretStr

    postgres_ml_user: str
    postgres_ml_password: SecretStr

    minio_endpoint: str
    minio_secure: bool = True
    minio_ml_user: str
    minio_ml_password: SecretStr


class ServingSettings(PostgresSettings):
    postgres_ml_view_user: str
    postgres_ml_view_password: SecretStr