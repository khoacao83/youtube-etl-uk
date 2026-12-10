"""Cấu hình cho YouTube ETL UK."""
from pydantic  import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    ENV: str = "dev"
    GCP_PROJECT: str = "youtube-etl-uk"
    BQ_LOCATION: str = "asia-southeast1"
    BQ_RAW_DATASET: str = "yt_uk_dev_raw"
    BQ_CLEAN_DATASET: str = "yt_uk_dev_clean"


    RAW_RETENTION_DAYS: int= 30
    STATS_RETENTION_DAYS: int = 365
    COMMENT_RETENTION_DAYS: int = 30
    REFRESH_RETRNTION_DAYS: int = 30
    AUTHOR_HASH_SALT: SecretStr = SecretStr("")

    YOUTUBE_API_KEY_SECRET: str = ""
    YOUTUBE_API_KEY: SecretStr= SecretStr("")
    
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


settings = Settings()