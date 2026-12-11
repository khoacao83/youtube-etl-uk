"""Cấu hình cho YouTube ETL UK."""
from pydantic  import SecretStr, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import Literal

class Settings(BaseSettings):
    ENV: Literal["dev", "prod", "ci"] = "dev"
    GCP_PROJECT: str = "youtube-etl-uk"
    BQ_LOCATION: str = "asia-southeast1"
    BQ_RAW_DATASET: str = ""
    BQ_CLEAN_DATASET: str = ""

    #Quota
    QUOTA_DAILY_LIMIT: int = Field(10_000, gt=0)
    QUOTA_RESERVE_PCT: int = Field(10, ge=0, le=50)
    QUOTA_RUN_CAP_PCT: int = Field(45, gt=0, le=100)
    SEARCH_FALLBACK_ENABLED: bool=True
    SEARCH_DAILY_UNIT_CAP: int = Field(1_000, ge=0)
    SEARCH_MAX_CALLS_PER_ARTIST: int =  Field(2, ge=0)
    SEARCH_COOLDOWN_DAYS: int= Field(7, ge=0)
    API_TIMEOUT_SEC: int =  Field(30, gt=0)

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

    @model_validator(mode="after")
    def derive_and_validate(self):
        if not self.BQ_RAW_DATASET:
            self.BQ_RAW_DATASET = f"yt_uk_{self.ENV}_raw"
        if not self.BQ_CLEAN_DATASET:
            self.BQ_CLEAN_DATASET= f"yt_uk_{self.ENV}_clean"
        if self.ENV =="prod" and "dev" in (self.BQ_CLEAN_DATASET +  self.BQ_RAW_DATASET):
            raise ValueError("ENV=prod but dataset point in dev")
        
        if self.QUOTA_RUN_CAP_PCT + self.QUOTA_RESERVE_PCT >100:
            raise ValueError("RUN_CAP_PCT + RESERVE_PCT <=100")
        usable = self.QUOTA_DAILY_LIMIT *(100-self.QUOTA_RESERVE_PCT)//100
        if self.SEARCH_DAILY_UNIT_CAP > usable:
            raise ValueError("SEARCH_DAILY_LIMIT cross limit quota used")
        if self.SEARCH_DAILY_UNIT_CAP %100:
            raise ValueError("SEARCH_DAILY_UNIT_CAP must %100 =0")
        return self

settings = Settings()

