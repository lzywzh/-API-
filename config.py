from pydantic_settings import BaseSettings
from typing import Literal
from functools import lru_cache


class Settings(BaseSettings):
    API_TITLE: str = "高并发 API 限流与计费网关"
    API_VERSION: str = "1.0.0"
    
    DATABASE_URL: str = "sqlite:///./gateway.db"
    
    RATE_LIMITER_CLEANUP_INTERVAL: int = 300
    
    LOG_BUFFER_SIZE: int = 1000
    LOG_FLUSH_INTERVAL: float = 5.0
    LOG_DIR: str = "./logs"
    
    FALLBACK_ENABLED: bool = True
    CIRCUIT_BREAKER_FAILURE_THRESHOLD: int = 5
    CIRCUIT_BREAKER_RECOVERY_TIMEOUT: int = 30
    
    MAX_REQUESTS_PER_SECOND: int = 10000
    
    class Config:
        env_file = ".env"
        case_sensitive = True


@lru_cache()
def get_settings() -> Settings:
    return Settings()


settings = get_settings()


class UserTierConfig:
    FREE = {
        "name": "free",
        "rate_limit_per_second": 10,
        "burst_capacity": 50,
        "daily_quota": 1000,
        "cost_per_request": 0,
        "max_concurrent": 5
    }
    
    NORMAL = {
        "name": "normal",
        "rate_limit_per_second": 50,
        "burst_capacity": 200,
        "daily_quota": 10000,
        "cost_per_request": 0.01,
        "max_concurrent": 20
    }
    
    PREMIUM = {
        "name": "premium",
        "rate_limit_per_second": 200,
        "burst_capacity": 1000,
        "daily_quota": 100000,
        "cost_per_request": 0.005,
        "max_concurrent": 100
    }
    
    @classmethod
    def get_config(cls, tier: Literal["free", "normal", "premium"]) -> dict:
        tier_map = {
            "free": cls.FREE,
            "normal": cls.NORMAL,
            "premium": cls.PREMIUM
        }
        return tier_map.get(tier, cls.FREE)
