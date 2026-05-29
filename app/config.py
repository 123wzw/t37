from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    redis_url: str = "redis://localhost:6379/0"
    mongo_url: str = "mongodb://localhost:27017"
    mongo_db: str = "crawler_config"
    heartbeat_ttl: int = 30

    model_config = {"env_prefix": "CRAWLER_", "env_file": ".env"}


settings = Settings()
