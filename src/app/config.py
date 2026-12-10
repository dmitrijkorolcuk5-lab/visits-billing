from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/visits_billing"
    rabbit_url: str = "amqp://guest:guest@localhost:5672/"


settings = Settings()
