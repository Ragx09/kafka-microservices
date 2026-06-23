from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "orders"
    KAFKA_DLQ_TOPIC: str = "orders.dlq"
    KAFKA_GROUP_ID: str = "order-processor-group"
    KAFKA_AUTO_OFFSET_RESET: str = "earliest"
    DATABASE_URL: str = "postgresql://user:pass@localhost:5432/orders_db"
    PROMETHEUS_PORT: int = 8001
    MAX_RETRIES: int = 3
    RETRY_BASE_DELAY: float = 1.0


settings = Settings()
