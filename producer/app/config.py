from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "orders"
    KAFKA_DLQ_TOPIC: str = "orders.dlq"
    SERVICE_NAME: str = "producer-service"


settings = Settings()
