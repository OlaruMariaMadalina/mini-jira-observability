from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    SERVICE_NAME: str = "ticket-processor"
    SERVICE_NAMESPACE: str = "mini-jira"
    LOG_LEVEL: str = "INFO"
    OTEL_EXPORTER_OTLP_ENDPOINT: str = "http://localhost:4318/v1/traces"

    RABBIT_EXCHANGE_NAME: str = "events.topic"
    RABBIT_EXCHANGE_TYPE: str = "topic"
    RABBITMQ_HOST: str = "localhost"
    RABBITMQ_PORT: int = 5672

    RABBITMQ_USER: str
    RABBITMQ_PASSWORD: str

    RABBIT_QUEUE_NAME: str = "ticket-processor.queue"
    RABBIT_BINDING_KEY: str = "demo.*"
    RABBIT_PREFETCH_COUNT: int = 10
    
    @property
    def RABBITMQ_URL(self) -> str:
        return f"amqp://{self.RABBITMQ_USER}:{self.RABBITMQ_PASSWORD}@{self.RABBITMQ_HOST}:{self.RABBITMQ_PORT}/"

settings = Settings()