from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    # IBKR Gateway connection settings
    IBKR_HOST: str = "127.0.0.1"
    IBKR_PORT: int = 4002
    IBKR_CLIENT_ID: int = 1
    
    # Webhook settings
    WEBHOOK_URL: str = "http://127.0.0.1:8000/webhook"
    
    # Proxy server settings
    PROXY_PORT: int = 5001
    PROXY_HOST: str = "0.0.0.0"

    # Logging SDK. The project name is the Kafka message key.
    LOG_KAFKA_BROKERS: str = "logging-kafka:9092"
    LOG_TOPIC: str = "logs"
    LOG_PROJECT: str = "ibkr-proxy"
    # 0 = synchronous sends; >0 buffers on a worker thread (drop-oldest).
    LOG_ASYNC_CAPACITY: int = 4096
    LOG_FLUSH_INTERVAL: float = 1.0
    # Non-empty (e.g. "1") falls back to stderr-only logging.
    LOG_DISABLED: bool = False
    LOG_LEVEL: str = "INFO"

    class Config:
        env_file = ".env"

settings = Settings()
