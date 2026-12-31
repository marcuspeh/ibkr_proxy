from pydantic import field_validator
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

    # Trading ledger API. Leave LEDGER_URL blank to disable ledger recording.
    LEDGER_URL: str = ""
    LEDGER_TIMEOUT: float = 5.0
    # strategy_id recorded on every order.
    LEDGER_STRATEGY_ID: str = "ibkr_proxy"
    # IBKR account id; blank uses the account IB Gateway reports.
    LEDGER_ACCOUNT_ID: str = ""
    # Seconds between periodic full position syncs to the ledger.
    LEDGER_POSITION_SYNC_INTERVAL: float = 300.0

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

    @field_validator("LOG_DISABLED", mode="before")
    @classmethod
    def _empty_disabled_is_false(cls, value):
        if value is None or (isinstance(value, str) and not value.strip()):
            return False
        return value

    class Config:
        env_file = ".env"

settings = Settings()
