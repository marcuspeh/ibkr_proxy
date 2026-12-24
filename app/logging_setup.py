"""Central logging setup for the logging-system SDK.

Call sites use :func:`client` instead of stdlib ``logging.getLogger`` so
events flow through the Kafka pipeline. Stdlib logging still gets a stderr
handler, and ``LoggingHandler`` is attached to the root logger so
third-party libraries are forwarded too.
"""

from __future__ import annotations

import logging
import sys
from contextlib import contextmanager
from typing import Iterator, Optional

from .config import settings

try:
    import loggingsdk
    from loggingsdk import Client, LoggingHandler, ParseLevel, log_id_var, new_log_id
except Exception:  # pragma: no cover - SDK unavailable
    loggingsdk = None  # type: ignore[assignment]
    Client = None  # type: ignore[assignment]
    LoggingHandler = None  # type: ignore[assignment]
    ParseLevel = None  # type: ignore[assignment]
    log_id_var = None  # type: ignore[assignment]
    new_log_id = None  # type: ignore[assignment]

# Shared SDK client. None when the SDK is unavailable or disabled.
_client_instance: Optional["loggingsdk.Client"] = None


class _StdlibClient:
    """Stand-in that writes through stdlib logging (the stderr handler)."""

    def __init__(self, name: str = "ibkr-proxy") -> None:
        self._logger = logging.getLogger(name)

    @property
    def project(self) -> str:  # pragma: no cover - read for tests
        return ""

    def debug(self, message, *args, **kwargs) -> None:
        self._logger.debug(message, *args, **kwargs)

    def info(self, message, *args, **kwargs) -> None:
        self._logger.info(message, *args, **kwargs)

    def warn(self, message, *args, **kwargs) -> None:
        self._logger.warning(message, *args, **kwargs)

    def error(self, message, *args, **kwargs) -> None:
        self._logger.error(message, *args, **kwargs)

    def fatal(self, message, *args, **kwargs) -> None:
        self._logger.critical(message, *args, **kwargs)

    def close(self, *_args, **_kwargs) -> None:
        pass


def setup_logging() -> Optional["loggingsdk.Client"]:
    """Configure stdlib logging and build the SDK client. Idempotent."""
    global _client_instance

    if _client_instance is not None:
        return _client_instance

    # Stderr first so there is always some output, even without the SDK.
    stderr_handler = logging.StreamHandler(sys.stderr)
    stderr_handler.setFormatter(
        logging.Formatter(
            fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
        ),
    )

    root = logging.getLogger()
    root.setLevel(_parse_level(settings.LOG_LEVEL))
    for h in list(root.handlers):
        root.removeHandler(h)
    root.addHandler(stderr_handler)

    if settings.LOG_DISABLED or loggingsdk is None:
        return None

    _client_instance = Client(
        bootstrap=settings.LOG_KAFKA_BROKERS,
        project=settings.LOG_PROJECT,
        topic=settings.LOG_TOPIC,
        async_capacity=settings.LOG_ASYNC_CAPACITY,
        flush_interval=settings.LOG_FLUSH_INTERVAL,
        min_level=ParseLevel(settings.LOG_LEVEL.upper())[0],
    )
    root.addHandler(LoggingHandler(_client_instance))
    return _client_instance


def client():
    """Return the shared SDK client, building it on first call."""
    if _client_instance is None:
        setup_logging()
    return _client_instance if _client_instance is not None else _StdlibClient()


@contextmanager
def log_id_scope(request_id: Optional[str] = None) -> Iterator[str]:
    """Bind a correlation id outside a request, e.g. in background tasks.

    Reuses an already-bound id when nested, otherwise generates one.
    """
    if log_id_var is None:
        yield request_id or "unknown"
        return

    existing = log_id_var.get()
    if existing:
        yield existing
        return

    resolved = request_id or (new_log_id() if new_log_id is not None else "unknown")
    token = log_id_var.set(resolved)
    try:
        yield resolved
    finally:
        log_id_var.reset(token)


def shutdown_logging() -> None:
    """Flush and close the SDK. Safe to call when it is disabled."""
    global _client_instance
    if _client_instance is not None:
        try:
            _client_instance.close()
        finally:
            _client_instance = None


def _parse_level(name: str) -> int:
    return {
        "DEBUG": logging.DEBUG,
        "INFO": logging.INFO,
        "WARN": logging.WARNING,
        "WARNING": logging.WARNING,
        "ERROR": logging.ERROR,
        "FATAL": logging.CRITICAL,
        "CRITICAL": logging.CRITICAL,
    }.get(name.upper(), logging.INFO)
