"""Structured logging with a run-scoped correlation id.

Every log line carries the ``run_id`` of the pipeline execution that produced
it, so a failure can be traced across ingestion, Silver, Gold and DQ logs. The
id is stored in a ``ContextVar``; no logger needs to be passed around.
"""

from __future__ import annotations

import contextvars
import json
import logging
import os
import sys
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # avoid a config <-> logging import cycle
    from .config import Settings

_run_id: contextvars.ContextVar[str] = contextvars.ContextVar("run_id", default="-")

_TEXT_FORMAT = "%(asctime)s %(levelname)-7s [%(run_id)s] %(name)-28s %(message)s"


def new_run_id(prefix: str = "run") -> str:
    """Unique, sortable run identifier, e.g. ``run-20261208T101500Z-9f3a1c``."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}-{stamp}-{uuid.uuid4().hex[:6]}"


def current_run_id() -> str:
    return _run_id.get()


@contextmanager
def run_context(run_id: str) -> Iterator[str]:
    """Bind ``run_id`` for every log record emitted inside the block."""
    token = _run_id.set(run_id)
    try:
        yield run_id
    finally:
        _run_id.reset(token)


class _ContextFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.run_id = _run_id.get()
        return True


class _TextFormatter(logging.Formatter):
    def __init__(self) -> None:
        super().__init__(fmt=_TEXT_FORMAT, datefmt="%Y-%m-%dT%H:%M:%S%z")


class _JsonFormatter(logging.Formatter):
    """One JSON object per line - friendly to log shippers and CI artifacts."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "run_id": getattr(record, "run_id", "-"),
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        for key, value in (getattr(record, "extra_fields", None) or {}).items():
            payload[key] = value
        return json.dumps(payload, default=str)


def configure_logging(
    level: str | None = None,
    json_mode: bool | None = None,
    log_file: str | Path | None = None,
    settings: Settings | None = None,
) -> None:
    """Idempotently configure root logging for the process.

    Safe to call from scripts, notebooks and tests: handlers installed by a
    previous call are removed first, so repeated calls never duplicate lines.
    Passing ``settings`` defaults the log file to ``<logs>/pipeline_guard.log``.
    """
    if settings is not None and log_file is None:
        log_file = settings.paths.logs / "pipeline_guard.log"
    level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    if json_mode is None:
        json_mode = os.getenv("LOG_FORMAT", "text").strip().lower() == "json"

    root = logging.getLogger()
    root.setLevel(level)
    for handler in list(root.handlers):
        if getattr(handler, "_pipeline_guard", False):
            root.removeHandler(handler)
            handler.close()

    formatter: logging.Formatter = _JsonFormatter() if json_mode else _TextFormatter()
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]

    if log_file:
        path = Path(log_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(RotatingFileHandler(path, maxBytes=2_000_000, backupCount=3, encoding="utf-8"))

    for handler in handlers:
        handler.setFormatter(formatter)
        handler.addFilter(_ContextFilter())
        handler._pipeline_guard = True  # type: ignore[attr-defined]
        root.addHandler(handler)

    # Spark/Py4J are chatty at INFO and drown out pipeline logs.
    for noisy in ("py4j", "pyspark", "org.apache.spark", "org.sparkproject"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def log_kv(logger: logging.Logger, level: int, message: str, **fields: object) -> None:
    """Log a message with structured fields (rendered as JSON by the JSON formatter)."""
    logger.log(level, message, extra={"extra_fields": fields})
