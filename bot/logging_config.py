"""Structured logging configuration for Railway and local environments."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any


class JsonLogFormatter(logging.Formatter):
    """Formats log records as single-line JSON for Railway / log aggregators."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        # Include any extra structured fields attached via `extra={"ctx": {...}}`
        ctx = getattr(record, "ctx", None)
        if isinstance(ctx, dict):
            payload.update(ctx)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


class ConsoleLogFormatter(logging.Formatter):
    """Clean human-readable log format for local development."""

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        base = f"{ts} | {record.levelname:<7} | {record.name:<22} | {record.getMessage()}"
        ctx = getattr(record, "ctx", None)
        if isinstance(ctx, dict) and ctx:
            extras = " ".join(f"{k}={v}" for k, v in ctx.items())
            base = f"{base} [{extras}]"
        if record.exc_info:
            base = f"{base}\n{self.formatException(record.exc_info)}"
        return base


def setup_logging(level: str = "INFO", log_format: str = "json") -> None:
    """Configure root logger and suppress noisy third-party debug logs."""
    root = logging.getLogger()
    root.handlers.clear()

    numeric_level = getattr(logging, level.upper(), logging.INFO)
    root.setLevel(numeric_level)

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(numeric_level)
    if log_format.lower() == "json":
        handler.setFormatter(JsonLogFormatter())
    else:
        handler.setFormatter(ConsoleLogFormatter())

    root.addHandler(handler)

    # Keep noisy HTTP/Telegram/WebSocket libraries at WARNING unless debugging
    for noisy in ("httpx", "httpcore", "websockets", "aiohttp.access", "telegram.ext"):
        logging.getLogger(noisy).setLevel(
            logging.INFO if numeric_level <= logging.DEBUG else logging.WARNING
        )
