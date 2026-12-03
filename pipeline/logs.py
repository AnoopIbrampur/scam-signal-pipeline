"""Structured logging: every pipeline log line is one JSON object carrying the load run id.

    {"timestamp": "...", "level": "warning", "logger": "pipeline.tasks",
     "event": "records quarantined", "load_run_id": "20261203T0600Z-6a06a9c0",
     "logical_hour": "2026-12-03T06:00:00+00:00", "quarantined": 12, "total": 1741}

Why JSON: logs become queryable ("all lines for run X", "every quarantine over 1%") in any
log store (Loki, CloudWatch, Datadog) without regexes. Why the run id: it's the key that joins
a log line to the ops.load_runs row, the S3 manifest and the Airflow task.

How it gets onto every line: `run_context()` stores the id in a context variable, and the
loggers from `get_logger()` add it (plus any keyword fields) as `extra`. In Airflow, task logs
are already JSON (Airflow 3 uses structlog) and include these extras; on the command line,
`configure()` installs a small JSON formatter so the output looks the same.
"""

from __future__ import annotations

import contextvars
import json
import logging
from collections.abc import Iterator, MutableMapping
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

_run_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("load_run_id", default=None)
_hour: contextvars.ContextVar[str | None] = contextvars.ContextVar("logical_hour", default=None)

# Attributes every LogRecord has; anything else on a record came from `extra`.
_STANDARD = set(vars(logging.LogRecord("", 0, "", 0, "", None, None))) | {"message", "asctime"}


@contextmanager
def run_context(load_run_id: str, logical_hour: datetime) -> Iterator[None]:
    """Everything logged inside this block carries the run id and hour."""
    a = _run_id.set(load_run_id)
    b = _hour.set(logical_hour.isoformat())
    try:
        yield
    finally:
        _run_id.reset(a)
        _hour.reset(b)


def set_run_context(load_run_id: str, logical_hour: datetime) -> None:
    """For a whole process (one Airflow task = one process): set and never reset."""
    _run_id.set(load_run_id)
    _hour.set(logical_hour.isoformat())


class RunLogger(logging.LoggerAdapter):
    """log.info("merged", inserted=5) -> the line has fields inserted=5, load_run_id=..."""

    def process(self, msg: Any, kwargs: MutableMapping[str, Any]) -> tuple[Any, Any]:
        std = {k: kwargs.pop(k) for k in ("exc_info", "stack_info", "stacklevel") if k in kwargs}
        extra = dict(kwargs.pop("extra", None) or {})
        extra.update(kwargs)  # remaining keyword arguments are structured fields
        kwargs.clear()
        if _run_id.get():
            extra.setdefault("load_run_id", _run_id.get())
            extra.setdefault("logical_hour", _hour.get())
        return msg, {**std, "extra": extra}


def get_logger(name: str) -> RunLogger:
    return RunLogger(logging.getLogger(name), {})


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname.lower(),
            "logger": record.name,
            "event": record.getMessage(),
        }
        out.update({k: v for k, v in vars(record).items() if k not in _STANDARD})
        if record.exc_info:
            out["exception"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


def configure(level: int = logging.INFO) -> None:
    """Command-line use: JSON lines on stderr. (Airflow configures its own handlers.)"""
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
