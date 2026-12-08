"""Format and emit performance records through the dashboard performance logger."""

from __future__ import annotations

import json
import logging
import threading
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from dashboard.profiling import _Summary

logger = logging.getLogger("dashboard.performance")
_HANDLER_NAME = "dashboard.performance.console"
_handler_lock = threading.Lock()
_handler_ready = False
_MAX_STAGE_LINES = 16
_MAX_COUNTERS = 12


def _ensure_handler() -> None:
    global _handler_ready
    if _handler_ready:
        return
    with _handler_lock:
        if _handler_ready:
            return
        if not any(handler.name == _HANDLER_NAME for handler in logger.handlers):
            handler = logging.StreamHandler()
            handler.set_name(_HANDLER_NAME)
            handler.setFormatter(logging.Formatter("[perf] %(message)s"))
            logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
        _handler_ready = True


def _format_value(value: Any) -> str:
    if isinstance(value, str):
        if value and all(c.isalnum() or c in "._-/:+" for c in value):
            return value
        return json.dumps(value, ensure_ascii=False)
    return str(value).replace("\n", "\\n").replace("\r", "\\r")


def _suffix(fields: dict[str, Any]) -> str:
    return "".join(f" {key}={_format_value(value)}" for key, value in fields.items())


def log_stage(name: str, duration_s: float, fields: dict[str, Any]) -> None:
    """Write a standalone timing record."""
    _ensure_handler()
    logger.info("stage=%s duration_ms=%.3f%s", name, duration_s * 1000, _suffix(fields))


def log_event(name: str, fields: dict[str, Any]) -> None:
    """Write a named performance event."""
    _ensure_handler()
    logger.info("event=%s%s", name, _suffix(fields))


def log_message(message: str, fields: dict[str, Any]) -> None:
    """Write an existing performance report with its correlation fields."""
    _ensure_handler()
    logger.info("%s%s", message, _suffix(fields))


def log_summary(name: str, elapsed: float, fields: dict[str, Any], summary: _Summary) -> None:
    """Write the total and the highest-cost stages and counters of a closed operation."""
    log_event("op.summary", {"operation": name, "total_ms": round(elapsed * 1000, 1), **fields})
    tags = {key: fields[key] for key in ("op", "session") if key in fields}
    ranked = sorted(summary.stages, key=lambda stage: summary.stages[stage].total_s, reverse=True)
    for stage in ranked[:_MAX_STAGE_LINES]:
        stats = summary.stages[stage]
        log_event(
            "op.stage",
            {
                **tags,
                "stage": stage,
                "count": stats.count,
                "total_ms": round(stats.total_s * 1000, 1),
                "max_ms": round(stats.max_s * 1000, 1),
            },
        )
    if summary.counters:
        ranked = sorted(summary.counters, key=summary.counters.__getitem__, reverse=True)
        counters = {name: summary.counters[name] for name in ranked[:_MAX_COUNTERS]}
        log_event("op.counters", {**counters, **tags})
