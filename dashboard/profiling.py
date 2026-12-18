"""Opt-in timing and operation counters for the dashboard.

Use ``timed`` for functions and ``measure`` for individual blocks. Set
``DASHBOARD_PROFILE=1`` before importing this module. Durations are server-side
wall time. Nested stages can overlap and should not be added together.
"""

from __future__ import annotations

import functools
import inspect
import itertools
import os
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Literal, TypeVar, cast

from dashboard import perf_summary

_ENABLED = os.getenv("DASHBOARD_PROFILE", "").strip().lower() in {
    "1", "true", "yes", "on", "y", "t",
}
_op_counter = itertools.count(1)
_op_var: ContextVar[int | None] = ContextVar("dashboard_perf_op", default=None)
_session_var: ContextVar[str | None] = ContextVar("dashboard_perf_session", default=None)
_summary_var: ContextVar[_Summary | None] = ContextVar("dashboard_perf_summary", default=None)

F = TypeVar("F", bound=Callable[..., Any])
Mode = Literal["stage", "operation", "auto", "standalone"]


@dataclass
class _StageStats:
    total_s: float = 0.0
    max_s: float = 0.0
    count: int = 0


class _Summary:
    """Collect a scope's measurements, including work in its child tasks."""

    def __init__(self) -> None:
        self.stages: dict[str, _StageStats] = {}
        self.counters: dict[str, int] = {}
        self.closed = False
        self.lock = threading.Lock()

    def add_stage(self, name: str, seconds: float) -> None:
        with self.lock:
            if self.closed:
                return
            stats = self.stages.get(name)
            if stats is None:
                self.stages[name] = _StageStats(seconds, seconds, 1)
                return
            stats.total_s += seconds
            stats.max_s = max(stats.max_s, seconds)
            stats.count += 1

    def count(self, name: str, n: int) -> None:
        with self.lock:
            if not self.closed:
                self.counters[name] = self.counters.get(name, 0) + n

    def close(self) -> None:
        with self.lock:
            self.closed = True


def profiling_enabled() -> bool:
    """Whether profiling was enabled when this module was imported."""
    return _ENABLED


def _active_summary() -> _Summary | None:
    summary = _summary_var.get()
    return summary if summary is not None and not summary.closed else None


def _context_fields() -> dict[str, Any]:
    fields: dict[str, Any] = {}
    if (op_id := _op_var.get()) is not None:
        fields["op"] = op_id
    if (session_id := _session_var.get()) is not None:
        fields["session"] = session_id
    return fields


def count(name: str, n: int = 1) -> None:
    """Increment a named counter in the current operation summary."""
    if not _ENABLED or not n or (summary := _active_summary()) is None:
        return
    summary.count(name, n)


def add_stage(name: str, seconds: float) -> None:
    """Add an already measured duration in seconds to the current summary."""
    if _ENABLED and (summary := _active_summary()) is not None:
        summary.add_stage(name, seconds)


def log_event(name: str, **fields: Any) -> None:
    """Send an explicit performance event to the reporter with correlation tags."""
    if _ENABLED:
        perf_summary.log_event(name, {**_context_fields(), **fields})


def log_message(message: str) -> None:
    """Send a preformatted performance report with correlation tags."""
    if _ENABLED:
        perf_summary.log_message(message, _context_fields())


@contextmanager
def _measure_operation(name: str, fields: dict[str, Any]) -> Iterator[None]:
    summary = _Summary()
    parent_op = _op_var.get()
    session_id = fields.get("session", _session_var.get())
    with _use_context(next(_op_counter), session_id, summary):
        tags = {**fields, **_context_fields()}
        if parent_op is not None:
            tags["parent_op"] = parent_op
        start = time.perf_counter()
        status = "ok"
        try:
            yield
        except BaseException:
            status = "error"
            raise
        finally:
            elapsed = time.perf_counter() - start
            summary.close()
            perf_summary.log_summary(name, elapsed, {**tags, "status": status}, summary)


@contextmanager
def measure(name: str, *, mode: Mode = "stage", **fields: Any) -> Iterator[None]:
    """Measure a block with the requested scope.

    A stage is silent outside an operation. An operation always starts its
    own summary. Auto starts an operation only when there is no active summary.
    Standalone writes a single timing record when there is no active summary.
    Inside a summary, stage durations are aggregated by name. A summary can
    carry a ``session`` field that also tags records emitted in its scope.
    """
    if not _ENABLED:
        yield
        return

    summary = _active_summary()
    if mode == "operation" or (mode == "auto" and summary is None):
        with _measure_operation(name, fields):
            yield
        return
    if summary is None and mode == "stage":
        yield
        return

    tags = {**_context_fields(), **fields} if summary is None else {}
    start = time.perf_counter()
    status = "ok"
    try:
        yield
    except BaseException:
        status = "error"
        raise
    finally:
        elapsed = time.perf_counter() - start
        if summary is None:
            perf_summary.log_stage(name, elapsed, {**tags, "status": status})
        else:
            summary.add_stage(name, elapsed)


def timed(name: str | None = None, *, mode: Mode = "standalone") -> Callable[[F], F]:
    """Time the body of a synchronous or asynchronous function."""
    def decorator(func: F) -> F:
        stage = name or func.__qualname__

        if inspect.iscoroutinefunction(func):
            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                if not _ENABLED:
                    return await func(*args, **kwargs)
                with measure(stage, mode=mode):
                    return await func(*args, **kwargs)
            return cast(F, async_wrapper)

        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            if not _ENABLED:
                return func(*args, **kwargs)
            with measure(stage, mode=mode):
                return func(*args, **kwargs)
        return cast(F, wrapper)

    return decorator


@contextmanager
def _use_context(
    op_id: int | None, session_id: str | None, summary: _Summary | None
) -> Iterator[None]:
    op_token = _op_var.set(op_id)
    session_token = _session_var.set(session_id)
    summary_token = _summary_var.set(summary)
    try:
        yield
    finally:
        _summary_var.reset(summary_token)
        _session_var.reset(session_token)
        _op_var.reset(op_token)


def _wrap_callback(
    callback: F, op_id: int | None, session_id: str | None, *, finish: Callable[..., None] | None = None
) -> F:
    @contextmanager
    def scope() -> Iterator[None]:
        # A deferred callback carries its original tags into an unrelated caller.
        summary = _active_summary() if _op_var.get() == op_id else None
        with _use_context(op_id, session_id, summary):
            try:
                yield
            except BaseException:
                if finish is not None:
                    finish(status="error")
                raise
            else:
                if finish is not None:
                    finish(status="ok")

    if inspect.iscoroutinefunction(callback):
        @functools.wraps(callback)
        async def async_wrapped(*args: Any, **kwargs: Any) -> Any:
            with scope():
                return await callback(*args, **kwargs)
        return cast(F, async_wrapped)

    @functools.wraps(callback)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        with scope():
            return callback(*args, **kwargs)

    return cast(F, wrapped)


def bind_context(callback: F) -> F:
    """Carry the current operation and session tags into a deferred callback."""
    if not _ENABLED:
        return callback
    return _wrap_callback(callback, _op_var.get(), _session_var.get())


class Operation:
    """Wall timer for work spanning independently scheduled callbacks."""

    def __init__(self, label: str, **fields: Any) -> None:
        self.op_id = next(_op_counter)
        self._label = label
        self._fields = fields
        self._session_id = fields.get("session", _session_var.get())
        self._start = time.perf_counter() if _ENABLED else None
        self._lock = threading.Lock()

    def finish(self, *, status: str = "ok", **fields: Any) -> None:
        """Report elapsed wall time once, after the last callback completes."""
        with self._lock:
            if self._start is None:
                return
            elapsed = time.perf_counter() - self._start
            self._start = None
        tags = {**self._fields, **fields, "op": self.op_id, "status": status}
        if self._session_id is not None:
            tags["session"] = self._session_id
        perf_summary.log_stage(self._label, elapsed, tags)

    def wrap(self, callback: F, *, finish: bool = False) -> F:
        """Restore correlation tags in a callback and optionally finish there."""
        if not _ENABLED:
            return callback
        return _wrap_callback(
            callback, self.op_id, self._session_id, finish=self.finish if finish else None
        )


def operation(label: str, **fields: Any) -> Operation:
    """Start an operation spanning deferred callbacks."""
    return Operation(label, **fields)
