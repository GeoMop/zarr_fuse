"""Tests for the dashboard performance profiling utility.

The enabled flag is fixed at import time by ``DASHBOARD_PROFILE``, so these
tests flip ``profiling._ENABLED`` directly and attach a capturing handler to
the ``dashboard.performance`` logger to assert on records without depending on
console output.

Run: python -m pytest dashboard/test/test_profiling.py -v
"""

from __future__ import annotations

import asyncio
import logging
import re
import threading
from pathlib import Path

import pytest

from dashboard import perf_summary, profiling


@pytest.fixture
def perf_log(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Force profiling on and capture every ``dashboard.performance`` record."""
    monkeypatch.setattr(profiling, "_ENABLED", True)
    captured: list[str] = []

    class _CapturingHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            captured.append(record.getMessage())

    handler = _CapturingHandler()
    handler.setLevel(logging.DEBUG)
    perf_summary.logger.addHandler(handler)
    yield captured
    perf_summary.logger.removeHandler(handler)


def _line_for(lines: list[str], stage: str) -> str:
    matches = [line for line in lines if f"stage={stage} " in line]
    assert matches, f"no record for stage {stage!r} in {lines}"
    return matches[0]


def test_disabled_noop(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(profiling, "_ENABLED", False)
    assert not profiling.profiling_enabled()
    with profiling.measure("silent", mode="standalone"):
        pass
    profiling.log_event("silent.event")
    profiling.log_message("counters report")


def test_timed_sync_reports_ok(perf_log: list[str]) -> None:
    @profiling.timed("get_map_data")
    def _fast() -> int:
        return 7

    assert _fast() == 7

    line = _line_for(perf_log, "get_map_data")
    assert re.search(r"stage=get_map_data duration_ms=\d+\.\d+ status=ok", line), line


def test_timed_sync_status_error(perf_log: list[str]) -> None:
    @profiling.timed("fetch_fail")
    def _boom() -> None:
        raise RuntimeError("nope")

    with pytest.raises(RuntimeError):
        _boom()

    line = _line_for(perf_log, "fetch_fail")
    assert re.search(r"stage=fetch_fail duration_ms=\d+\.\d+ status=error", line), line


def test_timed_async_awaits_until_completion(perf_log: list[str]) -> None:
    @profiling.timed("demo")
    async def _slow() -> int:
        await asyncio.sleep(0.05)
        return 42

    assert asyncio.run(_slow()) == 42

    line = _line_for(perf_log, "demo")
    match = re.search(r"stage=demo duration_ms=(\d+\.\d+) status=ok", line)
    assert match, line
    assert float(match.group(1)) >= 40.0


def test_timed_async_status_error(perf_log: list[str]) -> None:
    @profiling.timed("async_fail")
    async def _boom() -> None:
        raise ValueError("bad")

    with pytest.raises(ValueError):
        asyncio.run(_boom())

    line = _line_for(perf_log, "async_fail")
    assert re.search(r"stage=async_fail duration_ms=\d+\.\d+ status=error", line), line


def test_operation_tags_nested_stages(perf_log: list[str]) -> None:
    with profiling.measure("borehole.add", mode="operation", site="L5-42L"):
        profiling.add_stage("data.get_timeseries", 0.001)
        profiling.log_event("selection.fill_site")
        with profiling.measure("inner", mode="operation", detail="nested"):
            profiling.add_stage("data.read_zarr", 0.0005)

    outer_close = next(line for line in perf_log if "operation=borehole.add " in line)
    outer_id = re.search(r"\bop=\d+", outer_close)
    assert outer_id is not None
    assert outer_id.group() in _line_for(perf_log, "data.get_timeseries")
    fill = next(line for line in perf_log if line.startswith("event=selection.fill_site"))
    assert outer_id.group() in fill

    inner_close = next(line for line in perf_log if "operation=inner " in line)
    inner_id = re.search(r"\bop=\d+", inner_close)
    assert inner_id is not None and inner_id.group() != outer_id.group()
    assert inner_id.group() in _line_for(perf_log, "data.read_zarr")

    with profiling.measure("outside", mode="standalone"):
        pass
    assert re.search(r"\bop=\d+", _line_for(perf_log, "outside")) is None


def test_operation_status_error(perf_log: list[str]) -> None:
    with pytest.raises(KeyError), profiling.measure("borehole.add", mode="operation", site="X"):
        raise KeyError("x")

    close = next(line for line in perf_log if "operation=borehole.add " in line)
    assert "status=error" in close


def test_operation_wrap_and_finish_separately(perf_log: list[str]) -> None:
    """A deferred callback can carry tags without stopping the operation."""
    op = profiling.operation("data.reload", view="v1")

    @op.wrap
    def reload() -> None:
        with profiling.measure("reload.cache.clear", mode="standalone"):
            pass

    reload()
    assert not any("stage=data.reload " in line for line in perf_log)
    op.finish(view="v1", group="/")

    tagged = _line_for(perf_log, "reload.cache.clear")
    assert f"op={op.op_id}" in tagged, tagged
    close = _line_for(perf_log, "data.reload")
    assert f"op={op.op_id}" in close and "view=v1" in close, close


def test_operation_wrap_finish_in_callback(perf_log: list[str]) -> None:
    op = profiling.operation("borehole.select", site="L5-42L", session="s-9")
    wrapped = op.wrap(_deferred_callback, finish=True)

    wrapped()

    close = _line_for(perf_log, "borehole.select")
    assert f"op={op.op_id}" in close, close
    assert "site=L5-42L" in close, close
    assert "session=s-9" in close, close


def _deferred_callback() -> int:
    return 1


def test_operation_wrap_survives_exception(perf_log: list[str]) -> None:
    op = profiling.operation("fetch_fail", site="X")

    def _boom() -> None:
        raise RuntimeError("nope")

    wrapped = op.wrap(_boom, finish=True)
    with pytest.raises(RuntimeError):
        wrapped()

    close = _line_for(perf_log, "fetch_fail")
    assert "status=error" in close, close


def test_session_tags_scope(perf_log: list[str]) -> None:
    """An operation's session tags decorate its records and reset on exit."""
    with profiling.measure("build", mode="operation", session="s-7"):
        profiling.log_event("build.event")
    tagged = next(line for line in perf_log if line.startswith("event=build.event "))

    with profiling.measure("later", mode="standalone"):
        pass
    later = _line_for(perf_log, "later")

    assert "session=s-7" in tagged, tagged
    assert re.search(r"session=s-\d+", later) is None, later


@pytest.mark.parametrize("deferred_operation", [False, True])
def test_bound_callback_does_not_record_into_unrelated_summary(
    perf_log: list[str], deferred_operation: bool
) -> None:
    """A callback carrying other operation tags cannot add stages to its caller's summary."""
    @profiling.timed("callback.stage")
    def callback() -> None:
        profiling.count("callback_counter")

    if deferred_operation:
        bound = profiling.operation("source", session="source").wrap(callback)
    else:
        with profiling.measure("source", mode="operation", session="source"):
            bound = profiling.bind_context(callback)

    with profiling.measure("receiver", mode="operation"):
        bound()

    line = _line_for(perf_log, "callback.stage")
    assert line.startswith("stage=callback.stage ") and "session=source" in line
    assert not any("callback_counter" in line for line in perf_log)


def test_operation_tracked_across_await(perf_log: list[str]) -> None:
    async def _work() -> None:
        with profiling.measure("async.op", mode="operation", site="S1"):
            await asyncio.sleep(0.01)
            profiling.add_stage("data.fetch", 0.001)

    asyncio.run(_work())

    op = _line_for(perf_log, "data.fetch")
    match = re.search(r"op=(\d+)", op)
    assert match, op
    closed = next(line for line in perf_log if "operation=async.op " in line)
    assert f"op={match.group(1)}" in closed, closed


def test_ensure_handler_attaches_once_concurrently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(profiling, "_ENABLED", True)
    monkeypatch.setattr(perf_summary, "_handler_ready", False)
    monkeypatch.setattr(
        perf_summary.logger, "handlers",
        [h for h in perf_summary.logger.handlers if not isinstance(h, logging.StreamHandler)],
    )

    barrier = threading.Barrier(16)

    def _emit() -> None:
        barrier.wait()
        profiling.log_event("thread")

    threads = [threading.Thread(target=_emit) for _ in range(16)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    handlers = [
        h for h in perf_summary.logger.handlers if isinstance(h, logging.StreamHandler)
    ]
    assert len(handlers) == 1


# --------------------------------------------------------------------------- #
# per-operation aggregation (dashboard.perf_summary)
# --------------------------------------------------------------------------- #


def _summary_lines(lines: list[str], event: str) -> list[str]:
    return [line for line in lines if line.startswith(f"event={event} ")]


@pytest.mark.parametrize(
    ("method", "args", "cache", "key", "counter"),
    [
        ("get_map_data", (), "_map_data_cache", "demo:/:temp:0:0", "map.cache_hit"),
        (
            "get_timeseries_data", (50.0, 14.0), "_timeseries_cache",
            "demo:/:temp:50.00000000:14.00000000:None", "timeseries.cache_hit",
        ),
    ],
)
def test_data_fetch_summary(
    perf_log: list[str], method: str, args: tuple[float, ...],
    cache: str, key: str, counter: str,
) -> None:
    """Standalone data fetches emit a summary and nested fetches reuse their caller's."""
    from dashboard.data import LocalClient

    client = LocalClient(Path("views.yaml"))
    cached = {"status": "success"}
    getattr(client, cache)[key] = cached
    fetch = getattr(client, method)

    assert fetch("demo", "/", *args, variable="temp") is cached
    headers = _summary_lines(perf_log, "op.summary")
    assert len(headers) == 1 and f"operation={method} " in headers[0]
    counters = _summary_lines(perf_log, "op.counters")
    assert len(counters) == 1 and f"{counter}=1" in counters[0]
    assert _summary_lines(perf_log, "op.stage") == []

    perf_log.clear()
    with profiling.measure("caller", mode="operation"):
        assert fetch("demo", "/", *args, variable="temp") is cached
    headers = _summary_lines(perf_log, "op.summary")
    assert len(headers) == 1 and "operation=caller " in headers[0]
    assert f" stage={method} " in _summary_lines(perf_log, "op.stage")[0]
    assert f"{counter}=1" in _summary_lines(perf_log, "op.counters")[0]


def test_orientation_summary_includes_table_rebuild(perf_log: list[str]) -> None:
    """Changing the row selector attributes the rebuild to selection.orientation."""
    from dashboard.plot_selection import SelectionState, build_plot_selection_panel

    state = SelectionState()
    state.add_site(0, "BH-1", [0.0], [[1]], ["2020-01-01"])
    panel, state = build_plot_selection_panel(state=state)
    control_bar, _table = panel
    row_select, _col_select, _var_selector = control_bar
    version = state.version
    perf_log.clear()

    row_select.value = "vertical"

    assert state.version == version + 1
    headers = _summary_lines(perf_log, "op.summary")
    assert len(headers) == 1 and "operation=selection.orientation " in headers[0]
    assert any(" stage=table.rebuild " in line for line in _summary_lines(perf_log, "op.stage"))


def test_summary_aggregates_stage_and_counters(perf_log: list[str]) -> None:
    with profiling.measure("variable.switch", mode="operation", variable="temp"):
        for _ in range(3):
            with profiling.measure("ts.read"):
                pass
        profiling.count("cache_hit", 2)
        profiling.count("cache_hit")

    headers = _summary_lines(perf_log, "op.summary")
    assert len(headers) == 1
    assert "operation=variable.switch" in headers[0]
    assert "variable=temp" in headers[0]
    assert "total_ms=" in headers[0]

    stages = [line for line in _summary_lines(perf_log, "op.stage") if " stage=ts.read " in line]
    assert len(stages) == 1, stages
    assert "count=3" in stages[0] and "total_ms=" in stages[0] and "max_ms=" in stages[0]

    counters = _summary_lines(perf_log, "op.counters")
    assert len(counters) == 1 and "cache_hit=3" in counters[0]


def test_summary_bounds_stage_lines(perf_log: list[str]) -> None:
    with profiling.measure("busy", mode="operation"):
        for index in range(20):
            with profiling.measure(f"s{index}"):
                pass

    assert len(_summary_lines(perf_log, "op.stage")) == perf_summary._MAX_STAGE_LINES


def test_independent_tasks_keep_their_own_counters(perf_log: list[str]) -> None:
    """Overlapping asyncio operations attribute counters to their own summaries."""

    async def run() -> None:
        first_started = asyncio.Event()
        second_started = asyncio.Event()
        first_finished = asyncio.Event()

        async def first() -> None:
            with profiling.measure("first", mode="operation"):
                first_started.set()
                await second_started.wait()
                profiling.count("first_counter")
            first_finished.set()

        async def second() -> None:
            await first_started.wait()
            with profiling.measure("second", mode="operation"):
                second_started.set()
                await first_finished.wait()
                profiling.count("second_counter")

        await asyncio.gather(first(), second())

    asyncio.run(run())

    events = [line for line in perf_log if line.startswith(("event=op.summary ", "event=op.counters "))]
    first, first_counters, second, second_counters = events
    assert "operation=first " in first
    assert "first_counter=1" in first_counters and "second_counter" not in first_counters
    assert "operation=second " in second
    assert "second_counter=1" in second_counters and "first_counter" not in second_counters


def test_fill_site_measures_synchronous_watchers(perf_log: list[str]) -> None:
    """The two notification stages include work performed inside the Param watchers."""
    import time

    from dashboard.plot_selection import SelectionState

    state = SelectionState()
    state.register_site(1, "BH-1")

    def watch(_event: object) -> None:
        time.sleep(0.02)

    state.param.watch(watch, ["layout_version", "version"])
    with profiling.measure("borehole.select", mode="operation"):
        assert state.fill_site(1, [[1]], ["2020-01-01"], [0.0])

    for stage in ("fill_site.layout_notify", "fill_site.version_notify"):
        line = _line_for(perf_log, stage)
        match = re.search(r"total_ms=(\d+\.\d+)", line)
        assert match and float(match.group(1)) >= 15.0, line


def test_decorated_function_is_a_stage_inside_an_operation(perf_log: list[str]) -> None:
    """The decorator contributes a nested stage without an individual log line."""
    @profiling.timed("work")
    def work() -> None:
        pass

    with profiling.measure("outer", mode="operation"):
        work()

    line = _line_for(perf_log, "work")
    assert line.startswith("event=op.stage ")
    assert "count=1" in line


def test_nested_summaries_emit_separately(perf_log: list[str]) -> None:
    with profiling.measure("outer", mode="operation"):
        profiling.add_stage("a", 0.001)
        with profiling.measure("inner", mode="operation"):
            profiling.add_stage("b", 0.001)
        profiling.add_stage("c", 0.001)

    headers = _summary_lines(perf_log, "op.summary")
    names = [line for line in headers if "operation=outer" in line or "operation=inner" in line]
    assert {line.split("operation=")[1].split(" ")[0] for line in names} == {"outer", "inner"}


def test_probes_outside_operation_are_silent(perf_log: list[str]) -> None:
    with profiling.measure("x"):
        pass
    profiling.add_stage("y", 0.1)
    profiling.count("z")

    assert perf_log == []


def test_summary_disabled_is_noop(perf_log: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(profiling, "_ENABLED", False)
    with profiling.measure("op", mode="operation"):
        with profiling.measure("x"):
            pass
        profiling.count("c")

    assert perf_log == []
