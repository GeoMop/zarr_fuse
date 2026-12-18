import asyncio
import logging
from dataclasses import dataclass
from typing import Any

import holoviews as hv
import numpy as np
import pandas as pd
import panel as pn
from holoviews import streams

from dashboard import profiling
from dashboard.config import _resolve_fields_for_group_raw
from dashboard.timeseries_loader import TimeseriesLoader, configured_overview_path
from dashboard.timeseries_lod_views import PaneWindow, visible_bounds

logger = logging.getLogger(__name__)


@dataclass
class MapClickOperation:
    """Explicit single-flight state for interactive map-click loading."""

    active_generation: int | None = None

    @property
    def active(self) -> bool:
        """Whether a map read owns the click guard."""
        return self.active_generation is not None


@profiling.timed("fill_registered_site", mode="stage")
def fetch_registered_site_payload(
    client: Any,
    view_name: str | None,
    group_path: str,
    variable: str | None,
    entity_index: int,
) -> dict[str, Any] | None:
    """Fetch one registered site without touching dashboard UI state.

    This function runs in a worker thread. It may use only the supplied client
    and request arguments; callers apply any returned payload on the document
    thread.
    """
    if not variable:
        return None
    figure = client.get_timeseries_site_metadata(
        view_name,
        group_path=group_path,
        lat=0.0,
        lon=0.0,
        variable=variable,
        entity_index=int(entity_index),
    )
    if figure.get("status") == "error":
        profiling.count("fill_registered_site.error")
        return None

    times = pd.to_datetime(figure.get("times", []))
    depths = np.array(figure.get("depths", []), dtype=float)
    series = [np.array(values, dtype=float) for values in figure.get("series", [])]
    resolved_index = int(figure.get("borehole_index", entity_index))
    if not series:
        profiling.count("fill_registered_site.no_data")
        return None
    if resolved_index != entity_index:
        logger.warning(
            "[fill_ts] resolved idx=%s != registered idx=%s; filling registered row",
            resolved_index,
            entity_index,
        )
    return {
        "resolved_index": resolved_index,
        "series": series,
        "times": times,
        "depths": depths,
    }


def _resolve_tap_targets(x, y, clusters, all_meta, nearest_idx, min_dist, threshold_deg):
    """Resolve the borehole target(s) for a map tap.

    A merged cluster dot is drawn at its centroid, which can sit farther than
    ``threshold_deg`` (a fixed single-marker tolerance) from any of its members.
    When the click lands within ``max(threshold_deg, cluster_radius)`` of a
    merged cluster centroid, return all of its members; otherwise fall back to
    the nearest single marker (respecting ``threshold_deg``).

    Returns a list of marker-meta dicts (each carrying ``entity_index`` for
    cluster members, or the original ``marker_meta`` for the single fallback),
    or ``None`` when the click resolves to nothing.
    """
    if clusters:
        cl_lats = np.array([c["lat"] for c in clusters], dtype=float)
        cl_lons = np.array([c["lon"] for c in clusters], dtype=float)
        c_dist = (cl_lats - float(y)) ** 2 + (cl_lons - float(x)) ** 2
        nearest_cluster = int(np.nanargmin(c_dist))
        cluster = clusters[nearest_cluster]
        radius = float(cluster.get("radius", 0.0))
        hit_threshold = max(threshold_deg, radius)
        if float(c_dist[nearest_cluster]) <= hit_threshold ** 2:
            members = cluster.get("entity_indices") or []
            if len(members) > 1:
                return [{"entity_index": int(m)} for m in members]

    if min_dist <= threshold_deg ** 2:
        return [all_meta[nearest_idx]]
    return None


def _default_coords(map_state: dict, default_site_name: str | None):
    lats = map_state.get("lats")
    lons = map_state.get("lons")
    if lats is None or lons is None:
        lats = np.array([])
        lons = np.array([])
    if len(lats) == 0 or len(lons) == 0:
        return 0.0, 0.0, None
    if default_site_name:
        all_meta = map_state.get("marker_meta") or []
        for meta in all_meta:
            if meta.get("site_id") == default_site_name:
                idx = all_meta.index(meta)
                return float(lats[idx]), float(lons[idx]), meta
    return float(lats[0]), float(lons[0]), None


def fetch_default_site_figure(
    client: Any,
    view_name: str,
    group_path: str,
    variable: str,
    map_state: dict,
    default_site_name: str | None,
) -> dict:
    """Read the default site's data using the usual map-based selection rule."""
    lat, lon, marker = _default_coords(map_state, default_site_name)
    return client.get_timeseries_site_metadata(
        view_name, group_path=group_path, variable=variable, lat=lat, lon=lon,
        entity_index=marker.get("entity_index") if marker is not None else None,
    )


@profiling.timed("build_timeseries_views")
def build_timeseries_views(
    data,
    map_state,
    selection_state,
    render_spinner=None,
    *,
    map_click_client=None,
    map_click_state=None,
    map_click_generation=None,
    map_click_failure=None,
    initial_site: dict | None = None,
    variable_metadata: dict | None = None,
    pane_windows: list[PaneWindow] | None = None,
):
    """Build the linked time-series views and their site-selection callbacks."""
    if map_click_client is None:
        map_click_client = lambda: data.client
    if map_click_state is None:
        map_click_state = MapClickOperation()
    if map_click_generation is None:
        map_click_generation = lambda: 0

    view_config = data.client.get_view(data.view_name)
    defaults_config = view_config["defaults"]
    default_site_name = defaults_config.get("default_site")
    schema_display = view_config["schema_display"]
    schema_config = view_config["schema"]
    fields_config = _resolve_fields_for_group_raw(schema_config, data.group_path)
    time_dim = fields_config.get("time") or "time"
    visualization_config = view_config["visualization"]
    timeseries_config = visualization_config["timeseries"]

    metric_label = (
        data.display_variable
        or schema_display.get("display_variable")
        or "value"
    )
    var_meta = variable_metadata
    if var_meta is None:
        var_meta = data.client.get_variable_metadata(data.view_name, data.group_path, metric_label)
    display_unit = var_meta.get("unit") if var_meta else None
    y_axis_label = f"{metric_label} ({display_unit})" if display_unit else metric_label
    entity_label = (
        schema_display.get("entity_name")
        or fields_config.get("entity")
        or "entity"
    )
    middle_window_days = timeseries_config["middle_window_days"]
    right_window_hours = timeseries_config["right_window_hours"]

    def _apply_site_figure(fig: dict) -> int | None:
        """Apply a fetched time-series figure to the selection on the document thread."""
        if fig.get("status") == "error":
            profiling.count("fetch_timeseries.error")
            return None

        times = pd.to_datetime(fig.get("times", []))
        depths = np.array(fig.get("depths", []), dtype=float)
        series = [np.array(values, dtype=float) for values in fig.get("series", [])]
        entity_index = int(fig.get("borehole_index", 0))
        borehole_name = fig.get("borehole_name")

        site_id = borehole_name if borehole_name else f"{entity_label}_{entity_index}"
        with profiling.measure("selection.update"):
            exists = any(s["entity_index"] == entity_index for s in selection_state.sites)
            if exists:
                # In-place refresh on a variable change: preserve identity, checked
                # depths and table position.  If the new variable yields no series,
                # blank the site (empty depths) so no stale old-variable data is
                # drawn, and report it as no-data via the None return.
                if not series:
                    selection_state.update_site_data(
                        entity_index,
                        series=[],
                        times=pd.to_datetime([]),
                        depths=np.array([]),
                    )
                    profiling.count("fetch_timeseries.blank")
                    return None
                selection_state.update_site_data(
                    entity_index,
                    series=series,
                    times=times,
                    depths=depths,
                )
            else:
                selection_state.add_site(
                    entity_index=entity_index,
                    site_id=site_id,
                    depths=depths,
                    series=series,
                    times=times,
                )
        return entity_index

    if initial_site is not None:
        _apply_site_figure(initial_site)

    @profiling.timed("fetch_timeseries", mode="stage")
    def _fetch_timeseries(lat, lon, marker_meta=None) -> int | None:
        """Fetch the current variable's timeseries and register a site.

        Returns the resolved ``entity_index`` on success, or ``None`` when no
        variable is selected or the fetch failed (callers can use this to
        report per-site failures without leaving stale data behind).
        """
        if not data.display_variable:
            return None
        marker_entity_index = marker_meta.get("entity_index") if isinstance(marker_meta, dict) else None
        selected_entity_index = marker_entity_index
        fig = data.client.get_timeseries_site_metadata(
            data.view_name,
            group_path=data.group_path,
            lat=lat,
            lon=lon,
            variable=data.display_variable,
            entity_index=selected_entity_index,
        )
        return _apply_site_figure(fig)

    def clamp_range(center, span, times):
        if len(times) == 0:
            return (pd.Timestamp("1970-01-01"), pd.Timestamp("1970-01-02"))
        min_t = times.min()
        max_t = times.max()
        total_span = max_t - min_t
        if span >= total_span:
            return (min_t, max_t)
        start = center - span / 2
        end = center + span / 2
        if start < min_t:
            start = min_t
            end = min_t + span
        if end > max_t:
            end = max_t
            start = max_t - span
        return (start, end)

    mid_span = pd.Timedelta(days=middle_window_days)
    right_span = pd.Timedelta(hours=right_window_hours)

    _center_time = None
    center_stream = streams.Stream.define("Center", center=None)()
    borehole_stream = streams.Stream.define("Borehole", borehole_index=None)()

    left_tap = streams.Tap()
    mid_tap = streams.Tap()
    right_tap = streams.Tap()

    left_range_x = streams.RangeX()
    mid_range_x = streams.RangeX()
    right_range_x = streams.RangeX()

    def update_center_from_tap(event):
        if event.new is not None:
            nonlocal _center_time
            with profiling.measure("center.update", mode="operation"):
                _center_time = pd.to_datetime(event.new)
                if render_spinner is not None:
                    render_spinner.visible = True
                center_stream.event(center=_center_time)
                if render_spinner is not None:
                    try:
                        pn.state.curdoc.add_timeout_callback(
                            lambda: setattr(render_spinner, 'visible', False), 500
                        )
                    except Exception:
                        pass

    def _make_yrange_hook(ylim):
        def _hook(plot, element):
            plot.state.y_range.start = ylim[0]
            plot.state.y_range.end = ylim[1]
        return _hook

    left_tap.param.watch(update_center_from_tap, ["x"])
    mid_tap.param.watch(update_center_from_tap, ["x"])
    right_tap.param.watch(update_center_from_tap, ["x"])

    generation = map_click_generation()
    context = (data.view_name, data.group_path, data.display_variable)
    lod_path = configured_overview_path()

    def is_current() -> bool:
        return generation == map_click_generation() and context == (
            data.view_name, data.group_path, data.display_variable,
        )

    windowed = {
        name: PaneWindow(
            pn.state.curdoc, TimeseriesLoader(data.client, *context, lod_path),
            raw_only=name == "right", is_current=is_current,
        )
        for name in ("left", "mid", "right")
    }
    if pane_windows is not None:
        pane_windows.extend(windowed.values())
    view_ranges = {}

    def draw_window(view, x_range, times, center, selected):
        full = (times[0], times[-1])
        span = {"mid": mid_span, "right": right_span}.get(view)
        home = full if span is None else clamp_range(center, span, times)
        bounds = visible_bounds(x_range, full)
        key = (selection_state.version, center)
        previous_key, previous_report, visible = view_ranges.get(view, (None, None, home))
        if key != previous_key:
            visible = home
        elif bounds is not None and bounds != previous_report and (span is None or bounds[1] - bounds[0] <= span):
            visible = bounds
        view_ranges[view] = (key, bounds, visible)
        sites = {site["entity_index"]: site for site in selection_state.sites if len(site["times"])}
        result = windowed[view].request(visible, tuple(pair for pair in selected if pair[0] in sites))
        curves, extents = [], []
        marker_times = pd.date_range(*visible, periods=5)
        colors = getattr(selection_state, "_col_colors", {})
        shapes = getattr(selection_state, "_row_shapes", {})
        for (entity, depth), (index, values) in result.traces.items():
            site = sites[entity]
            depth_value = site["depths"][depth]
            site_id = site["site_id"]
            label = f"{site_id} @ {depth_value:.2f}"
            row, col = (site_id, depth_value) if selection_state.row_dim == "entity" else (depth_value, site_id)
            color = colors.get(str(col), "#000000")
            index = index.tz_localize(None)
            values = np.where(np.isfinite(values), values, np.nan)
            curves.append(hv.Curve(pd.DataFrame({time_dim: index, y_axis_label: values}),
                                   time_dim, y_axis_label, label=label).opts(color=color))
            if len(values):
                markers = np.interp(marker_times.as_unit("ns").asi8, index.as_unit("ns").asi8,
                                    values, left=np.nan, right=np.nan)
                curves.append(hv.Scatter((marker_times, markers), time_dim, y_axis_label,
                                         label=label).opts(color=color, marker=shapes.get(str(row), "circle"), size=8))
                in_view = (index >= visible[0]) & (index <= visible[1]) & np.isfinite(values)
                if in_view.any():
                    extents.extend((values[in_view].min(), values[in_view].max()))
        if not curves:
            curves.append(hv.Curve(pd.DataFrame({time_dim: pd.to_datetime([]), y_axis_label: []}),
                                   time_dim, y_axis_label))
        overlay = hv.Overlay(curves) * hv.VLine(center).opts(color="red", line_width=2)

        def keep_viewport(plot, element):
            axis = plot.state.x_range
            axis.start, axis.end = visible
            axis.bounds = full
            axis.reset_start, axis.reset_end = home
            if span is not None:
                axis.max_interval = int(span.total_seconds() * 1000)
            for axis in plot.state.axis:
                axis.major_label_text_color = "#000000"
                axis.axis_label_text_color = "#000000"
                axis.axis_line_alpha = axis.major_tick_line_alpha = axis.minor_tick_line_alpha = 0

        hooks = [keep_viewport]
        if extents:
            low, high = min(extents), max(extents)
            padding = (high - low) * 0.1 or 1.0
            hooks.append(_make_yrange_hook((low - padding, high + padding)))
        n_sites = len(sites)
        site_label = "1 site" if n_sites == 1 else f"{n_sites} sites"
        return overlay.opts(
            responsive=True, title=result.status or f"{metric_label} over Time ({site_label})",
            tools=["hover", "xwheel_zoom", "xpan", "tap", "reset"], active_tools=["xwheel_zoom", "xpan"],
            show_legend=False, framewise=True, hooks=hooks,
        )

    def create_timeseries_view(center=None, view="left", x_range=None, **_):
        nonlocal _center_time
        with profiling.measure("create_timeseries_view"):
            profiling.count("plot.redraws")
            if selection_state is None:
                empty_df = pd.DataFrame({time_dim: pd.to_datetime([]), y_axis_label: []})
                return hv.Overlay([hv.Curve(empty_df, time_dim, y_axis_label)])

            selected_combos = selection_state.get_selected_combinations()
            times = next(
                (s["times"] for s in selection_state.sites if len(s["times"]) > 0),
                None,
            )
            if times is None or len(times) == 0:
                windowed[view].request((pd.Timestamp(0), pd.Timestamp(0)), ())
                empty_df = pd.DataFrame({time_dim: pd.to_datetime([]), y_axis_label: []})
                return hv.Overlay([hv.Curve(empty_df, time_dim, y_axis_label)])

            if center is not None:
                _center_time = center
            elif _center_time is None:
                _center_time = times.min() + 0.95 * (times.max() - times.min())
            return draw_window(view, x_range, times, _center_time, selected_combos)

    def make_view(name, tap, x_stream):
        selection = streams.Params(selection_state, parameters=["version"])
        event_streams = [selection, tap, center_stream, borehole_stream, x_stream]
        windowed[name].selection_stream = selection
        event_streams.append(windowed[name].changed)
        return hv.DynamicMap(
            lambda center=None, x_range=None, **_: create_timeseries_view(center, name, x_range),
            streams=event_streams,
        )

    line_left = make_view("left", left_tap, left_range_x)
    line_mid = make_view("mid", mid_tap, mid_range_x)
    line_right = make_view("right", right_tap, right_range_x)

    def _apply_registered_site(entity_index, payload):
        """Apply one fetched payload to the registered selection row."""
        if payload is None:
            return None
        with profiling.measure("selection.update"):
            filled = selection_state.fill_site(
                entity_index,
                series=payload["series"],
                times=payload["times"],
                depths=payload["depths"],
            )
        if not filled:
            return None
        resolved_index = int(payload["resolved_index"])
        return resolved_index

    def _map_click_request_is_current(generation, view_name, group_path, variable):
        return (
            generation == map_click_generation()
            and data.view_name == view_name
            and data.group_path == group_path
            and data.display_variable == variable
        )

    def _apply_map_click_result(
        generation, entity_index, payload, view_name, group_path, variable
    ):
        if not _map_click_request_is_current(
            generation, view_name, group_path, variable
        ):
            return None
        return _apply_registered_site(entity_index, payload)

    def _finish_map_click(generation, failed, loading):
        if map_click_state.active_generation != generation:
            return
        map_click_state.active_generation = None
        if generation != map_click_generation():
            return
        if loading is not None:
            loading.visible = False
        if failed and map_click_failure is not None:
            map_click_failure(failed)

    def on_map_tap(x, y, loading=None, doc=None):
        if x is None or y is None:
            y, x, matched_meta = _default_coords(map_state, default_site_name)
            entity_index = _fetch_timeseries(lat=float(y), lon=float(x), marker_meta=matched_meta)
            if entity_index is not None:
                borehole_stream.event(borehole_index=entity_index)
            return entity_index

        if map_click_state.active:
            return None
        lats_raw = map_state.get("lats")
        lons_raw = map_state.get("lons")
        all_meta = map_state.get("marker_meta") or []
        if lats_raw is None or lons_raw is None or not len(all_meta):
            if loading is not None:
                loading.visible = False
            return None

        lats = np.array(lats_raw, dtype=float)
        lons = np.array(lons_raw, dtype=float)
        dist = (lats - float(y)) ** 2 + (lons - float(x)) ** 2
        nearest_idx = int(np.nanargmin(dist))
        if not (0 <= nearest_idx < len(all_meta)):
            if loading is not None:
                loading.visible = False
            return None

        min_dist = float(dist[nearest_idx])
        # Selection threshold (degrees). Tweak this for your map zoom level.
        threshold_deg = 0.0002
        # Merge-aware resolution: clicking a merged cluster dot selects all of
        # its members even when the cluster centroid lies farther than the
        # single-marker tolerance from the nearest member.  Falls back to the
        # plain nearest-single-borehole behavior when no cluster matches.
        clusters = getattr(data, "current_clusters", None) or []
        targets = _resolve_tap_targets(
            x, y, clusters, all_meta, nearest_idx, min_dist, threshold_deg
        )
        if targets is None:
            if loading is not None:
                loading.visible = False
            return None
        # Cluster merge is a normal interaction detail; no log by default.

        if loading is not None:
            loading.visible = True

        # Registration-first: surface every selected borehole in the plot
        # selection table immediately, then fetch/fill each site's data as it
        # arrives (plots update progressively per member).
        meta_for_eidx = {
            int(m["entity_index"]): m.get("site_id")
            for m in all_meta
            if isinstance(m, dict) and m.get("entity_index") is not None
        }
        for target in targets:
            eidx = int(target["entity_index"])
            sid = target.get("site_id")
            if not sid:
                sid = meta_for_eidx.get(eidx) or f"{entity_label}_{eidx}"
            selection_state.register_site(eidx, sid)

        generation = map_click_generation()
        view_name = data.view_name
        group_path = data.group_path
        variable = data.display_variable
        client = map_click_client()
        target_doc = doc if doc is not None else pn.state.curdoc
        _select_op = profiling.operation("borehole.select", site=entity_label, count=len(targets))
        map_click_state.active_generation = generation

        async def _load_targets():
            failed: list[int] = []
            try:
                for target in targets:
                    if generation != map_click_generation():
                        break
                    eidx = int(target["entity_index"])
                    try:
                        payload = await asyncio.to_thread(
                            fetch_registered_site_payload,
                            client,
                            view_name,
                            group_path,
                            variable,
                            eidx,
                        )
                    except Exception:  # noqa: BLE001 - report and continue
                        logger.exception("[tap] failed to fetch site idx=%s", eidx)
                        failed.append(eidx)
                        continue
                    if payload is None:
                        failed.append(eidx)
                        continue
                    if generation != map_click_generation():
                        break

                    def _apply(eid=eidx, result=payload):
                        try:
                            resolved = _apply_map_click_result(
                                generation,
                                eid,
                                result,
                                view_name,
                                group_path,
                                variable,
                            )
                        except Exception:  # noqa: BLE001 - report and continue
                            logger.exception("[tap] failed to apply site idx=%s", eid)
                            resolved = None
                        if resolved is None:
                            failed.append(eid)

                    target_doc.add_next_tick_callback(_select_op.wrap(_apply))
            finally:
                def _finish():
                    _finish_map_click(generation, failed, loading)
                    if failed and generation == map_click_generation():
                        _select_op.finish(status="error")

                target_doc.add_next_tick_callback(
                    _select_op.wrap(_finish, finish=True)
                )

        if target_doc is not None:
            asyncio.create_task(_select_op.wrap(_load_targets)())
        else:
            def _load_targets_sync():
                failed: list[int] = []
                try:
                    with profiling.measure(
                        "borehole.select", mode="operation", site=entity_label, sites=len(targets)
                    ):
                        for target in targets:
                            eidx = int(target["entity_index"])
                            payload = fetch_registered_site_payload(
                                client, view_name, group_path, variable, eidx
                            )
                            if payload is None:
                                failed.append(eidx)
                                continue
                            try:
                                resolved = _apply_map_click_result(
                                    generation,
                                    eidx,
                                    payload,
                                    view_name,
                                    group_path,
                                    variable,
                                )
                            except Exception:  # noqa: BLE001 - report and continue
                                logger.exception("[tap] failed to apply site idx=%s", eidx)
                                resolved = None
                            if resolved is None:
                                failed.append(eidx)
                finally:
                    _finish_map_click(generation, failed, loading)
                    if failed and generation == map_click_generation():
                        _select_op.finish(status="error")

            _select_op.wrap(_load_targets_sync, finish=True)()

        return int(targets[0]["entity_index"]) if targets else None

    def fetch_site_entity(entity_index):
        """Fetch the current variable's timeseries for a specific entity index.

        Bypasses map nearest-marker resolution (and its coordinate/threshold
        sensitivity) by passing ``marker_meta`` carrying the entity index, which
        ``get_timeseries_site_metadata`` uses directly.  Returns the resolved
        ``entity_index`` on success or ``None`` on failure.
        """
        return _fetch_timeseries(0.0, 0.0, {"entity_index": int(entity_index)})

    return line_left, line_mid, line_right, on_map_tap, fetch_site_entity
