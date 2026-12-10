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
from dashboard.debug_log import debug
from dashboard.timeseries_loader import TimeseriesLoader, configured_lod_path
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


def _fetch_site_figure(client, view_name, group_path, *, variable, entity_index, lat, lon):
    reader = (
        client.get_timeseries_site_metadata
        if configured_lod_path(group_path, variable) is not None
        else client.get_timeseries_data
    )
    return reader(
        view_name, group_path=group_path, variable=variable, entity_index=entity_index, lat=lat, lon=lon,
    )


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
    figure = _fetch_site_figure(
        client, view_name,
        group_path=group_path,
        lat=0.0,
        lon=0.0,
        variable=variable,
        entity_index=int(entity_index),
    )
    if figure.get("status") == "error":
        reason = figure.get("reason", "Failed to load timeseries")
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


def _resolve_marker_window(x_range, xlim, times):
    """Resolve the (start, end) marker window for a timeseries view.

    The marker window is the *intersection* of the view-specific ``xlim``
    with the live ``x_range`` (the visible window reported by the ``RangeX``
    stream after pan/zoom), clamped to the data bounds.

    Intersecting instead of preferring the live range keeps the markers inside
    the window the plot shows: on the initial render the plot range is
    auto-computed from the whole series, and following it would spread the
    markers over the entire data range, leaving them outside the narrower
    month/day windows and therefore invisible.

    When the live range does not overlap ``xlim`` at all (the user panned
    outside the window) the live range is used as-is, so the markers stay
    visible where the user is looking.  Returns ``None`` when no usable
    window can be derived.
    """
    if times is None or len(times) == 0:
        return None
    live = None
    if x_range is not None and len(x_range) == 2:
        try:
            if not pd.isna(x_range[0]) and not pd.isna(x_range[1]):
                live = (pd.Timestamp(x_range[0]), pd.Timestamp(x_range[1]))
        except (TypeError, ValueError):
            live = None
    if live is None:
        if xlim is None:
            return None
        start, end = xlim[0], xlim[1]
    else:
        start, end = live
        if xlim is not None:
            overlap_start = max(start, xlim[0])
            overlap_end = min(end, xlim[1])
            if overlap_end > overlap_start:
                start, end = overlap_start, overlap_end
    min_t, max_t = times.min(), times.max()
    start = max(start, min_t)
    end = min(end, max_t)
    if not end > start:
        return None
    return (start, end)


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
    return _fetch_site_figure(
        client, view_name, group_path=group_path, variable=variable, lat=lat, lon=lon,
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
            reason = fig.get("reason", "Failed to load timeseries")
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
        fig = _fetch_site_figure(
            data.client, data.view_name,
            group_path=data.group_path,
            lat=lat,
            lon=lon,
            variable=data.display_variable,
            entity_index=selected_entity_index,
        )
        return _apply_site_figure(fig)

    def build_timeseries_overlay(view="left"):
        max_points = 5000 if view == "left" else None
        if selection_state is None:
            empty_df = pd.DataFrame({time_dim: pd.to_datetime([]), y_axis_label: []})
            return hv.Overlay([hv.Curve(empty_df, time_dim, y_axis_label)])
        selected_combos = selection_state.get_selected_combinations()
        if not selected_combos or not selection_state.sites:
            empty_df = pd.DataFrame({time_dim: pd.to_datetime([]), y_axis_label: []})
            return hv.Overlay([hv.Curve(empty_df, time_dim, y_axis_label)])

        site_lookup = {s["entity_index"]: s for s in selection_state.sites}
        cache = _left_curves if view == "left" else _full_curves
        meta_cache = _left_meta if view == "left" else _full_meta
        selected_set = set(selected_combos)

        for key in list(cache):
            entity_idx, depth_idx = key
            site = site_lookup.get(entity_idx)
            if (
                key not in selected_set
                or site is None
                or depth_idx >= len(site["series"])
                or len(site["series"][depth_idx]) == 0
            ):
                del cache[key]
                meta_cache.pop(key, None)

        times = next(
            (s["times"] for s in selection_state.sites if len(s["times"]) > 0),
            None,
        )
        if times is None or len(times) == 0:
            empty_df = pd.DataFrame({time_dim: pd.to_datetime([]), y_axis_label: []})
            return hv.Overlay([hv.Curve(empty_df, time_dim, y_axis_label)])

        n_times = len(times)
        if max_points is not None and n_times > max_points:
            step = n_times // max_points
            ds_times = times[::step]
        else:
            ds_times = times

        row_shapes = getattr(selection_state, "_row_shapes", {})
        col_colors = getattr(selection_state, "_col_colors", {})

        row_dim = selection_state.row_dim
        col_dim = selection_state.col_dim

        # Build only new / changed combos
        for entity_idx, depth_idx in selected_combos:
            key = (entity_idx, depth_idx)
            site = site_lookup.get(entity_idx)
            if (
                site is None
                or depth_idx >= len(site["series"])
                or len(site["series"][depth_idx]) == 0
            ):
                debug(
                    "[timeseries] SKIP combo entity=%s depth_idx=%s: no usable series",
                    entity_idx,
                    depth_idx,
                )
                continue
            depths_arr = np.asarray(site["depths"]).ravel()
            depth_val = depths_arr[depth_idx] if depth_idx < len(depths_arr) else depth_idx
            site_id = site["site_id"]
            label = f"{site_id} @ {depth_val:.2f}"

            row_key = site_id if row_dim == "entity" else depth_val
            col_key = depth_val if col_dim == "vertical" else site_id
            shape = row_shapes.get(str(row_key), "circle")
            color = col_colors.get(str(col_key), "#000000")
            meta = (shape, color)

            if key not in cache or meta_cache.get(key) != meta:
                series_vals = site["series"][depth_idx]
                if max_points is not None and n_times > max_points:
                    local_vals = series_vals[::step]
                else:
                    local_vals = series_vals

                # Curve (solid line)
                curve_df = pd.DataFrame({
                    time_dim: ds_times,
                    y_axis_label: local_vals,
                })
                curve = hv.Curve(curve_df, time_dim, y_axis_label, label=label).opts(
                    color=color,
                )
                cache[key] = curve
                meta_cache[key] = meta

        if not cache:
            debug("[timeseries] No curves generated — returning empty overlay")
            empty_df = pd.DataFrame({time_dim: pd.to_datetime([]), y_axis_label: []})
            return hv.Overlay([hv.Curve(empty_df, time_dim, y_axis_label)])

        debug("[timeseries] Returning overlay with %s curves", len(cache))
        return hv.Overlay(list(cache.values()))

    def build_marker_overlay(view="left", x_range=None, xlim=None):
        n_markers = 5

        selected_combos = selection_state.get_selected_combinations()

        site_lookup = {s["entity_index"]: s for s in selection_state.sites}
        times = next(
            (s["times"] for s in selection_state.sites if len(s["times"]) > 0),
            None,
        )

        window = _resolve_marker_window(x_range, xlim, times)
        if window is None:
            return hv.Overlay([])
        marker_times = pd.date_range(start=window[0], end=window[1], periods=n_markers)

        row_shapes = getattr(selection_state, "_row_shapes", {})
        col_colors = getattr(selection_state, "_col_colors", {})
        row_dim = selection_state.row_dim
        col_dim = selection_state.col_dim

        times_ns = np.array(times, dtype="datetime64[ns]").astype("int64")
        marker_times_ns = np.array(marker_times, dtype="datetime64[ns]").astype("int64")

        scatters = []
        for entity_idx, depth_idx in selected_combos:
            site = site_lookup.get(entity_idx)
            if site is None or depth_idx >= len(site["series"]):
                continue
            depths_arr = np.asarray(site["depths"]).ravel()
            depth_val = depths_arr[depth_idx] if depth_idx < len(depths_arr) else depth_idx
            site_id = site["site_id"]
            label = f"{site_id} @ {depth_val:.2f}"

            row_key = site_id if row_dim == "entity" else depth_val
            col_key = depth_val if col_dim == "vertical" else site_id
            shape = row_shapes.get(str(row_key), "circle")
            color = col_colors.get(str(col_key), "#000000")

            series_vals = site["series"][depth_idx]
            marker_y = np.interp(marker_times_ns, times_ns, series_vals)
            marker_df = pd.DataFrame({
                time_dim: marker_times,
                y_axis_label: marker_y,
            })
            scatter = hv.Scatter(marker_df, time_dim, y_axis_label, label=label).opts(
                color=color,
                marker=shape,
                size=8,
            )
            scatters.append(scatter)

        return hv.Overlay(scatters)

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

    def _make_xrange_hook(xlim, bounds=None, max_interval_ms=None):
        def _hook(plot, element):
            plot.state.x_range.start = xlim[0]
            plot.state.x_range.end = xlim[1]
            plot.state.x_range.reset_start = xlim[0]
            plot.state.x_range.reset_end = xlim[1]
            if bounds is not None:
                plot.state.x_range.bounds = bounds
            if max_interval_ms is not None:
                plot.state.x_range.max_interval = max_interval_ms
        return _hook

    left_tap.param.watch(update_center_from_tap, ["x"])
    mid_tap.param.watch(update_center_from_tap, ["x"])
    right_tap.param.watch(update_center_from_tap, ["x"])

    def _compute_ylim(times, selected_combos, xlim):
        if selection_state is None or len(times) == 0 or not selected_combos:
            return None
        mask = (times >= xlim[0]) & (times <= xlim[1])
        visible = np.where(mask)[0]
        if len(visible) == 0:
            return None
        values = []
        site_lookup = {s["entity_index"]: s for s in selection_state.sites}
        for entity_idx, depth_idx in selected_combos:
            site = site_lookup.get(entity_idx)
            if site is None or depth_idx >= len(site["series"]):
                continue
            vals = site["series"][depth_idx][visible]
            values.extend(vals[np.isfinite(vals)])
        if not values:
            return None
        ymin, ymax = float(np.min(values)), float(np.max(values))
        padding = (ymax - ymin) * 0.1 or 1.0
        return (ymin - padding, ymax + padding)

    _left_ylim_cache = None
    _left_ylim_version = None
    _mid_ylim_cache = None
    _mid_ylim_key = None
    _right_ylim_cache = None
    _right_ylim_key = None
    _overlay_cache = {}
    _overlay_version = None
    _left_curves: dict[tuple[int, int], hv.Overlay] = {}
    _left_meta: dict[tuple[int, int], tuple[str, str]] = {}
    _full_curves: dict[tuple[int, int], hv.Overlay] = {}
    _full_meta: dict[tuple[int, int], tuple[str, str]] = {}
    _left_reset_key = [None]  # (version, center) tuple per view
    _mid_reset_key = [None]
    _right_reset_key = [None]
    _marker_state = {"left": [None, None], "mid": [None, None], "right": [None, None]}
    # [last_key, last_adopted_x_range] per view: when the (version, center)
    # key changes the marker window re-anchors to xlim, and a live x_range is
    # only adopted when it differs from the stored baseline (a real pan/zoom).

    lod_path = configured_lod_path(data.group_path, data.display_variable)
    windowed = {}
    if lod_path is not None:
        generation = map_click_generation()
        context = (data.view_name, data.group_path, data.display_variable)
        for name in ("left", "mid", "right"):
            loader = TimeseriesLoader(data.client, *context, lod_path)
            windowed[name] = PaneWindow(
                pn.state.curdoc, loader, raw_only=name == "right",
                is_current=lambda: generation == map_click_generation()
                and context == (data.view_name, data.group_path, data.display_variable),
            )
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
        status = f" ? {result.status}" if result.status else ""
        return overlay.opts(
            responsive=True, title=f"{metric_label} over Time ({site_label}){status}",
            tools=["hover", "xwheel_zoom", "xpan", "tap", "reset"], active_tools=["xwheel_zoom", "xpan"],
            show_legend=False, framewise=True, hooks=hooks,
        )

    def create_timeseries_view(center=None, view="left", x_range=None, **_):
        nonlocal _center_time
        nonlocal _left_ylim_cache, _left_ylim_version
        nonlocal _mid_ylim_cache, _mid_ylim_key
        nonlocal _right_ylim_cache, _right_ylim_key
        nonlocal _overlay_cache, _overlay_version
        nonlocal _marker_state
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
                if view in windowed:
                    windowed[view].request((pd.Timestamp(0), pd.Timestamp(0)), ())
                empty_df = pd.DataFrame({time_dim: pd.to_datetime([]), y_axis_label: []})
                return hv.Overlay([hv.Curve(empty_df, time_dim, y_axis_label)])

            if center is not None:
                _center_time = center
            elif _center_time is None:
                _center_time = times.min() + 0.95 * (times.max() - times.min())
            center_time = _center_time
            if view in windowed:
                return draw_window(view, x_range, times, center_time, selected_combos)

            if view == "left":
                xlim = (times.min(), times.max())
                if _left_ylim_version != selection_state.version:
                    _left_ylim_cache = _compute_ylim(times, selected_combos, xlim)
                    _left_ylim_version = selection_state.version
                ylim = _left_ylim_cache
            elif view == "mid":
                xlim = clamp_range(center_time, mid_span, times)
                _mid_key = (selection_state.version, center_time)
                if _mid_key != _mid_ylim_key:
                    _mid_ylim_cache = _compute_ylim(times, selected_combos, xlim)
                    _mid_ylim_key = _mid_key
                ylim = _mid_ylim_cache
            else:
                xlim = clamp_range(center_time, right_span, times)
                _right_key = (selection_state.version, center_time)
                if _right_key != _right_ylim_key:
                    _right_ylim_cache = _compute_ylim(times, selected_combos, xlim)
                    _right_ylim_key = _right_key
                ylim = _right_ylim_cache

            if _overlay_version != selection_state.version:
                with profiling.measure("ts.overlay"):
                    _overlay_cache["left"] = build_timeseries_overlay(view="left")
                    _overlay_cache["full"] = build_timeseries_overlay(view="full")
                _overlay_version = selection_state.version
            overlay = _overlay_cache["left"] if view == "left" else _overlay_cache["full"]
            marker_window = None
            _marker_key = (selection_state.version, center)
            _marker_adapt = _marker_state[view]
            if _marker_adapt[0] != _marker_key:
                _marker_adapt[0] = _marker_key
                _marker_adapt[1] = x_range
            elif x_range is not None and x_range != _marker_adapt[1]:
                _marker_adapt[1] = x_range
                marker_window = x_range
            with profiling.measure("ts.markers"):
                overlay = overlay * build_marker_overlay(view=view, x_range=marker_window, xlim=xlim)
            overlay = overlay * hv.VLine(center_time).opts(color="red", line_width=2)
            debug(
                "[ylim] view=%s xlim=(%s, %s) ylim=%s",
                view,
                xlim[0],
                xlim[1],
                ylim,
            )
            if ylim is None:
                full_xlim = (times.min(), times.max())
                ylim = _compute_ylim(times, selected_combos, full_xlim)
                debug("[ylim] fallback to full range: %s", ylim)
            full_bounds = (times.min(), times.max())
            max_interval_ms = None
            if view == "mid":
                max_interval_ms = int(mid_span.total_seconds() * 1000)
            elif view == "right":
                max_interval_ms = int(right_span.total_seconds() * 1000)
            hooks = []
            _view_reset = {"left": _left_reset_key, "mid": _mid_reset_key, "right": _right_reset_key}[view]
            current_key = (selection_state.version, center)
            if x_range is None or _view_reset[0] != current_key:
                hooks.append(_make_xrange_hook(xlim, bounds=full_bounds, max_interval_ms=max_interval_ms))
                if ylim:
                    hooks.append(_make_yrange_hook(ylim))
                _view_reset[0] = current_key

            def _apply_axis_theme(plot, element):
                p = plot.state
                p.axis.major_label_text_color = "#000000"
                p.axis.axis_label_text_color = "#000000"
                p.axis.axis_line_alpha = 0
                p.axis.major_tick_line_alpha = 0
                p.axis.minor_tick_line_alpha = 0
            hooks.append(_apply_axis_theme)

            n_sites = len(selection_state.sites)
            site_label = "1 site" if n_sites == 1 else f"{n_sites} sites"
        return overlay.opts(
            responsive=True,
            title=f"{metric_label} over Time ({site_label})",
            tools=["hover", "xwheel_zoom", "xpan", "tap", "reset"],
            active_tools=["xwheel_zoom", "xpan"],
            show_legend=False,
            framewise=True,
            hooks=hooks,
        )

    def make_view(name, tap, x_stream):
        selection = streams.Params(selection_state, parameters=["version"])
        event_streams = [selection, tap, center_stream, borehole_stream, x_stream]
        if name in windowed:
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
        ``get_timeseries_data`` uses directly.  Returns the resolved
        ``entity_index`` on success or ``None`` on failure.
        """
        return _fetch_timeseries(0.0, 0.0, {"entity_index": int(entity_index)})

    return line_left, line_mid, line_right, on_map_tap, fetch_site_entity
