import logging
dflt_logger = logging.getLogger(__name__)
from typing import Tuple, List, Dict
import numpy as np
import xarray as xr
import attrs
import warnings

from . import units
from .zarr_schema import Coord
from .tools import adjust_grid


@attrs.define(frozen=True)
class PartialOverlapError(ValueError):
    coord_name: str
    idx_split: int
    coord_len: int

    def __str__(self) -> str:
        # Build your message from the fields
        return (f"The updating coord {self.coord_name} has"
                f"overlap size [{self.idx_split}] < existing coord length [{self.coord_len}].")


@attrs.define(frozen=True)
class InterpolationFallbackWarning(UserWarning):
    coord_names: Tuple[str, ...]

    def __str__(self) -> str:
        return (
            f"Falling back from linear interpolation to nearest/P0 interpolation "
            f"for coordinates {self.coord_names}."
        )


def round_coord_to_step_unit(values: np.ndarray, schema: Coord) -> np.ndarray:
    """Round datetime coordinates down to the unit configured for coordinate steps."""
    if not isinstance(schema.unit, units.DateTimeUnit):
        return values

    tick = units.PINT_UNIT_TO_DATETIME_TICK[str(schema.step_limits.unit)]
    rounded = values.astype(f"datetime64[{tick}]")
    return rounded.astype(values.dtype)


def normalize_update_coords(
        ds_update: xr.Dataset,
        schema: Dict[str, Coord],
) -> xr.Dataset:
    """Round datetime update coordinates and discard duplicate rounded labels."""
    normalized = ds_update
    for dim, coord_schema in schema.items():
        values = normalized[dim].values
        coord_attrs = normalized[dim].attrs.copy()
        rounded = round_coord_to_step_unit(values, coord_schema)
        _, first_indices = np.unique(rounded, return_index=True)
        first_indices = np.sort(first_indices)
        normalized = normalized.assign_coords({dim: rounded})
        if len(first_indices) < len(rounded):
            dependent_names = [
                name
                for name, data_array in normalized.data_vars.items()
                if dim in data_array.dims
            ]
            if dependent_names:
                dependent = normalized[dependent_names].groupby(dim).first(skipna=True)
                static = normalized.drop_vars(dependent_names)
                if dim in static.coords:
                    static = static.drop_vars(dim)
                dataset_attrs = normalized.attrs.copy()
                normalized = xr.merge(
                    [dependent, static],
                    compat="override",
                    join="outer",
                )
                normalized.attrs = dataset_attrs
            else:
                normalized = normalized.isel({dim: first_indices})
            normalized = normalized.sel({dim: rounded[first_indices]})
        normalized[dim].attrs = coord_attrs
    return normalized


def check_sorted_coord_values(
        values: np.ndarray,
        coord_name: str,
        log: logging.Logger | None,
        *,
        context: str = "Coordinate values",
) -> bool:
    """Log and report whether coordinate values are strictly sorted."""
    if len(values) <= 1:
        return True

    bad_mask = values[:-1] >= values[1:]
    if np.all(~bad_mask):
        return True

    bad_idx = int(np.flatnonzero(bad_mask)[0])
    if log is None:
        log = dflt_logger
    log.error(
        f"{context} for {coord_name} are not sorted at positions "
        f"{bad_idx} and {bad_idx + 1}: {values[bad_idx]!r} >= "
        f"{values[bad_idx + 1]!r}; got {values}"
    )
    return False


def _step_range(schema: Coord) -> np.ndarray:
    """Minimal and maximal step of the coordinate values given by its step_limits, in the coordinate units."""
    return schema.unit.delta_array(
        np.array([schema.step_limits.start, schema.step_limits.end]),
        from_unit=schema.step_limits.unit,
        dtype=schema.dtype,
    )


def _bridged_gaps(source: np.ndarray, target: np.ndarray, max_step) -> np.ndarray:
    """Mask of target values that lie inside a gap of the sorted source values longer than max_step."""
    pos = np.searchsorted(source, target)
    left = source[np.clip(pos - 1, 0, len(source) - 1)]
    right = source[np.clip(pos, 0, len(source) - 1)]
    return (right != target) & (right - left > max_step)


def sort_by_coord(new_values:np.ndarray, old_values:np.ndarray,
                  schema: Coord, log:logging.Logger)\
    -> Tuple[np.ndarray, int]:
    """
    Return (idx_sort, idx_split)
    idx_sort : is the sorting index array for `new_values`
    ids_split: is the splitting index such that
      new_sorted[:idx_split][-1] is minimum value from new_value greater or equal to max of old_values.

    For `sorted==True` the new_values are sorted in ascending order according to their values.
    For `sorted==False` the `new_values` in `old_values` comes first in their order in the `old_values`
     then other values from `new_values` are appended.
    """

    # Uniqueness should be tested when coordinate is formed in _coord_variable.
    # Both pivot_nd and dataset_from_np use that function to form coordinates.
    # We assert here just for code consistency.
    assert np.unique(new_values).size == new_values.size, f"Code consistency error. New coordinates must be unique, got {new_values}"
    new_values = schema.decode(new_values).magnitude
    old_values = schema.decode(old_values).magnitude

    sorted = schema.sorted
    if sorted:
        idx_sort = np.argsort(new_values)
        new_sorted = new_values[idx_sort]
        if len(old_values) > 0:
            check_sorted_coord_values(
                old_values,
                schema.name,
                log,
                context="Existing coordinate values",
            )
            max_old = old_values[-1]
            idx_split = np.searchsorted(new_sorted, max_old, side='right')
        else:
            idx_split = 0
    else:
        pos_in_old = {v: i for i, v in enumerate(old_values)}
        keys = np.array([
            pos_in_old.get(v, len(old_values) + i)
            for i, v in enumerate(new_values)
        ])
        idx_sort = np.argsort(keys)
        idx_split = np.sum(np.array(keys) < len(old_values))

    return (idx_sort, idx_split)


def interpolate_coord(new_values:np.ndarray, old_values:np.ndarray,
                      idx_sorter:np.ndarray,
                      schema: Coord, log:logging.Logger) -> Tuple[np.ndarray, int]:
    """
    Interpolate new coordinates to existing coordinates.
    :param dim_name: name of the coordinate dimension
    :param new_coords: coordinate values in the updating dataset
    :param old_coords: coordinate values in the existing dataset
    :param schema: schema dictionary
    :return: (merged coords, split_index)
    1. asserts for non-sorted case
    2. replace part before split index by old values in same range
    3. for step_limit modify part after split index
    """
    idx_sort, idx_split = idx_sorter
    new_values = schema.decode(new_values).magnitude
    old_values = schema.decode(old_values).magnitude

    new_sorted = new_values[idx_sort]
    if len(new_sorted) == 0:
        return np.array([]), 0

    # Process overlap part
    if schema.sorted:
        # Determine part of old_values that are covered by the range of new_values so
        # the range of old_values we can potentialy interpolate to.
        # new_values[0] <= old_values[i_min] and ald_values[i_max-1] <= new_values[-1]

        check_sorted_coord_values(
            new_sorted,
            schema.name,
            log,
            context="New coordinate values",
        )

        old_part_min = new_sorted[0]
        old_range_min = np.searchsorted(old_values, old_part_min, side='left')
        old_part_max = new_sorted[-1]
        old_range_max = np.searchsorted(old_values, old_part_max, side='right')
        update_old_part = np.array(old_values[old_range_min:old_range_max])

    else:
        if schema.step_limits.no_new():
            # no extension allowed
            assert len(new_sorted[idx_split:]) == 0
        elif schema.step_limits.any_new():
            # default case, add all new coords
            pass
        else:
            # Same as default case.
            log.error(f"Ignoring unsupported interpolation for non-sorted coordinates (step_limits={schema.step_limits}\n)")
        update_old_part = new_sorted[:idx_split]
        if len(update_old_part) > 0:
            old_pos = {v: i for i, v in enumerate(old_values)}
            selected_old_pos = np.array([old_pos[v] for v in update_old_part], dtype=int)
            old_range_min = int(selected_old_pos.min())
            old_range_max = int(selected_old_pos.max()) + 1
            update_old_part = np.array(old_values[old_range_min:old_range_max])

    # Phase 2: determine extension

    new_append = new_sorted[idx_split:]
    last_old = old_values[-1] if len(old_values) > 0 else new_values[idx_split]
    if schema.step_limits.no_new() or len(new_append) == 0:
        # no extension allowed
        if len(new_append) > 0:
            log.error(
                f"Dimension {schema.name}: new coordinates are not allowed "
                f"(step_limits=None). Rejected coordinates: {new_append}."
            )
        update_new_part = np.array([], dtype=new_append.dtype)
    elif schema.step_limits.any_new() or not schema.sorted:
        # default case, add all new coords
        update_new_part = new_append
    else:
        # Constrained coordinates step.
        # Construct adjusted coordinates grid.
        step_range = _step_range(schema)

        if last_old < new_append[0]:
            extension_part = np.concatenate(
                [np.array([last_old]), new_append]
            )
        else:
            assert False, f"Old maximum {last_old} must be less than new append part first value {new_append}"
            extension_part = new_append

        update_new_part = adjust_grid(extension_part, step_range)[1:]

    idx_split = len(update_old_part)
    merged_coord_values = np.concatenate((update_old_part, update_new_part))

    merged_coord_values = schema.encode(merged_coord_values)
    return merged_coord_values, idx_split


def interpolate_ds(ds_update: xr.Dataset, ds_existing: xr.Dataset,
                   schema:Dict[str, Coord], log: logging.Logger = dflt_logger) \
        -> Tuple[xr.Dataset, Dict[str, int]]:
    """
    Interpolate ds_update to existing coords.
    :param ds_update:
    :param ds_existing:
    :return:
    1. sort the updating dataset along sorted coords
    2. for each coord determine overlap part of existing DS and correct extending part of the updating DS
       produces:  dict: dim_name -> new_coord_values, idx in produced coords where extension starts
    3. interpolate updating DS to new coords
    return: ds_intrepolated, dict: dim_name -> splitting idx
    """

    # Phase 1: sort pormutations for coordinatespdating dataset
    dim_idx_sort = {
        d: sort_by_coord(
            ds_update[d].values,
            ds_existing[d].values,
            schema[d], log)
        for d in ds_update.dims
    }

    # Phase 2: determine overlap and extension
    coords_new = [
        (dim,
         interpolate_coord(
             ds_update[dim].values,
             ds_existing[dim].values,
             dim_idx_sort[dim],
             schema[dim], log)
        )
        for dim in ds_update.dims
    ]
    interp_coords = {dim: coords for dim, (coords, idx) in coords_new
                     if schema[dim].sorted and len(coords) > 0}
    split_indices = [(dim, idx) for dim, (coords, idx) in coords_new]

    # Phase 3: interpolate ds_sorted to new coords
    dim_sorters = {d: sorter for d, (sorter, _) in dim_idx_sort.items()}
    
    # Dataset.interp() interpolates numeric and datetime-like values and defaults to the 'nearest'
    # lookup for booleans, objects, and fixed-length Unicode (U).
    # However xarray 2026.09 drops variable-length strings (kind T) and fixed-length bytes (S) along interpolated axes.
    # 
    # Following is a workaround for that. The 'S' kind is not used in schema so no use for it.
    # Casting T to object enables nearest lookup and lets where() insert NaN.
    vlen_str = {name: da.astype(object) for name, da in ds_update.data_vars.items() if da.dtype.kind == "T"}
    ds_sorted = ds_update.assign(vlen_str).isel(**dim_sorters)


    # Catch case of single value coordinates, these must be interpolated by nearest.
    nearest_coords = {
        dim: coords
        for dim, coords in interp_coords.items()
        if ds_sorted.sizes[dim] <= 1
    }
    linear_coords = {
        dim: coords
        for dim, coords in interp_coords.items()
        if dim not in nearest_coords
    }

    ds_nearest = ds_sorted.interp(
        nearest_coords,
        method='nearest',
        assume_sorted=True,
    )

    # Fill NaNs only for the interpolation calculation. Restore their source
    # positions below so sparse data does not contaminate neighboring values.
    ds_for_interp = ds_nearest.copy()
    for var_name, data_array in ds_nearest.data_vars.items():
        for dim in linear_coords:
            if dim in data_array.dims:
                data_array = data_array.interpolate_na(
                    dim=dim,
                    method='linear',
                    use_coordinate=True,
                )
        ds_for_interp[var_name] = data_array

    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", RuntimeWarning)
            ds_interpolated = ds_for_interp.interp(
                linear_coords,
                method='linear',
                assume_sorted=True,
            )
    except RuntimeWarning:
        log.warning(
            InterpolationFallbackWarning(linear_coords)
        )
        ds_interpolated = ds_for_interp.interp(
            linear_coords,
            method='nearest',
            assume_sorted=True,
        )

    for var_name, data_array in ds_sorted.data_vars.items():
        source_nan = data_array.isnull()
        output_nan = source_nan.reindex(
            {dim: ds_interpolated[dim] for dim in source_nan.dims},
            fill_value=False,
        )
        ds_interpolated[var_name] = ds_interpolated[var_name].where(~output_nan)

    # A gap of the update longer than the maximal step has no data, do not bridge it.
    for dim in linear_coords:
        if not np.isfinite(schema[dim].step_limits.end):
            continue
        bridged = _bridged_gaps(
            schema[dim].decode(ds_sorted[dim].values).magnitude,
            schema[dim].decode(ds_interpolated[dim].values).magnitude,
            _step_range(schema[dim])[1],
        )
        bridged = xr.DataArray(bridged, dims=dim, coords={dim: ds_interpolated[dim]})
        for var_name in list(ds_interpolated.data_vars):
            if dim in ds_interpolated[var_name].dims:
                ds_interpolated[var_name] = ds_interpolated[var_name].where(~bridged)
    all_coords = {d: c for d, (c, idx) in coords_new}
    ds_interpolated = ds_interpolated.reindex(all_coords, fill_value=np.nan)

    # meaningful methods available for multidim data:
    # “nearest”, “linear”, “pchip” (Piecewise Cubic Hermite Interpolating Polynomial)
    #
    # other methods:
    # “slinear” equal to "linear" but uses order 1 spline machinery
    # "cubic" similar to "pchip" but dos not preserve monotnicity, could have overshoots
    # TODO: better user choice of interpolation method and fixing nans


    return ds_interpolated, split_indices
