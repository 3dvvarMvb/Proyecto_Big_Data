"""Core Canadian Fire Weather Index (FWI) physics engine (Daily Van Wagner 1987 & Hourly FWI2025)."""

from .van_wagner import (
    compute_fwi_cell_python,
    compute_fwi_series_numba,
    compute_fwi_grid_numba_serial,
    compute_fwi_grid_numba_parallel,
    compute_hourly_fwi_series_numba,
    magnus_tetens_rh,
    wind_speed_kmh,
    diurnal_s2_temperature,
)

__all__ = [
    "compute_fwi_cell_python",
    "compute_fwi_series_numba",
    "compute_fwi_grid_numba_serial",
    "compute_fwi_grid_numba_parallel",
    "compute_hourly_fwi_series_numba",
    "magnus_tetens_rh",
    "wind_speed_kmh",
    "diurnal_s2_temperature",
]
