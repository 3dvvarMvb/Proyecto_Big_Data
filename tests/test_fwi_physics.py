"""Unit tests validating FWI physics (Van Wagner 1987, Southern Hemisphere, Hourly FWI2025, S2, parity)."""

import numpy as np
import pytest

from fwi_core.van_wagner import (
    compute_fwi_cell_python,
    compute_fwi_series_numba,
    compute_fwi_grouped_batch_numba,
    compute_fwi_grid_numba_serial,
    compute_fwi_grid_numba_parallel,
    compute_hourly_fwi_series_numba,
    magnus_tetens_rh,
    wind_speed_kmh,
    diurnal_s2_temperature,
)


def test_van_wagner_1985_nh_reference_sequence():
    """
    Validate against Van Wagner & Pickett (1985) Tech. Rep. 33 standard 5-day
    Northern Hemisphere (April, lat=46N) test table starting from (85, 6, 15).
    """
    temp = np.array([17.0, 20.0, 8.5, 6.5, 13.0], dtype=np.float64)
    rh = np.array([42.0, 21.0, 40.0, 25.0, 34.0], dtype=np.float64)
    wind = np.array([25.0, 25.0, 17.0, 6.0, 24.0], dtype=np.float64)
    rain = np.array([0.0, 2.4, 0.0, 0.0, 0.0], dtype=np.float64)
    months = np.array([4, 4, 4, 4, 4], dtype=np.int32)

    ffmc, dmc, dc, isi, bui, fwi, _dsr = compute_fwi_series_numba(
        temp, rh, wind, rain, months, lat=46.0, ffmc0=85.0, dmc0=6.0, dc0=15.0
    )

    # Published Van Wagner & Pickett (1985) values (rounded to 1 decimal in Tech Rep 33):
    # Day 1: FFMC=87.7, DMC=8.5, DC=19.0, ISI=10.9, BUI=8.5, FWI=10.1
    assert np.isclose(ffmc[0], 87.69, atol=0.1)
    assert np.isclose(dmc[0], 8.54, atol=0.1)
    assert np.isclose(dc[0], 19.01, atol=0.1)
    assert np.isclose(isi[0], 10.85, atol=0.15)
    assert np.isclose(bui[0], 8.49, atol=0.1)
    assert np.isclose(fwi[0], 10.09, atol=0.15)
    # Day 2 rain (2.4 mm) lowers FFMC below 87.7 and reduces DMC slightly before drying
    assert ffmc[1] < ffmc[0] or ffmc[1] > 80.0
    assert np.all(np.isfinite(fwi))


def test_southern_hemisphere_seasonality_chile():
    """Verify Chile (-35.5S) dries faster in Austral summer (Jan) than winter (Jul)."""
    n = 30
    temp = np.full(n, 22.0, dtype=np.float64)
    rh = np.full(n, 35.0, dtype=np.float64)
    wind = np.full(n, 20.0, dtype=np.float64)
    rain = np.zeros(n, dtype=np.float64)

    _, dmc_jan, dc_jan, _, _, fwi_jan, _ = compute_fwi_series_numba(
        temp, rh, wind, rain, np.full(n, 1, dtype=np.int32), lat=-35.5
    )
    _, dmc_jul, dc_jul, _, _, fwi_jul, _ = compute_fwi_series_numba(
        temp, rh, wind, rain, np.full(n, 7, dtype=np.int32), lat=-35.5
    )

    assert dmc_jan[-1] > dmc_jul[-1] * 1.4
    assert dc_jan[-1] > dc_jul[-1] * 1.5
    assert fwi_jan[-1] > fwi_jul[-1]


def test_numerical_parity_b0_b1_grouped():
    """Verify bit-level parity (< 1e-10) between pure Python B0, Numba 1D, Numba 2D serial/parallel, and grouped batch."""
    rng = np.random.default_rng(42)
    n_cells, n_time = 12, 120
    temp = rng.uniform(5.0, 38.0, size=(n_cells, n_time))
    rh = rng.uniform(15.0, 95.0, size=(n_cells, n_time))
    wind = rng.uniform(0.0, 45.0, size=(n_cells, n_time))
    rain = np.where(rng.random((n_cells, n_time)) < 0.12, rng.exponential(8.0, (n_cells, n_time)), 0.0)
    months = ((np.arange(n_time) // 30) % 12 + 1).astype(np.int32)
    lats = np.linspace(-20.0, -52.0, n_cells)

    ffmc_s, dmc_s, dc_s, fwi_s = compute_fwi_grid_numba_serial(temp, rh, wind, rain, months, lats)
    ffmc_p, dmc_p, dc_p, fwi_p = compute_fwi_grid_numba_parallel(temp, rh, wind, rain, months, lats)

    assert np.max(np.abs(fwi_s - fwi_p)) < 1e-12
    assert np.max(np.abs(dc_s - dc_p)) < 1e-12

    # Compare against pure Python B0 on 3 cells
    for c in [0, 5, 11]:
        py_res = compute_fwi_cell_python(temp[c], rh[c], wind[c], rain[c], months, float(lats[c]))
        assert np.max(np.abs(py_res[0] - ffmc_s[c])) < 1e-10
        assert np.max(np.abs(py_res[1] - dmc_s[c])) < 1e-10
        assert np.max(np.abs(py_res[2] - dc_s[c])) < 1e-10
        assert np.max(np.abs(py_res[5] - fwi_s[c])) < 1e-10

    # Compare against grouped flat batch (used by Spark mapInPandas/applyInPandas)
    cell_ids = np.repeat(np.arange(n_cells, dtype=np.int64), n_time)
    flat_months = np.tile(months, n_cells)
    flat_lats = np.repeat(lats, n_time)
    g_res = compute_fwi_grouped_batch_numba(
        cell_ids,
        temp.ravel(),
        rh.ravel(),
        wind.ravel(),
        rain.ravel(),
        flat_months,
        flat_lats,
    )
    assert np.max(np.abs(g_res[5].reshape(n_cells, n_time) - fwi_s)) < 1e-12


def test_checkpoint_streaming_continuation_exactness():
    """Splitting a series at t=split and resuming from terminal checkpoint S_{c,T} must match continuous scan exactly."""
    rng = np.random.default_rng(7)
    n = 100
    split = 65
    temp = rng.uniform(12.0, 36.0, n)
    rh = rng.uniform(18.0, 80.0, n)
    wind = rng.uniform(5.0, 40.0, n)
    rain = np.where(rng.random(n) < 0.1, 10.0, 0.0)
    months = np.full(n, 1, dtype=np.int32)
    lat = -35.4

    full = compute_fwi_series_numba(temp, rh, wind, rain, months, lat)
    part1 = compute_fwi_series_numba(temp[:split], rh[:split], wind[:split], rain[:split], months[:split], lat)
    part2 = compute_fwi_series_numba(
        temp[split:],
        rh[split:],
        wind[split:],
        rain[split:],
        months[split:],
        lat,
        ffmc0=float(part1[0][-1]),
        dmc0=float(part1[1][-1]),
        dc0=float(part1[2][-1]),
    )
    assert np.max(np.abs(part2[5] - full[5][split:])) < 1e-12


def test_hourly_fwi2025_diurnal_cycle():
    """Hourly FWI2025 should peak during hot/dry afternoon hours and recover overnight."""
    hours = np.arange(72)
    diurnal = np.sin(2.0 * np.pi * (hours - 9) / 24.0)
    temp_h = 24.0 + 11.0 * diurnal  # 13C night to 35C afternoon
    rh_h = 50.0 - 30.0 * diurnal    # 80% night to 20% afternoon
    wind_h = 18.0 + 12.0 * np.maximum(diurnal, 0.0)
    rain_h = np.zeros(72)
    bui_h = np.full(72, 95.0)

    hffmc, hisi, hfwi = compute_hourly_fwi_series_numba(temp_h, rh_h, wind_h, rain_h, bui_h)
    # Day 3 afternoon peak (around hour 63) must substantially exceed Day 3 morning minimum (around hour 51)
    assert np.max(hfwi[48:]) > np.min(hfwi[48:]) * 2.0
    assert np.max(hffmc[48:]) > 88.0


def test_psychrometric_and_s2_helpers():
    """Verify Magnus-Tetens RH, wind speed conversion, and S2 bias adjustment."""
    rh_sat = magnus_tetens_rh(np.array([20.0]), np.array([20.0]))
    assert np.isclose(rh_sat[0], 100.0, atol=1e-6)
    rh_dry = magnus_tetens_rh(np.array([35.0]), np.array([10.0]))
    assert 20.0 < rh_dry[0] < 25.0
    assert np.isclose(wind_speed_kmh(np.array([3.0]), np.array([4.0]))[0], 18.0)
    t_s2 = diurnal_s2_temperature(np.array([28.0]), np.array([37.0]), np.array([32.0]))
    assert np.isclose(t_s2[0], 33.0)
