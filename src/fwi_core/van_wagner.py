"""
Canadian Forest Fire Weather Index (CFFDRS / FWI) System Implementation.

Implements:
1. Daily Van Wagner (1987) FWI System (FFMC, DMC, DC, ISI, BUI, FWI, DSR)
   with latitude-aware day-length adjustment for Southern Hemisphere (Chile).
2. Hourly Fine Fuel Moisture Code / FWI2025 (Van Wagner 1977; CFS 2025)
   capturing diurnal drying/recovery cycles.
3. Psychrometric Magnus-Tetens RH derivation, vector wind magnitude, and
   B. Zúñiga's diurnal temperature bias-adjustment scheme (S2).
4. Pure-Python reference implementation (Baseline B0) and Numba JIT-compiled
   kernels (Baseline B1 single-node ceiling, B2 Dask, and S Spark Arrow UDF).
"""

import math
import numpy as np
from numba import njit, prange

# Day-length adjustment factors for DMC (Le) by month (1..12)
# Northern Hemisphere (Van Wagner 1987, ~46N)
_LE_NH = np.array([6.5, 7.5, 9.0, 12.8, 13.9, 13.9, 12.4, 10.9, 9.4, 8.0, 7.0, 6.0], dtype=np.float64)
# Southern Hemisphere (CFS / GEFF Vitolo et al. 2020 for lat < -10 deg, Chile)
_LE_SH = np.array([11.5, 10.5, 9.2, 7.9, 6.8, 6.2, 6.5, 7.4, 8.7, 10.0, 11.2, 11.8], dtype=np.float64)
# Equatorial (-10 <= lat <= 10)
_LE_EQ = np.full(12, 9.0, dtype=np.float64)

# Day-length adjustment factors for DC (Lf) by month (1..12)
_LF_NH = np.array([-1.6, -1.6, -1.6, 0.9, 3.8, 5.8, 6.4, 5.0, 2.4, 0.4, -1.6, -1.6], dtype=np.float64)
_LF_SH = np.array([6.4, 5.0, 2.4, 0.4, -1.6, -1.6, -1.6, -1.6, -1.6, 0.9, 3.8, 5.8], dtype=np.float64)
_LF_EQ = np.full(12, 1.4, dtype=np.float64)


# ---------------------------------------------------------------------------
# Psychrometric & Diurnal Bias Adjustment Utilities
# ---------------------------------------------------------------------------

def magnus_tetens_rh(temp_c: np.ndarray, dewpoint_c: np.ndarray) -> np.ndarray:
    """Derive relative humidity [%] from air temperature and dewpoint [deg C]."""
    es = 6.112 * np.exp((17.67 * temp_c) / (temp_c + 243.5))
    ea = 6.112 * np.exp((17.67 * dewpoint_c) / (dewpoint_c + 243.5))
    rh = 100.0 * (ea / np.maximum(es, 1e-9))
    return np.clip(rh, 1.0, 100.0)


def wind_speed_kmh(u10_ms: np.ndarray, v10_ms: np.ndarray) -> np.ndarray:
    """Derive 10 m scalar wind speed [km/h] from u/v components [m/s]."""
    return 3.6 * np.sqrt(u10_ms * u10_ms + v10_ms * v10_ms)


def diurnal_s2_temperature(
    t_era5_16utc: np.ndarray,
    tmax_cr2met: np.ndarray,
    tmax_era5: np.ndarray,
) -> np.ndarray:
    """
    Diurnal adjustment scheme S2 (B. Zúñiga):
      T_noon = T_ERA5,16:00 + (T_max,CR2MET - T_max,ERA5)
    Couples CR2MET 0.05-deg orographic temperature gradient with ERA5 noon sampling.
    """
    return t_era5_16utc + (tmax_cr2met - tmax_era5)


# ---------------------------------------------------------------------------
# Pure-Python Step & Series Implementation (Baseline B0: Naive Interpreter)
# ---------------------------------------------------------------------------

def _get_day_length_py(month: int, lat: float):
    idx = month - 1
    if lat < -10.0:
        return float(_LE_SH[idx]), float(_LF_SH[idx])
    elif lat > 10.0:
        return float(_LE_NH[idx]), float(_LF_NH[idx])
    return 9.0, 1.4


def fwi_step_python(
    temp: float,
    rh: float,
    wind: float,
    rain: float,
    month: int,
    lat: float,
    ffmc_prev: float,
    dmc_prev: float,
    dc_prev: float,
):
    """Single-day Canadian FWI state transition in pure Python (for B0 baseline)."""
    if rh < 0.0:
        rh = 0.0
    elif rh > 100.0:
        rh = 100.0
    if wind < 0.0:
        wind = 0.0
    if rain < 0.0:
        rain = 0.0

    # --- 1. FFMC ---
    mo = 147.2 * (101.0 - ffmc_prev) / (59.5 + ffmc_prev)
    if rain > 0.5:
        rf = rain - 0.5
        if mo <= 150.0:
            mr = mo + 42.5 * rf * math.exp(-100.0 / (251.0 - mo)) * (1.0 - math.exp(-6.93 / rf))
        else:
            mr = (
                mo
                + 42.5 * rf * math.exp(-100.0 / (251.0 - mo)) * (1.0 - math.exp(-6.93 / rf))
                + 0.0015 * ((mo - 150.0) ** 2) * math.sqrt(rf)
            )
        mo = 250.0 if mr > 250.0 else mr

    ed = (
        0.942 * (rh ** 0.679)
        + 11.0 * math.exp((rh - 100.0) / 10.0)
        + 0.18 * (21.1 - temp) * (1.0 - math.exp(-0.115 * rh))
    )
    if mo > ed:
        ko = (
            0.424 * (1.0 - ((rh / 100.0) ** 1.7))
            + 0.0694 * math.sqrt(wind) * (1.0 - ((rh / 100.0) ** 8))
        )
        kd = ko * 0.581 * math.exp(0.0365 * temp)
        m = ed + (mo - ed) * (10.0 ** (-kd))
    else:
        ew = (
            0.618 * (rh ** 0.753)
            + 10.0 * math.exp((rh - 100.0) / 10.0)
            + 0.18 * (21.1 - temp) * (1.0 - math.exp(-0.115 * rh))
        )
        if mo < ew:
            k1 = (
                0.424 * (1.0 - (((100.0 - rh) / 100.0) ** 1.7))
                + 0.0694 * math.sqrt(wind) * (1.0 - (((100.0 - rh) / 100.0) ** 8))
            )
            kw = k1 * 0.581 * math.exp(0.0365 * temp)
            m = ew - (ew - mo) * (10.0 ** (-kw))
        else:
            m = mo

    ffmc = 59.5 * (250.0 - m) / (147.2 + m)
    if ffmc < 0.0:
        ffmc = 0.0
    elif ffmc > 101.0:
        ffmc = 101.0

    # --- 2. DMC ---
    le, lf = _get_day_length_py(month, lat)
    po = dmc_prev
    if rain > 1.5:
        re = 0.92 * rain - 1.27
        mo_dmc = 20.0 + math.exp(5.6348 - po / 43.43)
        if po <= 33.0:
            b = 100.0 / (0.5 + 0.3 * po)
        elif po <= 65.0:
            b = 14.0 - 1.3 * math.log(po)
        else:
            b = 6.2 * math.log(po) - 17.2
        mr_dmc = mo_dmc + (1000.0 * re) / (48.77 + b * re)
        pr = 244.72 - 43.43 * math.log(mr_dmc - 20.0)
        po = pr if pr > 0.0 else 0.0

    if temp < -1.1:
        k_dmc = 0.0
    else:
        k_dmc = 1.894 * (temp + 1.1) * (100.0 - rh) * le * 1e-6
    dmc = po + 100.0 * k_dmc
    if dmc < 0.0:
        dmc = 0.0

    # --- 3. DC ---
    do = dc_prev
    if rain > 2.8:
        rd = 0.83 * rain - 1.27
        qo = 800.0 * math.exp(-do / 400.0)
        qr = qo + 3.937 * rd
        dr = 400.0 * math.log(800.0 / qr)
        do = dr if dr > 0.0 else 0.0

    t_eff = temp if temp > -2.8 else -2.8
    v = 0.36 * (t_eff + 2.8) + lf
    if v < 0.0:
        v = 0.0
    dc = do + 0.5 * v
    if dc < 0.0:
        dc = 0.0

    # --- 4. ISI ---
    fw = math.exp(0.05039 * wind)
    m_f = 147.2 * (101.0 - ffmc) / (59.5 + ffmc)
    ff = 91.9 * math.exp(-0.1386 * m_f) * (1.0 + (m_f ** 5.31) / 4.93e7)
    isi = 0.208 * fw * ff

    # --- 5. BUI ---
    if dmc == 0.0 and dc == 0.0:
        bui = 0.0
    elif dmc <= 0.4 * dc:
        bui = (0.8 * dmc * dc) / (dmc + 0.4 * dc)
    else:
        bui = dmc - (1.0 - (0.8 * dc) / (dmc + 0.4 * dc)) * (0.92 + ((0.0114 * dmc) ** 1.7))
    if bui < 0.0:
        bui = 0.0

    # --- 6. FWI & DSR ---
    if bui <= 80.0:
        fd = 0.626 * (bui ** 0.809) + 2.0
    else:
        fd = 1000.0 / (25.0 + 108.64 * math.exp(-0.023 * bui))
    b_val = 0.1 * isi * fd
    if b_val > 1.0:
        fwi = math.exp(2.72 * ((0.434 * math.log(b_val)) ** 0.647))
    else:
        fwi = b_val
    dsr = 0.0272 * (fwi ** 1.77)

    return ffmc, dmc, dc, isi, bui, fwi, dsr


def compute_fwi_cell_python(
    temp: np.ndarray,
    rh: np.ndarray,
    wind: np.ndarray,
    rain: np.ndarray,
    months: np.ndarray,
    lat: float,
    ffmc0: float = 85.0,
    dmc0: float = 6.0,
    dc0: float = 15.0,
):
    """Evaluate a complete cell time series in pure Python interpreter mode (B0)."""
    n = len(temp)
    ffmc_arr = np.empty(n, dtype=np.float64)
    dmc_arr = np.empty(n, dtype=np.float64)
    dc_arr = np.empty(n, dtype=np.float64)
    isi_arr = np.empty(n, dtype=np.float64)
    bui_arr = np.empty(n, dtype=np.float64)
    fwi_arr = np.empty(n, dtype=np.float64)
    dsr_arr = np.empty(n, dtype=np.float64)

    ffmc, dmc, dc = ffmc0, dmc0, dc0
    for t in range(n):
        ffmc, dmc, dc, isi, bui, fwi, dsr = fwi_step_python(
            float(temp[t]),
            float(rh[t]),
            float(wind[t]),
            float(rain[t]),
            int(months[t]),
            float(lat),
            ffmc,
            dmc,
            dc,
        )
        ffmc_arr[t] = ffmc
        dmc_arr[t] = dmc
        dc_arr[t] = dc
        isi_arr[t] = isi
        bui_arr[t] = bui
        fwi_arr[t] = fwi
        dsr_arr[t] = dsr

    return ffmc_arr, dmc_arr, dc_arr, isi_arr, bui_arr, fwi_arr, dsr_arr


# ---------------------------------------------------------------------------
# Numba JIT-Compiled Native C-Speed Kernels (B1, B2 Dask, S Spark Arrow UDF)
# ---------------------------------------------------------------------------

@njit(cache=True)
def _day_length_numba(month: int, lat: float):
    idx = month - 1
    if lat < -10.0:
        return _LE_SH[idx], _LF_SH[idx]
    elif lat > 10.0:
        return _LE_NH[idx], _LF_NH[idx]
    return 9.0, 1.4


@njit(cache=True)
def _fwi_step_numba(
    temp: float,
    rh: float,
    wind: float,
    rain: float,
    month: int,
    lat: float,
    ffmc_prev: float,
    dmc_prev: float,
    dc_prev: float,
):
    if rh < 0.0:
        rh = 0.0
    elif rh > 100.0:
        rh = 100.0
    if wind < 0.0:
        wind = 0.0
    if rain < 0.0:
        rain = 0.0

    # --- 1. FFMC ---
    mo = 147.2 * (101.0 - ffmc_prev) / (59.5 + ffmc_prev)
    if rain > 0.5:
        rf = rain - 0.5
        if mo <= 150.0:
            mr = mo + 42.5 * rf * math.exp(-100.0 / (251.0 - mo)) * (1.0 - math.exp(-6.93 / rf))
        else:
            mr = (
                mo
                + 42.5 * rf * math.exp(-100.0 / (251.0 - mo)) * (1.0 - math.exp(-6.93 / rf))
                + 0.0015 * (mo - 150.0) * (mo - 150.0) * math.sqrt(rf)
            )
        if mr > 250.0:
            mo = 250.0
        else:
            mo = mr

    ed = (
        0.942 * (rh ** 0.679)
        + 11.0 * math.exp((rh - 100.0) / 10.0)
        + 0.18 * (21.1 - temp) * (1.0 - math.exp(-0.115 * rh))
    )
    if mo > ed:
        ko = (
            0.424 * (1.0 - ((rh / 100.0) ** 1.7))
            + 0.0694 * math.sqrt(wind) * (1.0 - ((rh / 100.0) ** 8.0))
        )
        kd = ko * 0.581 * math.exp(0.0365 * temp)
        m = ed + (mo - ed) * (10.0 ** (-kd))
    else:
        ew = (
            0.618 * (rh ** 0.753)
            + 10.0 * math.exp((rh - 100.0) / 10.0)
            + 0.18 * (21.1 - temp) * (1.0 - math.exp(-0.115 * rh))
        )
        if mo < ew:
            k1 = (
                0.424 * (1.0 - (((100.0 - rh) / 100.0) ** 1.7))
                + 0.0694 * math.sqrt(wind) * (1.0 - (((100.0 - rh) / 100.0) ** 8.0))
            )
            kw = k1 * 0.581 * math.exp(0.0365 * temp)
            m = ew - (ew - mo) * (10.0 ** (-kw))
        else:
            m = mo

    ffmc = 59.5 * (250.0 - m) / (147.2 + m)
    if ffmc < 0.0:
        ffmc = 0.0
    elif ffmc > 101.0:
        ffmc = 101.0

    # --- 2. DMC ---
    le, lf = _day_length_numba(month, lat)
    po = dmc_prev
    if rain > 1.5:
        re = 0.92 * rain - 1.27
        mo_dmc = 20.0 + math.exp(5.6348 - po / 43.43)
        if po <= 33.0:
            b = 100.0 / (0.5 + 0.3 * po)
        elif po <= 65.0:
            b = 14.0 - 1.3 * math.log(po)
        else:
            b = 6.2 * math.log(po) - 17.2
        mr_dmc = mo_dmc + (1000.0 * re) / (48.77 + b * re)
        pr = 244.72 - 43.43 * math.log(mr_dmc - 20.0)
        po = pr if pr > 0.0 else 0.0

    if temp < -1.1:
        k_dmc = 0.0
    else:
        k_dmc = 1.894 * (temp + 1.1) * (100.0 - rh) * le * 1e-6
    dmc = po + 100.0 * k_dmc
    if dmc < 0.0:
        dmc = 0.0

    # --- 3. DC ---
    do = dc_prev
    if rain > 2.8:
        rd = 0.83 * rain - 1.27
        qo = 800.0 * math.exp(-do / 400.0)
        qr = qo + 3.937 * rd
        dr = 400.0 * math.log(800.0 / qr)
        do = dr if dr > 0.0 else 0.0

    t_eff = temp if temp > -2.8 else -2.8
    v = 0.36 * (t_eff + 2.8) + lf
    if v < 0.0:
        v = 0.0
    dc = do + 0.5 * v
    if dc < 0.0:
        dc = 0.0

    # --- 4. ISI ---
    fw = math.exp(0.05039 * wind)
    m_f = 147.2 * (101.0 - ffmc) / (59.5 + ffmc)
    ff = 91.9 * math.exp(-0.1386 * m_f) * (1.0 + (m_f ** 5.31) / 4.93e7)
    isi = 0.208 * fw * ff

    # --- 5. BUI ---
    if dmc == 0.0 and dc == 0.0:
        bui = 0.0
    elif dmc <= 0.4 * dc:
        bui = (0.8 * dmc * dc) / (dmc + 0.4 * dc)
    else:
        bui = dmc - (1.0 - (0.8 * dc) / (dmc + 0.4 * dc)) * (0.92 + ((0.0114 * dmc) ** 1.7))
    if bui < 0.0:
        bui = 0.0

    # --- 6. FWI & DSR ---
    if bui <= 80.0:
        fd = 0.626 * (bui ** 0.809) + 2.0
    else:
        fd = 1000.0 / (25.0 + 108.64 * math.exp(-0.023 * bui))
    b_val = 0.1 * isi * fd
    if b_val > 1.0:
        fwi = math.exp(2.72 * ((0.434 * math.log(b_val)) ** 0.647))
    else:
        fwi = b_val
    dsr = 0.0272 * (fwi ** 1.77)

    return ffmc, dmc, dc, isi, bui, fwi, dsr


@njit(cache=True)
def compute_fwi_series_numba(
    temp: np.ndarray,
    rh: np.ndarray,
    wind: np.ndarray,
    rain: np.ndarray,
    months: np.ndarray,
    lat: float,
    ffmc0: float = 85.0,
    dmc0: float = 6.0,
    dc0: float = 15.0,
):
    """Compiled 1D temporal scan for a single spatial cell (used inside Spark Arrow UDF)."""
    n = temp.shape[0]
    ffmc_arr = np.empty(n, dtype=np.float64)
    dmc_arr = np.empty(n, dtype=np.float64)
    dc_arr = np.empty(n, dtype=np.float64)
    isi_arr = np.empty(n, dtype=np.float64)
    bui_arr = np.empty(n, dtype=np.float64)
    fwi_arr = np.empty(n, dtype=np.float64)
    dsr_arr = np.empty(n, dtype=np.float64)

    ffmc = ffmc0
    dmc = dmc0
    dc = dc0
    for t in range(n):
        ffmc, dmc, dc, isi, bui, fwi, dsr = _fwi_step_numba(
            temp[t], rh[t], wind[t], rain[t], int(months[t]), lat, ffmc, dmc, dc
        )
        ffmc_arr[t] = ffmc
        dmc_arr[t] = dmc
        dc_arr[t] = dc
        isi_arr[t] = isi
        bui_arr[t] = bui
        fwi_arr[t] = fwi
        dsr_arr[t] = dsr

    return ffmc_arr, dmc_arr, dc_arr, isi_arr, bui_arr, fwi_arr, dsr_arr


@njit(cache=True)
def compute_fwi_grouped_batch_numba(
    cell_ids: np.ndarray,
    temp: np.ndarray,
    rh: np.ndarray,
    wind: np.ndarray,
    rain: np.ndarray,
    months: np.ndarray,
    lats: np.ndarray,
    ffmc0: float = 85.0,
    dmc0: float = 6.0,
    dc0: float = 15.0,
):
    """
    Evaluate a pre-sorted (cell_id, time) contiguous batch in a single C-speed pass.
    """
    ffmc_arr, dmc_arr, dc_arr, isi_arr, bui_arr, fwi_arr, dsr_arr, _, _, _, _ = (
        compute_fwi_streaming_chunk_numba(
            cell_ids, temp, rh, wind, rain, months, lats, -1, ffmc0, dmc0, dc0, ffmc0, dmc0, dc0
        )
    )
    return ffmc_arr, dmc_arr, dc_arr, isi_arr, bui_arr, fwi_arr, dsr_arr


@njit(cache=True)
def compute_fwi_streaming_chunk_numba(
    cell_ids: np.ndarray,
    temp: np.ndarray,
    rh: np.ndarray,
    wind: np.ndarray,
    rain: np.ndarray,
    months: np.ndarray,
    lats: np.ndarray,
    carry_cell_id: int,
    carry_ffmc: float,
    carry_dmc: float,
    carry_dc: float,
    ffmc0: float = 85.0,
    dmc0: float = 6.0,
    dc0: float = 15.0,
):
    """
    O(1)-memory streaming stateful scan across consecutive Arrow batches within a
    Spatial-First sorted Parquet partition. Carries (cell_id, ffmc, dmc, dc) seamlessly
    when a spatial cell's time-series spans an Arrow RecordBatch boundary.
    """
    n = temp.shape[0]
    ffmc_arr = np.empty(n, dtype=np.float64)
    dmc_arr = np.empty(n, dtype=np.float64)
    dc_arr = np.empty(n, dtype=np.float64)
    isi_arr = np.empty(n, dtype=np.float64)
    bui_arr = np.empty(n, dtype=np.float64)
    fwi_arr = np.empty(n, dtype=np.float64)
    dsr_arr = np.empty(n, dtype=np.float64)

    if n == 0:
        return ffmc_arr, dmc_arr, dc_arr, isi_arr, bui_arr, fwi_arr, dsr_arr, carry_cell_id, carry_ffmc, carry_dmc, carry_dc

    prev_cell = carry_cell_id
    ffmc = carry_ffmc
    dmc = carry_dmc
    dc = carry_dc

    for i in range(n):
        cid = cell_ids[i]
        if cid != prev_cell:
            prev_cell = cid
            ffmc = ffmc0
            dmc = dmc0
            dc = dc0
        ffmc, dmc, dc, isi, bui, fwi, dsr = _fwi_step_numba(
            temp[i], rh[i], wind[i], rain[i], int(months[i]), lats[i], ffmc, dmc, dc
        )
        ffmc_arr[i] = ffmc
        dmc_arr[i] = dmc
        dc_arr[i] = dc
        isi_arr[i] = isi
        bui_arr[i] = bui
        fwi_arr[i] = fwi
        dsr_arr[i] = dsr

    return ffmc_arr, dmc_arr, dc_arr, isi_arr, bui_arr, fwi_arr, dsr_arr, prev_cell, ffmc, dmc, dc


@njit(cache=True)
def compute_fwi_grid_numba_serial(
    temp: np.ndarray,
    rh: np.ndarray,
    wind: np.ndarray,
    rain: np.ndarray,
    months: np.ndarray,
    lats: np.ndarray,
    ffmc0: float = 85.0,
    dmc0: float = 6.0,
    dc0: float = 15.0,
):
    """
    Single-thread array-packed C-loop (McSherry COST B1-1T reference).
    Input shape: (n_cells, n_time) contiguous cell-major float64.
    """
    n_cells, n_time = temp.shape
    fwi_out = np.empty((n_cells, n_time), dtype=np.float64)
    ffmc_out = np.empty((n_cells, n_time), dtype=np.float64)
    dmc_out = np.empty((n_cells, n_time), dtype=np.float64)
    dc_out = np.empty((n_cells, n_time), dtype=np.float64)

    for c in range(n_cells):
        lat = lats[c]
        ffmc = ffmc0
        dmc = dmc0
        dc = dc0
        for t in range(n_time):
            ffmc, dmc, dc, _isi, _bui, fwi, _dsr = _fwi_step_numba(
                temp[c, t], rh[c, t], wind[c, t], rain[c, t], int(months[t]), lat, ffmc, dmc, dc
            )
            ffmc_out[c, t] = ffmc
            dmc_out[c, t] = dmc
            dc_out[c, t] = dc
            fwi_out[c, t] = fwi

    return ffmc_out, dmc_out, dc_out, fwi_out


@njit(parallel=True, cache=True)
def compute_fwi_grid_numba_parallel(
    temp: np.ndarray,
    rh: np.ndarray,
    wind: np.ndarray,
    rain: np.ndarray,
    months: np.ndarray,
    lats: np.ndarray,
    ffmc0: float = 85.0,
    dmc0: float = 6.0,
    dc0: float = 15.0,
):
    """
    Multi-threaded single-node ceiling (B1-MT via Numba prange over cells).
    Input shape: (n_cells, n_time) contiguous cell-major float64.
    """
    n_cells, n_time = temp.shape
    fwi_out = np.empty((n_cells, n_time), dtype=np.float64)
    ffmc_out = np.empty((n_cells, n_time), dtype=np.float64)
    dmc_out = np.empty((n_cells, n_time), dtype=np.float64)
    dc_out = np.empty((n_cells, n_time), dtype=np.float64)

    for c in prange(n_cells):
        lat = lats[c]
        ffmc = ffmc0
        dmc = dmc0
        dc = dc0
        for t in range(n_time):
            ffmc, dmc, dc, _isi, _bui, fwi, _dsr = _fwi_step_numba(
                temp[c, t], rh[c, t], wind[c, t], rain[c, t], int(months[t]), lat, ffmc, dmc, dc
            )
            ffmc_out[c, t] = ffmc
            dmc_out[c, t] = dmc
            dc_out[c, t] = dc
            fwi_out[c, t] = fwi

    return ffmc_out, dmc_out, dc_out, fwi_out


# ---------------------------------------------------------------------------
# Hourly FWI2025 / Hourly FFMC (Van Wagner 1977; CFS FWI2025)
# ---------------------------------------------------------------------------

@njit(cache=True)
def compute_hourly_fwi_series_numba(
    temp_h: np.ndarray,
    rh_h: np.ndarray,
    wind_h: np.ndarray,
    rain_h: np.ndarray,
    bui_h: np.ndarray,
    hffmc0: float = 85.0,
):
    """
    Hourly Fine Fuel Moisture Code (HFFMC) and Hourly FWI (FWI2025 formulation).
    Couples hourly atmospheric forcing with daily slow-moisture BUI.
    """
    n = temp_h.shape[0]
    hffmc_arr = np.empty(n, dtype=np.float64)
    hisi_arr = np.empty(n, dtype=np.float64)
    hfwi_arr = np.empty(n, dtype=np.float64)

    hffmc = hffmc0
    for i in range(n):
        t = temp_h[i]
        rh = rh_h[i]
        w = wind_h[i]
        p = rain_h[i]
        bui = bui_h[i]

        if rh < 0.0:
            rh = 0.0
        elif rh > 100.0:
            rh = 100.0
        if w < 0.0:
            w = 0.0
        if p < 0.0:
            p = 0.0

        mo = 147.2 * (101.0 - hffmc) / (59.5 + hffmc)
        if p > 0.0:
            if mo <= 150.0:
                mr = mo + 42.5 * p * math.exp(-100.0 / (251.0 - mo)) * (1.0 - math.exp(-6.93 / p))
            else:
                mr = (
                    mo
                    + 42.5 * p * math.exp(-100.0 / (251.0 - mo)) * (1.0 - math.exp(-6.93 / p))
                    + 0.0015 * (mo - 150.0) * (mo - 150.0) * math.sqrt(p)
                )
            mo = 250.0 if mr > 250.0 else mr

        ed = (
            0.942 * (rh ** 0.679)
            + 11.0 * math.exp((rh - 100.0) / 10.0)
            + 0.18 * (21.1 - t) * (1.0 - math.exp(-0.115 * rh))
        )
        if mo > ed:
            ka = (
                0.424 * (1.0 - ((rh / 100.0) ** 1.7))
                + 0.0694 * math.sqrt(w) * (1.0 - ((rh / 100.0) ** 8.0))
            )
            kd = ka * 0.0579 * math.exp(0.0365 * t)
            m = ed + (mo - ed) * math.exp(-2.303 * kd)
        else:
            ew = (
                0.618 * (rh ** 0.753)
                + 10.0 * math.exp((rh - 100.0) / 10.0)
                + 0.18 * (21.1 - t) * (1.0 - math.exp(-0.115 * rh))
            )
            if mo < ew:
                kb = (
                    0.424 * (1.0 - (((100.0 - rh) / 100.0) ** 1.7))
                    + 0.0694 * math.sqrt(w) * (1.0 - (((100.0 - rh) / 100.0) ** 8.0))
                )
                kw = kb * 0.0579 * math.exp(0.0365 * t)
                m = ew - (ew - mo) * math.exp(-2.303 * kw)
            else:
                m = mo

        hffmc = 59.5 * (250.0 - m) / (147.2 + m)
        if hffmc < 0.0:
            hffmc = 0.0
        elif hffmc > 101.0:
            hffmc = 101.0

        fw = math.exp(0.05039 * w)
        mf = 147.2 * (101.0 - hffmc) / (59.5 + hffmc)
        ff = 91.9 * math.exp(-0.1386 * mf) * (1.0 + (mf ** 5.31) / 4.93e7)
        hisi = 0.208 * fw * ff

        if bui <= 80.0:
            fd = 0.626 * (bui ** 0.809) + 2.0
        else:
            fd = 1000.0 / (25.0 + 108.64 * math.exp(-0.023 * bui))
        b_val = 0.1 * hisi * fd
        if b_val > 1.0:
            hfwi = math.exp(2.72 * ((0.434 * math.log(b_val)) ** 0.647))
        else:
            hfwi = b_val

        hffmc_arr[i] = hffmc
        hisi_arr[i] = hisi
        hfwi_arr[i] = hfwi

    return hffmc_arr, hisi_arr, hfwi_arr
