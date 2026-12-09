"""
Stage 1: Multi-Source Distributed Ingestion, Bilinear Spatial Fusion, Diurnal S2
Temperature Bias Adjustment, and Uber H3 (Res 6) Indexing.

Fuses:
  - CR2MET v2.5 (0.05 deg daily pr, tmin, tmax; 1960-2021) -> exact Chilean land mask (39,702 cells)
  - ARCO-ERA5 (0.25 deg hourly/noon t2m, d2m, u10, v10, tp; 2016-2017, 2020-2021, 2022-2023)
  - NASA NEX-GDDP-CMIP6 (0.25 deg ACCESS-CM2 SSP5-8.5; 2023 & 2050)

Also computes:
  - Diurnal S2 bias adjustment: T_noon = T_ERA5,16:00 + (T_max,CR2MET - T_max,ERA5)
  - Climatological monthly orographic bias Delta_T_oro(cell, month) from 2016-17 & 2020-21
    so 2022-2023 (post-CR2MET v2.5 boundary) preserves high-resolution Andean topography.
  - Time-major Parquet shards (partitioned by year/month) on MinIO s3a://fwi-lake/stage1/
    faithfully reproducing time-major archive layout prior to Stage 2 Corner-Turn.
"""

import glob
import json
import os
import time
from pathlib import Path
from typing import Dict, Tuple

import h3
import numpy as np
import pandas as pd
import xarray as xr
from scipy.interpolate import RegularGridInterpolator

from common.s3_utils import ensure_bucket, upload_file_to_minio, get_storage_options
from fwi_core.van_wagner import magnus_tetens_rh, wind_speed_kmh, diurnal_s2_temperature


RAW_ROOT = Path(os.environ.get("FWI_DATA_RAW", "/workspace/data/raw"))
PROC_ROOT = Path(os.environ.get("FWI_DATA_PROC", "/workspace/data/processed"))


def _extract_mask_from_first_cr2met(cr2_dir: Path) -> Tuple[pd.DataFrame, np.ndarray, np.ndarray]:
    """Read ONLY the first CR2MET file to extract official cl_mask == 1 land cells and Uber H3 res-6."""
    pr_file = sorted(cr2_dir.glob("*pr*.nc"))[0]
    with xr.open_dataset(pr_file) as ds:
        return build_chile_land_mask_and_h3(ds)


def _open_cr2met_masked_years(
    cr2_dir: Path, years: Tuple[int, ...], iy: np.ndarray, ix: np.ndarray
) -> Tuple[pd.DatetimeIndex, np.ndarray, np.ndarray]:
    """
    Stream target-year CR2MET v2.5 monthly files one-by-one, immediately slicing the
    39,702 Chilean land cells (iy, ix). Keeps RAM < 250 MB instead of 2+ GB rectangular cubes!
    """
    yr_tags = tuple(f"_{y}_" for y in years)
    pr_files = sorted(p for p in cr2_dir.glob("*pr*.nc") if any(t in p.name for t in yr_tags))
    txn_files = sorted(p for p in cr2_dir.glob("*tmin_tmax*.nc") if any(t in p.name for t in yr_tags))
    if not pr_files or not txn_files:
        raise FileNotFoundError(f"Missing CR2MET files in {cr2_dir} for {years}: pr={len(pr_files)}, txn={len(txn_files)}")

    pr_dates, pr_chunks = [], []
    for f in pr_files:
        with xr.open_dataset(f) as ds:
            pr_dates.append(pd.to_datetime(ds["time"].values).normalize())
            pr_chunks.append(ds["pr"].values[:, iy, ix].astype(np.float32))
    dates_pr = pd.DatetimeIndex(np.concatenate([d.values for d in pr_dates]))
    pr_arr = np.concatenate(pr_chunks, axis=0)
    del pr_chunks

    tx_dates, tx_chunks = [], []
    for f in txn_files:
        with xr.open_dataset(f) as ds:
            tx_dates.append(pd.to_datetime(ds["time"].values).normalize())
            tx_chunks.append(ds["tmax"].values[:, iy, ix].astype(np.float32))
    dates_tx = pd.DatetimeIndex(np.concatenate([d.values for d in tx_dates]))
    tmax_arr = np.concatenate(tx_chunks, axis=0)
    del tx_chunks

    common = dates_pr.intersection(dates_tx)
    return common, pr_arr[dates_pr.get_indexer(common)], tmax_arr[dates_tx.get_indexer(common)]


def _detect_lat_lon_names(ds: xr.Dataset) -> Tuple[str, str]:
    lat_name = "lat" if "lat" in ds.coords else "latitude"
    lon_name = "lon" if "lon" in ds.coords else "longitude"
    return lat_name, lon_name


def _bilinear_regrid_series(
    src_data: np.ndarray,
    src_lats: np.ndarray,
    src_lons: np.ndarray,
    dst_pts: np.ndarray,
) -> np.ndarray:
    """
    Bilinearly interpolate a (T, n_lat, n_lon) climate cube onto M target (lat, lon) points.
    Returns shape (T, M) float32.
    """
    # Ensure strictly ascending axes for RegularGridInterpolator
    lat_asc = src_lats
    data = src_data
    if lat_asc[0] > lat_asc[-1]:
        lat_asc = lat_asc[::-1]
        data = data[:, ::-1, :]
    lon_asc = src_lons
    if lon_asc[0] > lon_asc[-1]:
        lon_asc = lon_asc[::-1]
        data = data[:, :, ::-1]

    # Fill any ocean/edge NaNs via nearest finite slice fallback
    t_len = data.shape[0]
    m_pts = dst_pts.shape[0]
    out = np.empty((t_len, m_pts), dtype=np.float32)

    # Vectorized bilinear weights computed ONCE for all timesteps (huge speedup!)
    lat_idx = np.clip(np.searchsorted(lat_asc, dst_pts[:, 0]) - 1, 0, len(lat_asc) - 2)
    lon_idx = np.clip(np.searchsorted(lon_asc, dst_pts[:, 1]) - 1, 0, len(lon_asc) - 2)

    lat0 = lat_asc[lat_idx]
    lat1 = lat_asc[lat_idx + 1]
    lon0 = lon_asc[lon_idx]
    lon1 = lon_asc[lon_idx + 1]

    wy = np.clip((dst_pts[:, 0] - lat0) / np.maximum(lat1 - lat0, 1e-9), 0.0, 1.0).astype(np.float32)
    wx = np.clip((dst_pts[:, 1] - lon0) / np.maximum(lon1 - lon0, 1e-9), 0.0, 1.0).astype(np.float32)

    w00 = (1.0 - wy) * (1.0 - wx)
    w01 = (1.0 - wy) * wx
    w10 = wy * (1.0 - wx)
    w11 = wy * wx

    for t in range(t_len):
        sl = data[t]
        v00 = sl[lat_idx, lon_idx]
        v01 = sl[lat_idx, lon_idx + 1]
        v10 = sl[lat_idx + 1, lon_idx]
        v11 = sl[lat_idx + 1, lon_idx + 1]
        val = w00 * v00 + w01 * v01 + w10 * v10 + w11 * v11
        # Fallback to nearest non-NaN corner if boundary cell has NaN
        nan_mask = np.isnan(val)
        if np.any(nan_mask):
            stacked = np.vstack([v00[nan_mask], v01[nan_mask], v10[nan_mask], v11[nan_mask]])
            val[nan_mask] = np.nanmean(stacked, axis=0)
        out[t] = val

    return out


def build_chile_land_mask_and_h3(cr2_pr_ds: xr.Dataset) -> Tuple[pd.DataFrame, np.ndarray, np.ndarray]:
    """
    Extract active continental Chilean land cells from CR2MET v2.5 (0.05 deg)
    and assign Uber H3 Resolution 6 hexagonal spatial indices.
    """
    lat_name, lon_name = _detect_lat_lon_names(cr2_pr_ds)
    lats = cr2_pr_ds[lat_name].values.astype(np.float64)
    lons = cr2_pr_ds[lon_name].values.astype(np.float64)
    pr_var = "pr" if "pr" in cr2_pr_ds.data_vars else list(cr2_pr_ds.data_vars)[0]

    # Official continental Chile land mask (cl_mask == 1) with valid finite CR2MET values
    if "cl_mask" in cr2_pr_ds.data_vars:
        valid_mask = (cr2_pr_ds["cl_mask"].values == 1) & np.isfinite(cr2_pr_ds[pr_var].isel(time=0).values)
    else:
        valid_mask = np.isfinite(cr2_pr_ds[pr_var].isel(time=0).values)
    iy, ix = np.where(valid_mask)
    cell_lats = lats[iy]
    cell_lons = lons[ix]

    h3_ids = [h3.latlng_to_cell(float(la), float(lo), 6) for la, lo in zip(cell_lats, cell_lons)]
    # Deterministic spatial-locality bucket from H3 index ordering (H3 strings cluster geographically!)
    unique_h3 = sorted(set(h3_ids))
    h3_rank = {h: idx for idx, h in enumerate(unique_h3)}
    ranks = np.array([h3_rank[h] for h in h3_ids], dtype=np.int32)

    cells_df = pd.DataFrame(
        {
            "cell_id": np.arange(len(iy), dtype=np.int32),
            "iy": iy.astype(np.int32),
            "ix": ix.astype(np.int32),
            "lat": cell_lats.astype(np.float32),
            "lon": cell_lons.astype(np.float32),
            "h3_id": h3_ids,
            "h3_rank": ranks,
        }
    )
    print(
        f"[STAGE1] Extracted {len(cells_df):,} active CR2MET 0.05-deg Chilean land cells "
        f"mapped to {len(unique_h3):,} unique Uber H3 (res 6) hexagons."
    )
    return cells_df, iy, ix


def write_time_major_shards(
    df_meta: pd.DataFrame,
    dates: pd.DatetimeIndex,
    temp_s2: np.ndarray,
    temp_raw: np.ndarray,
    rh_s2: np.ndarray,
    rh_raw: np.ndarray,
    wind: np.ndarray,
    rain: np.ndarray,
    out_dir: Path,
    s3_prefix: str,
) -> Dict[str, object]:
    """
    Write time-major monthly Parquet shards locally and upload to MinIO s3a://fwi-lake/<s3_prefix>/
    so Stage 2 performs a true Distributed Corner-Turn Shuffle over network/S3.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    n_days, n_cells = temp_s2.shape
    cell_ids = df_meta["cell_id"].values
    h3_ids = df_meta["h3_id"].values
    h3_ranks = df_meta["h3_rank"].values
    lats = df_meta["lat"].values
    lons = df_meta["lon"].values

    ym = dates.strftime("%Y-%m")
    unique_ym = sorted(set(ym))
    total_rows = 0
    total_bytes = 0

    for period in unique_ym:
        idx_t = np.where(ym == period)[0]
        t_chunk = len(idx_t)
        date_ints = (dates[idx_t].year * 10000 + dates[idx_t].month * 100 + dates[idx_t].day).values.astype(np.int32)
        months_arr = dates[idx_t].month.values.astype(np.int16)

        # Time-major order: [time, cell]
        shard = pd.DataFrame(
            {
                "date_int": np.repeat(date_ints, n_cells),
                "month": np.repeat(months_arr, n_cells),
                "cell_id": np.tile(cell_ids, t_chunk),
                "h3_id": np.tile(h3_ids, t_chunk),
                "h3_rank": np.tile(h3_ranks, t_chunk),
                "lat": np.tile(lats, t_chunk),
                "lon": np.tile(lons, t_chunk),
                "temp_s2": temp_s2[idx_t].ravel().astype(np.float32),
                "temp_raw": temp_raw[idx_t].ravel().astype(np.float32),
                "rh_s2": rh_s2[idx_t].ravel().astype(np.float32),
                "rh_raw": rh_raw[idx_t].ravel().astype(np.float32),
                "wind": wind[idx_t].ravel().astype(np.float32),
                "rain": rain[idx_t].ravel().astype(np.float32),
            }
        )
        fname = out_dir / f"time_slice_{period}.parquet"
        shard.to_parquet(fname, index=False, compression="snappy")
        upload_file_to_minio(str(fname), f"{s3_prefix.rstrip('/')}/ym={period}/{fname.name}")
        total_rows += len(shard)
        total_bytes += fname.stat().st_size

    return {
        "n_days": int(n_days),
        "n_cells": int(n_cells),
        "total_rows": int(total_rows),
        "shards": len(unique_ym),
        "size_mb": round(total_bytes / 1e6, 2),
        "s3_uri": f"s3a://fwi-lake/{s3_prefix.rstrip('/')}/",
    }


def fuse_window(
    tag: str,
    era5_nc: Path,
    cells_df: pd.DataFrame,
    cr2_dates: pd.DatetimeIndex = None,
    pr_cr2: np.ndarray = None,
    tmax_cr2: np.ndarray = None,
    climo_bias: Dict[int, np.ndarray] = None,
) -> Tuple[Dict[str, object], Dict[int, np.ndarray]]:
    """Fuse ARCO-ERA5 with masked CR2MET (or CR2MET climatological orographic bias for post-2021)."""
    import gc
    t0 = time.perf_counter()
    print(f"[STAGE1] Fusing window '{tag}' from {era5_nc.name} ...", flush=True)
    era = xr.open_dataset(era5_nc)
    dates_era = pd.to_datetime(era["time"].values).normalize()
    dst_pts = np.column_stack([cells_df["lat"].values, cells_df["lon"].values])

    era_lats = era["latitude"].values
    era_lons = era["longitude"].values

    t_16 = _bilinear_regrid_series(era["t2m_16utc"].values, era_lats, era_lons, dst_pts)
    td_16 = _bilinear_regrid_series(era["d2m_16utc"].values, era_lats, era_lons, dst_pts)
    tmax_e = _bilinear_regrid_series(era["tmax_era5"].values, era_lats, era_lons, dst_pts)
    u10 = _bilinear_regrid_series(era["u10_16utc"].values, era_lats, era_lons, dst_pts)
    v10 = _bilinear_regrid_series(era["v10_16utc"].values, era_lats, era_lons, dst_pts)
    wind = wind_speed_kmh(u10, v10).astype(np.float32)
    del u10, v10
    tp_e = _bilinear_regrid_series(era["tp_mm"].values, era_lats, era_lons, dst_pts)
    era.close()

    computed_bias: Dict[int, np.ndarray] = {}

    if cr2_dates is not None and pr_cr2 is not None and tmax_cr2 is not None:
        common_dates = dates_era.intersection(cr2_dates)
        idx_e = dates_era.get_indexer(common_dates)
        idx_c = cr2_dates.get_indexer(common_dates)

        t_16 = t_16[idx_e]
        td_16 = td_16[idx_e]
        tmax_e = tmax_e[idx_e]
        wind = wind[idx_e]
        tp_e = tp_e[idx_e]
        pr_c = pr_cr2[idx_c]
        tmax_c = tmax_cr2[idx_c]
        dates = common_dates

        pr_final = np.where(np.isfinite(pr_c), np.clip(pr_c, 0.0, None), np.clip(tp_e, 0.0, None))
        bias_daily = np.where(np.isfinite(tmax_c), tmax_c - tmax_e, 0.0)
        bias_daily = np.clip(bias_daily, -12.0, 12.0)
        t_s2 = (t_16 + bias_daily).astype(np.float32)

        for m in range(1, 13):
            m_mask = dates.month == m
            if np.any(m_mask):
                computed_bias[m] = np.nanmean(bias_daily[m_mask], axis=0).astype(np.float32)

        mean_bias = float(np.nanmean(bias_daily))
        rmse_bias = float(np.sqrt(np.nanmean(bias_daily ** 2)))
        del bias_daily, pr_c, tmax_c, tmax_e, tp_e
    else:
        dates = dates_era
        pr_final = np.clip(tp_e, 0.0, None)
        t_s2 = t_16.copy()
        if climo_bias:
            for t_i, m in enumerate(dates.month):
                if m in climo_bias:
                    t_s2[t_i] = t_16[t_i] + climo_bias[m]
        mean_bias = float(np.nanmean(t_s2 - t_16))
        rmse_bias = float(np.sqrt(np.nanmean((t_s2 - t_16) ** 2)))
        del tmax_e, tp_e

    rh_raw = magnus_tetens_rh(t_16, np.minimum(td_16, t_16)).astype(np.float32)
    rh_s2 = magnus_tetens_rh(t_s2, np.minimum(td_16, t_s2)).astype(np.float32)
    del td_16

    for arr in (t_s2, t_16, rh_s2, rh_raw, wind, pr_final):
        np.nan_to_num(arr, copy=False, nan=0.0)

    out_dir = PROC_ROOT / f"stage1_{tag}"
    info = write_time_major_shards(
        cells_df,
        dates,
        t_s2,
        t_16,
        rh_s2,
        rh_raw,
        wind,
        pr_final,
        out_dir=out_dir,
        s3_prefix=f"stage1/time_major_{tag}",
    )
    info["mean_s2_temp_adjustment_c"] = round(mean_bias, 3)
    info["rms_s2_temp_adjustment_c"] = round(rmse_bias, 3)
    info["fusion_mode"] = "CR2MET+ARCO-ERA5_S2" if cr2_dates is not None else "ARCO-ERA5+CR2MET_Orographic_Climo"
    info["elapsed_sec"] = round(time.perf_counter() - t0, 2)
    print(f"[STAGE1] Window '{tag}' fused: {info['total_rows']:,} rows, mean S2 shift={mean_bias:+.2f}C ({info['elapsed_sec']}s)", flush=True)
    del t_s2, t_16, rh_s2, rh_raw, wind, pr_final
    gc.collect()
    return info, computed_bias


def fuse_cmip6_years(cells_df: pd.DataFrame) -> Dict[str, object]:
    """Regrid real NASA NEX-GDDP-CMIP6 (ACCESS-CM2 SSP5-8.5 2023 & 2050) onto CR2MET 0.05-deg mask."""
    dst_pts = np.column_stack([cells_df["lat"].values, cells_df["lon"].values])
    out_summary = {}
    for year in [2023, 2050]:
        nc_path = RAW_ROOT / "cmip6" / f"cmip6_ACCESS-CM2_ssp585_chile_{year}.nc"
        ds = xr.open_dataset(nc_path)
        dates = pd.to_datetime(ds["time"].values).normalize()
        lats = ds["latitude"].values
        lons = ds["longitude"].values

        tasmax = _bilinear_regrid_series(ds["tasmax"].values, lats, lons, dst_pts)
        hurs = np.clip(_bilinear_regrid_series(ds["hurs"].values, lats, lons, dst_pts), 1.0, 100.0)
        sfcw = np.clip(_bilinear_regrid_series(ds["sfcWind"].values, lats, lons, dst_pts), 0.0, None)
        pr = np.clip(_bilinear_regrid_series(ds["pr"].values, lats, lons, dst_pts), 0.0, None)

        # Approximate noon temperature from tasmax (-2.0C typical noon vs afternoon peak)
        t_noon = (tasmax - 2.0).astype(np.float32)
        for arr in (t_noon, tasmax, hurs, sfcw, pr):
            np.nan_to_num(arr, copy=False, nan=0.0)

        info = write_time_major_shards(
            cells_df,
            dates,
            t_noon,
            tasmax,
            hurs,
            hurs,
            sfcw,
            pr,
            out_dir=PROC_ROOT / f"stage1_cmip6_{year}",
            s3_prefix=f"stage1/time_major_cmip6_{year}",
        )
        out_summary[str(year)] = info
    return out_summary


def fuse_hourly_megafire_windows(cells_df: pd.DataFrame) -> Dict[str, object]:
    """Regrid real hourly ARCO-ERA5 megafire slices (Jan-Feb 2017 & 2023) for Central-South Chile FWI2025."""
    # Focus hourly FWI2025 on the active fire zone (-32S to -41S, Valparaiso to La Araucania)
    fire_cells = cells_df[(cells_df["lat"] <= -32.0) & (cells_df["lat"] >= -41.5)].reset_index(drop=True)
    dst_pts = np.column_stack([fire_cells["lat"].values, fire_cells["lon"].values])
    out_summary = {}

    for tag in ["2017_jf", "2023_jf"]:
        nc_path = RAW_ROOT / "era5" / f"era5_chile_hourly_{tag}.nc"
        ds = xr.open_dataset(nc_path)
        times = pd.to_datetime(ds["time"].values)
        lats = ds["latitude"].values
        lons = ds["longitude"].values

        t_h = _bilinear_regrid_series(ds["t2m_c"].values, lats, lons, dst_pts)
        td_h = _bilinear_regrid_series(ds["d2m_c"].values, lats, lons, dst_pts)
        u_h = _bilinear_regrid_series(ds["u10"].values, lats, lons, dst_pts)
        v_h = _bilinear_regrid_series(ds["v10"].values, lats, lons, dst_pts)
        p_h = np.clip(_bilinear_regrid_series(ds["tp_mm"].values, lats, lons, dst_pts), 0.0, None)

        rh_h = magnus_tetens_rh(t_h, np.minimum(td_h, t_h)).astype(np.float32)
        w_h = wind_speed_kmh(u_h, v_h).astype(np.float32)

        for arr in (t_h, rh_h, w_h, p_h):
            np.nan_to_num(arr, copy=False, nan=0.0)

        out_npz = PROC_ROOT / f"hourly_fused_{tag}.npz"
        out_npz.parent.mkdir(parents=True, exist_ok=True)
        np.savez_compressed(
            out_npz,
            cell_ids=fire_cells["cell_id"].values.astype(np.int32),
            lats=fire_cells["lat"].values.astype(np.float32),
            lons=fire_cells["lon"].values.astype(np.float32),
            times=times.astype("int64").values,
            temp_h=t_h,
            rh_h=rh_h,
            wind_h=w_h,
            rain_h=p_h,
        )
        upload_file_to_minio(str(out_npz), f"stage1/hourly/hourly_fused_{tag}.npz")
        out_summary[tag] = {
            "n_hours": int(len(times)),
            "n_cells": int(len(fire_cells)),
            "total_cell_hours": int(len(times) * len(fire_cells)),
            "size_mb": round(out_npz.stat().st_size / 1e6, 2),
        }
        print(f"[STAGE1] Hourly FWI2025 cube '{tag}': {len(fire_cells):,} cells x {len(times):,} hours ({out_summary[tag]['size_mb']} MB)")

    return out_summary


def main():
    ensure_bucket("fwi-lake")
    PROC_ROOT.mkdir(parents=True, exist_ok=True)
    t_start = time.perf_counter()

    cr2_dir = RAW_ROOT / "cr2met"
    import gc
    cells_df, iy, ix = _extract_mask_from_first_cr2met(cr2_dir)
    cells_meta_path = PROC_ROOT / "chile_cells_h3.parquet"
    cells_df.to_parquet(cells_meta_path, index=False)
    upload_file_to_minio(str(cells_meta_path), "stage1/metadata/chile_cells_h3.parquet")

    summary: Dict[str, object] = {
        "n_active_land_cells": int(len(cells_df)),
        "n_unique_h3_res6": int(cells_df["h3_id"].nunique()),
        "windows": {},
    }

    d_1617, pr_1617, tx_1617 = _open_cr2met_masked_years(cr2_dir, (2016, 2017), iy, ix)
    info_1617, bias_1617 = fuse_window(
        "2016_2017",
        RAW_ROOT / "era5" / "era5_chile_daily_2016_2017.nc",
        cells_df,
        cr2_dates=d_1617,
        pr_cr2=pr_1617,
        tmax_cr2=tx_1617,
    )
    summary["windows"]["2016_2017"] = info_1617
    del d_1617, pr_1617, tx_1617
    gc.collect()

    d_2021, pr_2021, tx_2021 = _open_cr2met_masked_years(cr2_dir, (2021,), iy, ix)
    info_2021, bias_2021 = fuse_window(
        "2020_2021",
        RAW_ROOT / "era5" / "era5_chile_daily_2020_2021.nc",
        cells_df,
        cr2_dates=d_2021,
        pr_cr2=pr_2021,
        tmax_cr2=tx_2021,
    )
    summary["windows"]["2020_2021"] = info_2021
    del d_2021, pr_2021, tx_2021
    gc.collect()

    climo_bias: Dict[int, np.ndarray] = {}
    for m in range(1, 13):
        arrs = [b[m] for b in (bias_1617, bias_2021) if m in b]
        if arrs:
            climo_bias[m] = np.mean(arrs, axis=0).astype(np.float32)

    info_2223, _ = fuse_window(
        "2022_2023",
        RAW_ROOT / "era5" / "era5_chile_daily_2022_2023.nc",
        cells_df,
        climo_bias=climo_bias,
    )
    summary["windows"]["2022_2023"] = info_2223

    summary["cmip6"] = fuse_cmip6_years(cells_df)
    summary["hourly_fwi2025"] = fuse_hourly_megafire_windows(cells_df)
    summary["total_elapsed_sec"] = round(time.perf_counter() - t_start, 2)

    out_json = Path("/workspace/results/metrics/stage1_fusion_summary.json")
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(summary, indent=2))
    print(f"[STAGE1] Complete in {summary['total_elapsed_sec']}s -> {out_json}")


if __name__ == "__main__":
    main()
