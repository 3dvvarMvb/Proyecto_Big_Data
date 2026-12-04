"""
Download real, verified, zero-API-key public datasets for Chile FWI estimation while
strictly respecting local disk budgets (< 1.5 GiB raw footprint):

1. CR2MET v2.5 (Zenodo 10.5281/zenodo.7529682):
   Selective extraction of target years (2016-2017 & 2020-2021) via HTTP 206 Range
   requests (remotezip) to avoid downloading 9.3 GB / unpacking 32 GB.
2. Google Cloud ARCO-ERA5 (gs://gcp-public-data-arco-era5):
   Anonymous Zarr streaming over Chile bounding box (-56.5..-17.0, 283.5..294.5):
   - Daily noon (16:00 UTC) + daily Tmax + daily rainfall for 2016-2017, 2020-2021, 2022-2023.
   - Hourly 24h/day slices for Jan-Feb 2017 ("Tormenta de Fuego") & Jan-Feb 2023 (Megafires)
     for Hourly FWI2025 evaluation.
3. NASA NEX-GDDP-CMIP6 (AWS S3 anonymous, ACCESS-CM2 SSP5-8.5):
   Chile bounding box subsets for 2023 (present) and 2050 (mid-century projection).
4. NASA FIRMS VIIRS-SNPP Chile Annual Archives (2017, 2021, 2023):
   Official satellite active fire detections for Apache Sedona spatial join & ROC-AUC.
"""

import json
import os
import re
import time
import urllib.request
from pathlib import Path
from typing import Dict, List

import numpy as np
import pandas as pd
import xarray as xr
import gcsfs
import s3fs
from remotezip import RemoteZip

from common.s3_utils import ensure_bucket, upload_dir_to_minio


RAW_ROOT = Path(os.environ.get("FWI_DATA_RAW", "/workspace/data/raw"))
CHILE_LAT_MIN, CHILE_LAT_MAX = -56.5, -17.0
CHILE_LON_MIN_180, CHILE_LON_MAX_180 = -76.5, -65.5
CHILE_LON_MIN_360, CHILE_LON_MAX_360 = 283.5, 294.5

ZENODO_PR_URL = "https://zenodo.org/records/7529682/files/CR2MET_pr_v2.5.zip"
ZENODO_TXN_URL = "https://zenodo.org/records/7529682/files/CR2MET_txn_v2.5.zip"
ARCO_ERA5_STORE = "gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3"
ARCO_ERA5_CO_STORE = "gcp-public-data-arco-era5/co/single-level-reanalysis.zarr"


def download_firms_chile(out_dir: Path) -> Dict[str, int]:
    """Download official NASA FIRMS VIIRS-SNPP annual Chile active fire archives."""
    out_dir.mkdir(parents=True, exist_ok=True)
    summary: Dict[str, int] = {}
    for year in [2017, 2021, 2023]:
        dest = out_dir / f"viirs-snpp_{year}_Chile.csv"
        url = f"https://firms.modaps.eosdis.nasa.gov/data/country/viirs-snpp/{year}/viirs-snpp_{year}_Chile.csv"
        if not dest.exists() or dest.stat().st_size < 1000:
            print(f"[FIRMS] Downloading {url} ...")
            urllib.request.urlretrieve(url, dest)
        df = pd.read_csv(dest)
        summary[f"viirs_{year}_rows"] = int(len(df))
        print(f"[FIRMS] {dest.name}: {len(df):,} detections ({dest.stat().st_size / 1e6:.2f} MB)")
    return summary


def download_cr2met_selective(out_dir: Path, target_years: List[int]) -> Dict[str, object]:
    """
    Use HTTP 206 Range requests (RemoteZip) to extract ONLY target years from Zenodo CR2MET v2.5.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    year_regex = re.compile(r"(" + "|".join(str(y) for y in target_years) + r")")
    summary: Dict[str, object] = {"pr_files": [], "txn_files": [], "total_mb": 0.0}

    existing_pr = sorted(out_dir.glob("*pr*.nc"))
    existing_txn = sorted(out_dir.glob("*tmin_tmax*.nc"))
    if len(existing_pr) >= 12 * len(target_years) and len(existing_txn) >= 12 * len(target_years):
        total_mb = sum(p.stat().st_size for p in existing_pr + existing_txn) / 1e6
        print(f"[CR2MET] All {len(existing_pr)} pr + {len(existing_txn)} txn files already cached ({total_mb:.1f} MB). Skipping Zenodo fetch.")
        return {
            "pr_files": [{"file": p.name, "size_mb": round(p.stat().st_size / 1e6, 2)} for p in existing_pr],
            "txn_files": [{"file": p.name, "size_mb": round(p.stat().st_size / 1e6, 2)} for p in existing_txn],
            "total_mb": round(total_mb, 2),
        }

    for label, url in [("pr", ZENODO_PR_URL), ("txn", ZENODO_TXN_URL)]:
        print(f"[CR2MET] Inspecting remote ZIP index for {label} via HTTP Range...")
        with RemoteZip(url) as rz:
            all_names = [n for n in rz.namelist() if n.endswith(".nc")]
            print(f"[CR2MET] {label}: {len(all_names)} NetCDF members in archive (sample: {all_names[:3]})")
            matched = [n for n in all_names if year_regex.search(os.path.basename(n))]
            if not matched:
                # Fallback if archive bundles multi-year spans (e.g. 2010_2021)
                matched = [n for n in all_names if any(k in n for k in ["2010", "2015", "2016", "2020", "1960_2021"])]
            print(f"[CR2MET] {label}: extracting {len(matched)} selected member(s) for years {target_years}...")
            for member in matched:
                fname = os.path.basename(member)
                dest = out_dir / fname
                if not dest.exists() or dest.stat().st_size < 1000:
                    with rz.open(member) as src, open(dest, "wb") as dst:
                        while True:
                            chunk = src.read(1024 * 1024)
                            if not chunk:
                                break
                            dst.write(chunk)
                size_mb = dest.stat().st_size / 1e6
                summary[f"{label}_files"].append({"file": fname, "size_mb": round(size_mb, 2)})
                summary["total_mb"] = round(float(summary["total_mb"]) + size_mb, 2)
                print(f"[CR2MET]   -> {fname} ({size_mb:.2f} MB)")

    return summary


def download_arco_era5_chile(out_dir: Path) -> Dict[str, object]:
    """
    Stream Chile bounding-box slices directly from Google Cloud ARCO-ERA5 public Zarr
    (zero API key) in memory-bounded monthly / 3-day mini-batches to avoid OOM from
    ARCO-ERA5's global [1, 721, 1440] time-major chunking (140x spatial read amplification).
    """
    import gc

    out_dir.mkdir(parents=True, exist_ok=True)
    fs = gcsfs.GCSFileSystem(token="anon")
    summary: Dict[str, object] = {"files": []}

    print(f"[ARCO-ERA5] Opening public GCS Zarr store: gs://{ARCO_ERA5_STORE} ...")
    mapper = fs.get_mapper(ARCO_ERA5_STORE)
    ds = xr.open_zarr(mapper, consolidated=True)

    ds_cl = ds[
        [
            "2m_temperature",
            "2m_dewpoint_temperature",
            "10m_u_component_of_wind",
            "10m_v_component_of_wind",
            "total_precipitation",
        ]
    ].sel(
        latitude=slice(CHILE_LAT_MAX, CHILE_LAT_MIN),
        longitude=slice(CHILE_LON_MIN_360, CHILE_LON_MAX_360),
    )
    lats = ds_cl["latitude"].values.astype(np.float32)
    lons_180 = (ds_cl["longitude"].values - 360.0).astype(np.float32)

    # 1. Daily windows streamed month-by-month (< 200 MB RAM peak per batch)
    #    - 2016_2017: full 2-year continuous window (CR2MET + ARCO-ERA5 S2 + Halo + 2017 fires)
    #    - 2020_2021: full 2021 year (latest CR2MET v2.5 year + FIRMS 2021)
    #    - 2022_2023: full Chilean hydrological fire-year May 2022 - Apr 2023 (245d winter spin-up + Feb 2023 megafires)
    daily_windows = [
        ("2016_2017", "2016-01-01", "2017-12-31", False),
        ("2020_2021", "2021-01-01", "2021-12-31", False),
        ("2022_2023", "2022-05-01", "2023-04-30", True),
    ]
    for tag, start_date, end_date, need_era5_rain in daily_windows:
        dest = out_dir / f"era5_chile_daily_{tag}.nc"
        if dest.exists() and dest.stat().st_size > 100_000:
            sz = dest.stat().st_size / 1e6
            print(f"[ARCO-ERA5] Cached {dest.name} ({sz:.2f} MB)")
            summary["files"].append({"file": dest.name, "size_mb": round(sz, 2)})
            continue

        t0 = time.perf_counter()
        print(f"[ARCO-ERA5] Streaming daily Chile window {tag} ({start_date}..{end_date}) month-by-month...")
        month_starts = pd.date_range(start_date, end_date, freq="MS")
        chunks_dates, chunks_t16, chunks_td16, chunks_tmax, chunks_u, chunks_v, chunks_p = [], [], [], [], [], [], []

        for ms in month_starts:
            me = (ms + pd.offsets.MonthEnd(0)).strftime("%Y-%m-%d")
            ms_str = ms.strftime("%Y-%m-%d")
            sub = ds_cl.sel(time=slice(ms_str, me))
            hrs = sub["time"].dt.hour

            sub16 = sub[["2m_temperature", "2m_dewpoint_temperature", "10m_u_component_of_wind", "10m_v_component_of_wind"]].sel(
                time=(hrs == 16)
            ).load()
            sub19_t = sub["2m_temperature"].sel(time=(hrs == 19)).load()

            d_idx = pd.to_datetime(sub16["time"].values).normalize()
            t16 = (sub16["2m_temperature"].values - 273.15).astype(np.float32)
            td16 = (sub16["2m_dewpoint_temperature"].values - 273.15).astype(np.float32)
            u10 = sub16["10m_u_component_of_wind"].values.astype(np.float32)
            v10 = sub16["10m_v_component_of_wind"].values.astype(np.float32)
            t19 = (sub19_t.values - 273.15).astype(np.float32)
            n_m = min(len(d_idx), len(t19))
            tmax_e = np.maximum(t16[:n_m], t19[:n_m]).astype(np.float32)

            if need_era5_rain:
                sub_p = sub["total_precipitation"].sel(time=hrs.isin([4, 10, 16, 22])).load()
                p_day = np.clip(sub_p.resample(time="1D").sum().values[:n_m] * 6.0 * 1000.0, 0.0, None).astype(np.float32)
                del sub_p
            else:
                # CR2MET supplies exact 0.05-deg precipitation; store 16 UTC fallback only
                sub_p16 = sub["total_precipitation"].sel(time=(hrs == 16)).load()
                p_day = np.clip(sub_p16.values[:n_m] * 24.0 * 1000.0, 0.0, None).astype(np.float32)
                del sub_p16

            chunks_dates.append(d_idx[:n_m])
            chunks_t16.append(t16[:n_m])
            chunks_td16.append(td16[:n_m])
            chunks_tmax.append(tmax_e)
            chunks_u.append(u10[:n_m])
            chunks_v.append(v10[:n_m])
            chunks_p.append(p_day)
            del sub16, sub19_t
            gc.collect()
            print(f"[ARCO-ERA5]   {tag} month {ms_str[:7]} done ({time.perf_counter() - t0:.1f}s elapsed)")

        out_ds = xr.Dataset(
            data_vars={
                "t2m_16utc": (("time", "latitude", "longitude"), np.concatenate(chunks_t16, axis=0)),
                "d2m_16utc": (("time", "latitude", "longitude"), np.concatenate(chunks_td16, axis=0)),
                "tmax_era5": (("time", "latitude", "longitude"), np.concatenate(chunks_tmax, axis=0)),
                "u10_16utc": (("time", "latitude", "longitude"), np.concatenate(chunks_u, axis=0)),
                "v10_16utc": (("time", "latitude", "longitude"), np.concatenate(chunks_v, axis=0)),
                "tp_mm": (("time", "latitude", "longitude"), np.concatenate(chunks_p, axis=0)),
            },
            coords={
                "time": np.concatenate([d.values for d in chunks_dates]),
                "latitude": lats,
                "longitude": lons_180,
            },
            attrs={
                "source": f"gs://{ARCO_ERA5_STORE}",
                "description": "Real ARCO-ERA5 Chile daily noon (16:00 UTC) + Tmax proxy + rainfall",
            },
        )
        out_ds.to_netcdf(dest, encoding={v: {"zlib": True, "complevel": 4} for v in out_ds.data_vars})
        sz = dest.stat().st_size / 1e6
        print(f"[ARCO-ERA5] Saved {dest.name} ({sz:.2f} MB) in {time.perf_counter() - t0:.1f}s")
        summary["files"].append({"file": dest.name, "size_mb": round(sz, 2)})

    # 2. True Hourly slices (15 peak megafire days x 24h = 360 hours each) streamed 3 days at a time
    hourly_windows = [
        ("2017_jf", "2017-01-18", "2017-02-01"),
        ("2023_jf", "2023-01-28", "2023-02-11"),
    ]
    for tag, start_date, end_date in hourly_windows:
        dest = out_dir / f"era5_chile_hourly_{tag}.nc"
        if dest.exists() and dest.stat().st_size > 100_000:
            sz = dest.stat().st_size / 1e6
            print(f"[ARCO-ERA5] Cached {dest.name} ({sz:.2f} MB)")
            summary["files"].append({"file": dest.name, "size_mb": round(sz, 2)})
            continue

        t0 = time.perf_counter()
        print(f"[ARCO-ERA5] Streaming hourly Chile megafire peak {tag} ({start_date}..{end_date}) in 3-day chunks...")
        days_range = pd.date_range(start_date, end_date, freq="D")
        t_list, t2m_l, d2m_l, u_l, v_l, p_l = [], [], [], [], [], []
        for i in range(0, len(days_range), 3):
            d0 = days_range[i].strftime("%Y-%m-%d")
            d1 = days_range[min(i + 2, len(days_range) - 1)].strftime("%Y-%m-%d")
            sub_h = ds_cl.sel(time=slice(d0, d1)).load()
            t_list.append(sub_h["time"].values)
            t2m_l.append((sub_h["2m_temperature"].values - 273.15).astype(np.float32))
            d2m_l.append((sub_h["2m_dewpoint_temperature"].values - 273.15).astype(np.float32))
            u_l.append(sub_h["10m_u_component_of_wind"].values.astype(np.float32))
            v_l.append(sub_h["10m_v_component_of_wind"].values.astype(np.float32))
            p_l.append(np.clip(sub_h["total_precipitation"].values * 1000.0, 0.0, None).astype(np.float32))
            del sub_h
            gc.collect()
            print(f"[ARCO-ERA5]   hourly {tag} {d0}..{d1} done ({time.perf_counter() - t0:.1f}s)")

        out_h = xr.Dataset(
            data_vars={
                "t2m_c": (("time", "latitude", "longitude"), np.concatenate(t2m_l, axis=0)),
                "d2m_c": (("time", "latitude", "longitude"), np.concatenate(d2m_l, axis=0)),
                "u10": (("time", "latitude", "longitude"), np.concatenate(u_l, axis=0)),
                "v10": (("time", "latitude", "longitude"), np.concatenate(v_l, axis=0)),
                "tp_mm": (("time", "latitude", "longitude"), np.concatenate(p_l, axis=0)),
            },
            coords={
                "time": np.concatenate(t_list),
                "latitude": lats,
                "longitude": lons_180,
            },
            attrs={
                "source": f"gs://{ARCO_ERA5_STORE}",
                "description": f"Real hourly ARCO-ERA5 Chile megafire peak {tag} for FWI2025",
            },
        )
        out_h.to_netcdf(dest, encoding={v: {"zlib": True, "complevel": 4} for v in out_h.data_vars})
        sz = dest.stat().st_size / 1e6
        print(f"[ARCO-ERA5] Saved {dest.name} ({sz:.2f} MB) in {time.perf_counter() - t0:.1f}s")
        summary["files"].append({"file": dest.name, "size_mb": round(sz, 2)})

    return summary


def download_nex_gddp_cmip6_chile(out_dir: Path) -> Dict[str, object]:
    """
    Stream Chile bounding box subsets from public AWS S3 NASA NEX-GDDP-CMIP6
    (ACCESS-CM2, ssp585, years 2023 & 2050) without keeping global 250 MB files on disk.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    fs = s3fs.S3FileSystem(anon=True)
    model = "ACCESS-CM2"
    scenario = "ssp585"
    member = "r1i1p1f1"
    variables = ["tasmax", "hurs", "sfcWind", "pr"]
    summary: Dict[str, object] = {"files": []}

    for year in [2023, 2050]:
        dest = out_dir / f"cmip6_{model}_{scenario}_chile_{year}.nc"
        if dest.exists() and dest.stat().st_size > 50_000:
            sz = dest.stat().st_size / 1e6
            print(f"[CMIP6] Cached {dest.name} ({sz:.2f} MB)")
            summary["files"].append({"file": dest.name, "size_mb": round(sz, 2)})
            continue

        t0 = time.perf_counter()
        print(f"[CMIP6] Fetching {model} {scenario} year {year} (Chile subset via anonymous S3)...")
        data_vars = {}
        coords_ref = None
        for var in variables:
            prefix = f"nex-gddp-cmip6/NEX-GDDP-CMIP6/{model}/{scenario}/{member}/{var}/"
            candidates = sorted([p for p in fs.ls(prefix) if f"_{year}" in os.path.basename(p) and p.endswith(".nc")])
            if not candidates:
                raise FileNotFoundError(f"No CMIP6 file found for {var} {year} in {prefix}")
            # Prefer v2.0 if present, otherwise standard file
            s3_path = candidates[-1]
            tmp_nc = out_dir / f"_tmp_{var}_{year}.nc"
            fs.get(s3_path, str(tmp_nc))
            try:
                with xr.open_dataset(tmp_nc) as ds:
                    sub = ds[var].sel(
                        lat=slice(CHILE_LAT_MIN, CHILE_LAT_MAX),
                        lon=slice(CHILE_LON_MIN_360, CHILE_LON_MAX_360),
                    ).load()
                    vals = sub.values.astype(np.float32)
                    if var == "tasmax":
                        vals = vals - 273.15  # K -> C
                    elif var == "pr":
                        vals = np.clip(vals * 86400.0, 0.0, None)  # kg m-2 s-1 -> mm/day
                    elif var == "sfcWind":
                        vals = np.clip(vals * 3.6, 0.0, None)  # m/s -> km/h
                    elif var == "hurs":
                        vals = np.clip(vals, 1.0, 100.0)
                    data_vars[var] = (("time", "latitude", "longitude"), vals)
                    if coords_ref is None:
                        time_vals = pd.date_range(f"{year}-01-01", periods=vals.shape[0], freq="D")
                        coords_ref = {
                            "time": time_vals,
                            "latitude": sub["lat"].values.astype(np.float32),
                            "longitude": (sub["lon"].values - 360.0).astype(np.float32),
                        }
            finally:
                if tmp_nc.exists():
                    tmp_nc.unlink()

        out_ds = xr.Dataset(
            data_vars=data_vars,
            coords=coords_ref,
            attrs={
                "source": f"s3://nex-gddp-cmip6/NEX-GDDP-CMIP6/{model}/{scenario}/{member}/",
                "model": model,
                "scenario": scenario,
                "year": year,
            },
        )
        out_ds.to_netcdf(dest, encoding={v: {"zlib": True, "complevel": 4} for v in out_ds.data_vars})
        sz = dest.stat().st_size / 1e6
        print(f"[CMIP6] Saved {dest.name} ({sz:.2f} MB) in {time.perf_counter() - t0:.1f}s")
        summary["files"].append({"file": dest.name, "size_mb": round(sz, 2)})

    return summary


def main():
    RAW_ROOT.mkdir(parents=True, exist_ok=True)
    t_start = time.perf_counter()
    manifest = {"timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}

    manifest["firms"] = download_firms_chile(RAW_ROOT / "firms")
    manifest["cr2met"] = download_cr2met_selective(RAW_ROOT / "cr2met", target_years=[2016, 2017, 2020, 2021])
    manifest["arco_era5"] = download_arco_era5_chile(RAW_ROOT / "era5")
    manifest["cmip6"] = download_nex_gddp_cmip6_chile(RAW_ROOT / "cmip6")

    # Upload all compact real raw files to MinIO S3
    if os.environ.get("SKIP_MINIO_UPLOAD", "0") != "1":
        print("[MINIO] Uploading real raw datasets to s3a://fwi-lake/raw/ ...")
        ensure_bucket("fwi-lake")
        n_uploaded = upload_dir_to_minio(str(RAW_ROOT), "raw", bucket="fwi-lake")
        manifest["minio_raw_objects"] = n_uploaded
        print(f"[MINIO] Uploaded {n_uploaded} raw objects to s3a://fwi-lake/raw/")

    manifest["elapsed_sec"] = round(time.perf_counter() - t_start, 2)
    out_manifest = Path("/workspace/results/metrics/ingest_manifest.json")
    out_manifest.parent.mkdir(parents=True, exist_ok=True)
    out_manifest.write_text(json.dumps(manifest, indent=2))
    print(f"[INGEST] Completed real data ingestion in {manifest['elapsed_sec']}s -> {out_manifest}")


if __name__ == "__main__":
    main()
