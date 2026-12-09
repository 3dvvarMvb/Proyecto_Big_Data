"""
Generate controlled, physically grounded spatio-temporal scaling tiers in MinIO
from the real fused 2016-2017 Chilean climate dataset (39,702 active cells x 731 days)
for COST (McSherry 2015), Strong Scaling (N=1..8), and out-of-core benchmarking.

Tiers (written symmetrically as Spatial-First Parquet ZSTD AND Spatial-Chunked Zarr):
  - S1_2yr  (Real 2-yr Chile, 1x):    39,702 cells x   731 days (29.0M cell-days,  1.86 GB raw f64)
  - S2_6yr  (6-yr equiv., 3x):        39,702 cells x 2,193 days (87.1M cell-days,  5.57 GB raw f64)
  - S3_14yr (14-yr / Multi-GCM, 7x):  39,702 cells x 5,117 days (203.2M cell-days, 13.00 GB raw f64)

Note: Temporary MinIO prefix `bench_tiers/` is purged automatically after benchmarks complete
to satisfy the compact 4-6 GiB final disk footprint policy.
"""

import json
import os
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import xarray as xr

from common.s3_utils import (
    ensure_bucket,
    get_prefix_size_bytes,
    get_storage_options,
    upload_file_to_minio,
)


TIERS = {
    "S1_2yr": 1,     # 39,702 x   731 =  29.0M cell-days
    "S2_6yr": 3,     # 39,702 x 2,193 =  87.1M cell-days
    "S3_14yr": 7,    # 39,702 x 5,117 = 203.2M cell-days (~13.0 GB raw float64 working set)
}


def build_tier(npz_path: Path, tier_name: str, repeat_factor: int, num_buckets: int = 16) -> dict:
    t0 = time.perf_counter()
    data = np.load(npz_path)
    temp_base = data["temp"]      # (N_c, T_base) float32
    rh_base = data["rh"]
    wind_base = data["wind"]
    rain_base = data["rain"]
    lats = data["lats"]
    months_base = data["months"]
    cell_ids = data["cell_ids"]

    n_c, t_base = temp_base.shape
    t_total = t_base * repeat_factor
    total_rows = n_c * t_total
    print(f"[TIERS] Building {tier_name}: {n_c:,} cells x {t_total:,} days = {total_rows:,} cell-days (repeat={repeat_factor}x)...")

    # 1. Write Spatial-First Parquet ZSTD buckets directly (16 contiguous cell buckets, sorted by cell_id, date_idx)
    #    Doing this chunk-by-chunk keeps driver RAM tiny (< 400 MB) even for 190M rows!
    tmp_dir = Path(f"/tmp/tier_{tier_name}")
    tmp_dir.mkdir(parents=True, exist_ok=True)
    bucket_bounds = np.linspace(0, n_c, num_buckets + 1, dtype=int)
    months_rep = np.tile(months_base, repeat_factor).astype(np.int16)
    date_idx_rep = np.arange(t_total, dtype=np.int32)

    for b in range(num_buckets):
        c0, c1 = int(bucket_bounds[b]), int(bucket_bounds[b + 1])
        m_c = c1 - c0
        # Build tiled arrays for this spatial bucket only (m_c ~ 1250 cells -> tiny RAM!)
        t_b = np.tile(temp_base[c0:c1], (1, repeat_factor)).ravel()
        rh_b = np.tile(rh_base[c0:c1], (1, repeat_factor)).ravel()
        w_b = np.tile(wind_base[c0:c1], (1, repeat_factor)).ravel()
        p_b = np.tile(rain_base[c0:c1], (1, repeat_factor)).ravel()

        tbl = pa.table(
            {
                "cell_id": pa.array(np.repeat(cell_ids[c0:c1], t_total), type=pa.int32()),
                "date_int": pa.array(np.tile(date_idx_rep, m_c), type=pa.int32()),
                "month": pa.array(np.tile(months_rep, m_c), type=pa.int16()),
                "lat": pa.array(np.repeat(lats[c0:c1], t_total), type=pa.float32()),
                "temp_s2": pa.array(t_b, type=pa.float32()),
                "rh_s2": pa.array(rh_b, type=pa.float32()),
                "wind": pa.array(w_b, type=pa.float32()),
                "rain": pa.array(p_b, type=pa.float32()),
            }
        )
        local_pq = tmp_dir / f"part-{b:03d}.parquet"
        pq.write_table(tbl, local_pq, compression="zstd")
        upload_file_to_minio(str(local_pq), f"bench_tiers/{tier_name}_parquet/part-{b:03d}.parquet")
        local_pq.unlink()

    pq_bytes = get_prefix_size_bytes(f"bench_tiers/{tier_name}_parquet/")

    # 2. Write symmetric Spatial-Chunked Zarr on MinIO for Dask B2 (same 16 spatial chunks!)
    #    Write region-by-region to keep RAM bounded below 500 MB even for S3!
    import zarr
    import s3fs

    storage_opts = get_storage_options()
    s3 = s3fs.S3FileSystem(
        key=storage_opts["key"],
        secret=storage_opts["secret"],
        client_kwargs=storage_opts["client_kwargs"],
    )
    zarr_path = f"fwi-lake/bench_tiers/{tier_name}.zarr"
    if s3.exists(zarr_path):
        s3.rm(zarr_path, recursive=True)

    store = s3fs.S3Map(root=zarr_path, s3=s3, check=False)
    root = zarr.group(store=store, overwrite=True)

    chunk_c = int(np.ceil(n_c / num_buckets))
    compressor = zarr.Blosc(cname="zstd", clevel=3, shuffle=zarr.Blosc.BITSHUFFLE)

    z_temp = root.zeros("temp", shape=(n_c, t_total), chunks=(chunk_c, t_total), dtype="float32", compressor=compressor)
    z_rh = root.zeros("rh", shape=(n_c, t_total), chunks=(chunk_c, t_total), dtype="float32", compressor=compressor)
    z_wind = root.zeros("wind", shape=(n_c, t_total), chunks=(chunk_c, t_total), dtype="float32", compressor=compressor)
    z_rain = root.zeros("rain", shape=(n_c, t_total), chunks=(chunk_c, t_total), dtype="float32", compressor=compressor)
    z_lat = root.array("lat", data=lats.astype(np.float32), chunks=(n_c,))
    z_month = root.array("month", data=months_rep.astype(np.int32), chunks=(t_total,))
    z_cell = root.array("cell", data=cell_ids.astype(np.int32), chunks=(n_c,))
    z_time = root.array("time", data=date_idx_rep.astype(np.int32), chunks=(t_total,))

    z_temp.attrs["_ARRAY_DIMENSIONS"] = ["cell", "time"]
    z_rh.attrs["_ARRAY_DIMENSIONS"] = ["cell", "time"]
    z_wind.attrs["_ARRAY_DIMENSIONS"] = ["cell", "time"]
    z_rain.attrs["_ARRAY_DIMENSIONS"] = ["cell", "time"]
    z_lat.attrs["_ARRAY_DIMENSIONS"] = ["cell"]
    z_month.attrs["_ARRAY_DIMENSIONS"] = ["time"]
    z_cell.attrs["_ARRAY_DIMENSIONS"] = ["cell"]
    z_time.attrs["_ARRAY_DIMENSIONS"] = ["time"]

    for c0 in range(0, n_c, chunk_c):
        c1 = min(n_c, c0 + chunk_c)
        z_temp[c0:c1, :] = np.tile(temp_base[c0:c1], (1, repeat_factor))
        z_rh[c0:c1, :] = np.tile(rh_base[c0:c1], (1, repeat_factor))
        z_wind[c0:c1, :] = np.tile(wind_base[c0:c1], (1, repeat_factor))
        z_rain[c0:c1, :] = np.tile(rain_base[c0:c1], (1, repeat_factor))

    zarr.consolidate_metadata(store)
    zarr_bytes = get_prefix_size_bytes(f"bench_tiers/{tier_name}.zarr/")

    res = {
        "tier": tier_name,
        "repeat_factor": repeat_factor,
        "n_cells": int(n_c),
        "n_days": int(t_total),
        "cell_days": int(total_rows),
        "uncompressed_f64_working_set_gb": round((total_rows * 8 * 8) / 1e9, 2),
        "parquet_zstd_mb": round(pq_bytes / 1e6, 2),
        "zarr_zstd_mb": round(zarr_bytes / 1e6, 2),
        "build_sec": round(time.perf_counter() - t0, 2),
    }
    print(
        f"[TIERS] Built {tier_name}: Parquet={res['parquet_zstd_mb']} MB, "
        f"Zarr={res['zarr_zstd_mb']} MB, f64 working set={res['uncompressed_f64_working_set_gb']} GB ({res['build_sec']}s)"
    )
    return res


def main():
    ensure_bucket("fwi-lake")
    npz_path = Path("/workspace/data/processed/fwi_inputs_2016_2017_cell_major.npz")
    summary = {}
    for tier_name, rep in TIERS.items():
        summary[tier_name] = build_tier(npz_path, tier_name, rep, num_buckets=48)

    out_json = Path("/workspace/results/metrics/scale_tiers_summary.json")
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(summary, indent=2))
    print(f"[TIERS] Saved tier manifest -> {out_json}")


if __name__ == "__main__":
    main()
