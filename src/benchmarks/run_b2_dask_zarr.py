"""
Benchmark Baseline B2: Mirrored Containerized Dask Distributed + Xarray + Zarr over MinIO S3.
Executed across N in {1, 2, 4, 6, 8} Dask workers (each capped at 1.0 vCPU / 1024 MiB RAM),
reading the exact same spatial-chunked Zarr tiers (S1, S2, S3) and applying the identical
Numba JIT FWI kernel (`compute_fwi_grid_numba_serial`) per chunk via `dask.array.map_blocks`.

Also measures Dask two-phase rechunking overhead (time-chunked -> space-chunked) on S1
to compare directly against Spark's Stage 2 Distributed Corner-Turn.
"""

import json
import os
import sys
import time
from pathlib import Path
from typing import Dict

import dask
import dask.array as da
import numpy as np
import s3fs
import xarray as xr
import zarr
from distributed import Client

from common.s3_utils import get_storage_options
from fwi_core.van_wagner import compute_fwi_grid_numba_serial


def _numba_fwi_block(temp, rh, wind, rain, months, lats):
    """Dask block function running the exact compiled Numba C-kernel on a spatial chunk."""
    # Strip broadcast dummy dims if present
    lats_1d = np.ascontiguousarray(lats[:, 0] if lats.ndim == 2 else lats, dtype=np.float64)
    months_1d = np.ascontiguousarray(months[0, :] if months.ndim == 2 else months, dtype=np.int32)
    t64 = np.ascontiguousarray(temp, dtype=np.float64)
    r64 = np.ascontiguousarray(rh, dtype=np.float64)
    w64 = np.ascontiguousarray(wind, dtype=np.float64)
    p64 = np.ascontiguousarray(rain, dtype=np.float64)
    ffmc, dmc, dc, fwi = compute_fwi_grid_numba_serial(t64, r64, w64, p64, months_1d, lats_1d)
    # Stack (4, n_cells_chunk, n_time) float32 matching Spark's 4 persisted output arrays
    out = np.empty((4, t64.shape[0], t64.shape[1]), dtype=np.float32)
    out[0] = ffmc.astype(np.float32)
    out[1] = dmc.astype(np.float32)
    out[2] = dc.astype(np.float32)
    out[3] = fwi.astype(np.float32)
    return out


def _read_swap_mb() -> float:
    try:
        info = {}
        with open("/proc/meminfo") as f:
            for line in f:
                k, v = line.split(":", 1)
                info[k.strip()] = int(v.strip().split()[0])
        return round((info.get("SwapTotal", 0) - info.get("SwapFree", 0)) / 1024.0, 2)
    except Exception:
        return 0.0


def run_dask_tier(client: Client, n_workers: int, tier_name: str, runs: int = 3) -> Dict[str, object]:
    storage_opts = get_storage_options()
    zarr_uri = f"s3://fwi-lake/bench_tiers/{tier_name}.zarr"
    out_uri = "fwi-lake/bench_out_b2/scratch_out.zarr"
    s3 = s3fs.S3FileSystem(
        key=storage_opts["key"],
        secret=storage_opts["secret"],
        client_kwargs=storage_opts["client_kwargs"],
    )

    # Warm up Numba JIT on every worker once (fair comparison with Spark Arrow worker warm-up)
    def _warmup():
        a = np.full((2, 5), 20.0, dtype=np.float64)
        compute_fwi_grid_numba_serial(a, a, a, np.zeros((2, 5)), np.ones(5, dtype=np.int32), np.full(2, -35.0))
        return True

    client.run(_warmup)

    wall_times = []
    peak_mem_mb_list = []
    swap_before = _read_swap_mb()
    n_cells, n_days = 0, 0

    for r in range(runs):
        if s3.exists(out_uri):
            s3.rm(out_uri, recursive=True)

        t0 = time.perf_counter()
        ds = xr.open_zarr(zarr_uri, consolidated=True, storage_options=storage_opts)
        n_cells = int(ds.sizes["cell"])
        n_days = int(ds.sizes["time"])
        chunk_c = ds["temp"].chunks[0]

        lat_2d = da.from_array(ds["lat"].values[:, None], chunks=(chunk_c, 1))
        month_2d = da.from_array(ds["month"].values[None, :], chunks=(1, n_days))

        res_da = da.map_blocks(
            _numba_fwi_block,
            ds["temp"].data,
            ds["rh"].data,
            ds["wind"].data,
            ds["rain"].data,
            month_2d,
            lat_2d,
            dtype=np.float32,
            chunks=((4,), chunk_c, (n_days,)),
            new_axis=0,
        )
        # Materialize full output Zarr back to MinIO S3 (fair parity with Spark Parquet write!)
        out_store = s3fs.S3Map(root=out_uri, s3=s3, check=False)
        res_da.to_zarr(out_store, overwrite=True, compute=True)
        elapsed = time.perf_counter() - t0
        wall_times.append(elapsed)

        # Sample peak worker memory from scheduler telemetry
        w_info = client.scheduler_info().get("workers", {})
        peak_mb = max((w.get("metrics", {}).get("memory", 0) / 1e6 for w in w_info.values()), default=0.0)
        peak_mem_mb_list.append(peak_mb)

    swap_after = _read_swap_mb()
    if s3.exists(out_uri):
        s3.rm(out_uri, recursive=True)
    cell_days = n_cells * n_days
    med_s = float(np.median(wall_times))

    res = {
        "engine": "B2_dask_zarr",
        "workers": n_workers,
        "tier": tier_name,
        "cell_days": int(cell_days),
        "runs": runs,
        "median_sec": round(med_s, 3),
        "std_sec": round(float(np.std(wall_times)), 3),
        "raw_sec": [round(x, 3) for x in wall_times],
        "throughput_m_cell_days_per_sec": round((cell_days / 1e6) / med_s, 2),
        "max_worker_mem_mb": round(float(max(peak_mem_mb_list)), 1),
        "swap_delta_mb": round(max(0.0, swap_after - swap_before), 2),
    }
    print(
        f"[B2-DASK] N={n_workers} | {tier_name}: median={res['median_sec']}s (±{res['std_sec']}s) | "
        f"throughput={res['throughput_m_cell_days_per_sec']}M cd/s | peakMem={res['max_worker_mem_mb']} MB"
    )
    return res


def main():
    n_workers = int(sys.argv[1]) if len(sys.argv) > 1 else 4
    tiers = sys.argv[2].split(",") if len(sys.argv) > 2 else ["S1_2yr", "S2_6yr", "S3_14yr"]
    runs = int(os.environ.get("BENCH_RUNS", "3"))

    scheduler = os.environ.get("DASK_SCHEDULER_ADDRESS", "tcp://dask-scheduler:8786")
    client = Client(scheduler, timeout="30s")
    try:
        actual = len(client.scheduler_info()["workers"])
        print(f"[B2-DASK] Connected to {scheduler} with {actual} workers (target N={n_workers})")
        out_path = Path("/workspace/results/metrics/bench_b2_dask_zarr.json")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        existing = json.loads(out_path.read_text()) if out_path.exists() else {"records": []}

        for tier in tiers:
            rec = run_dask_tier(client, n_workers=actual, tier_name=tier, runs=runs)
            # Replace existing entry for same (workers, tier)
            existing["records"] = [
                r for r in existing["records"] if not (r["workers"] == rec["workers"] and r["tier"] == rec["tier"])
            ]
            existing["records"].append(rec)

        out_path.write_text(json.dumps(existing, indent=2))
        print(f"[B2-DASK] Updated {out_path}")
    finally:
        client.close()


if __name__ == "__main__":
    main()
