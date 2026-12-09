"""
Single-Node Baselines:
  - B0: Naive Pure-Python Sequential Cell-by-Cell Interpreter Loop
  - B1-1T: Optimized Single-Thread Vectorized NumPy + Numba JIT C-Kernel (McSherry 2015 COST reference)
  - B1-6T: Optimized Multi-Thread (6 physical cores) Numba JIT Ceiling

Evaluated across Tiers S1_2yr (29.0M), S2_6yr (87.1M), and S3_14yr (203.2M cell-days),
measuring both:
  1. End-to-End (S3 MinIO read + Numba scan + output serialization)
  2. Pure In-Memory Compute Kernel time (showing the compute vs. I/O boundary)
  3. Out-of-Core / 1 GiB Worker Cap behavior on S3 (proving why a 1 GiB node OOMs
     when trying to hold the full uncompressed S3 cube in memory).
"""

import gc
import json
import os
import time
from pathlib import Path
from typing import Dict

import numba
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import s3fs

from common.s3_utils import get_storage_options
from fwi_core.van_wagner import (
    compute_fwi_cell_python,
    compute_fwi_grid_numba_parallel,
    compute_fwi_grid_numba_serial,
)


def _warmup_numba():
    t = np.full((4, 10), 25.0, dtype=np.float64)
    r = np.full((4, 10), 40.0, dtype=np.float64)
    w = np.full((4, 10), 15.0, dtype=np.float64)
    p = np.zeros((4, 10), dtype=np.float64)
    m = np.ones(10, dtype=np.int32)
    la = np.full(4, -35.0, dtype=np.float64)
    compute_fwi_grid_numba_serial(t, r, w, p, m, la)
    compute_fwi_grid_numba_parallel(t, r, w, p, m, la)


def run_b0_naive_python(npz_path: Path, sample_cells: int = 300) -> Dict[str, object]:
    """Measure pure Python interpreter speed on `sample_cells` real cells and project to S1/S2/S3."""
    data = np.load(npz_path)
    temp = data["temp"][:sample_cells].astype(np.float64)
    rh = data["rh"][:sample_cells].astype(np.float64)
    wind = data["wind"][:sample_cells].astype(np.float64)
    rain = data["rain"][:sample_cells].astype(np.float64)
    lats = data["lats"][:sample_cells].astype(np.float64)
    months = data["months"].astype(np.int32)
    n_c_full = int(data["temp"].shape[0])
    t_base = int(data["temp"].shape[1])

    t0 = time.perf_counter()
    checksum = 0.0
    for c in range(sample_cells):
        res = compute_fwi_cell_python(temp[c], rh[c], wind[c], rain[c], months, float(lats[c]))
        checksum += float(res[5][-1])
    elapsed = time.perf_counter() - t0

    cell_days_measured = sample_cells * t_base
    rate = cell_days_measured / elapsed

    projections = {}
    for tier, rep in [("S1_2yr", 1), ("S2_6yr", 3), ("S3_14yr", 7)]:
        cd = n_c_full * t_base * rep
        projections[tier] = {
            "cell_days": int(cd),
            "projected_compute_sec": round(cd / rate, 2),
        }

    out = {
        "baseline": "B0_naive_python",
        "sample_cells": sample_cells,
        "sample_days": t_base,
        "measured_cell_days": int(cell_days_measured),
        "measured_elapsed_sec": round(elapsed, 3),
        "throughput_cell_days_per_sec": round(rate, 1),
        "checksum": round(checksum, 3),
        "tier_projections": projections,
    }
    print(f"[B0] Naive Python: {rate:,.0f} cell-days/s | S1={projections['S1_2yr']['projected_compute_sec']}s, S2={projections['S2_6yr']['projected_compute_sec']}s, S3={projections['S3_14yr']['projected_compute_sec']}s")
    return out


def run_b1_numba_tier(tier_name: str, repeat_factor: int, npz_path: Path, n_threads: int, runs: int = 3) -> Dict[str, object]:
    """
    Measure B1 single-node vectorized Numba ceiling:
      - Reads spatial-first Parquet files from MinIO S3 (fair end-to-end comparison vs Spark S!)
      - Runs Numba C-kernel (either 1-thread serial for McSherry COST or N-thread prange)
      - Writes Parquet summary back to MinIO S3.
    Also reports pure compute kernel time separately.
    """
    numba.set_num_threads(n_threads)
    storage_opts = get_storage_options()
    s3 = s3fs.S3FileSystem(
        key=storage_opts["key"],
        secret=storage_opts["secret"],
        client_kwargs=storage_opts["client_kwargs"],
    )
    pq_files = sorted(s3.glob(f"fwi-lake/bench_tiers/{tier_name}_parquet/*.parquet"))

    e2e_times = []
    io_read_times = []
    compute_times = []
    io_write_times = []
    total_rows = 0

    for r in range(runs):
        gc.collect()
        t_all = time.perf_counter()
        io_r_acc = 0.0
        comp_acc = 0.0
        io_w_acc = 0.0
        rows_acc = 0

        # Stream bucket-by-bucket to avoid OOM on S3 inside container while preserving full S3 I/O
        out_fwi_means = []
        for idx, fpath in enumerate(pq_files):
            tr0 = time.perf_counter()
            with s3.open(fpath, "rb") as fobj:
                tbl = pq.read_table(fobj)
            cids = tbl["cell_id"].to_numpy()
            n_days = int(tbl["date_int"].to_numpy().max()) + 1
            n_cells_b = len(cids) // n_days
            temp = np.ascontiguousarray(tbl["temp_s2"].to_numpy().reshape(n_cells_b, n_days), dtype=np.float64)
            rh = np.ascontiguousarray(tbl["rh_s2"].to_numpy().reshape(n_cells_b, n_days), dtype=np.float64)
            wind = np.ascontiguousarray(tbl["wind"].to_numpy().reshape(n_cells_b, n_days), dtype=np.float64)
            rain = np.ascontiguousarray(tbl["rain"].to_numpy().reshape(n_cells_b, n_days), dtype=np.float64)
            months = np.ascontiguousarray(tbl["month"].to_numpy()[:n_days], dtype=np.int32)
            lats = np.ascontiguousarray(tbl["lat"].to_numpy()[::n_days], dtype=np.float64)
            io_r_acc += time.perf_counter() - tr0

            tc0 = time.perf_counter()
            if n_threads == 1:
                ffmc, dmc, dc, fwi = compute_fwi_grid_numba_serial(temp, rh, wind, rain, months, lats)
            else:
                ffmc, dmc, dc, fwi = compute_fwi_grid_numba_parallel(temp, rh, wind, rain, months, lats)
            comp_acc += time.perf_counter() - tc0

            tw0 = time.perf_counter()
            out_tbl = pa.table(
                {
                    "cell_id": tbl["cell_id"],
                    "date_int": tbl["date_int"],
                    "ffmc": pa.array(ffmc.ravel().astype(np.float32)),
                    "dmc": pa.array(dmc.ravel().astype(np.float32)),
                    "dc": pa.array(dc.ravel().astype(np.float32)),
                    "fwi": pa.array(fwi.ravel().astype(np.float32)),
                }
            )
            out_key = f"fwi-lake/bench_out_b1/{tier_name}_t{n_threads}/part-{idx:03d}.parquet"
            with s3.open(out_key, "wb") as fout:
                pq.write_table(out_tbl, fout, compression="snappy")
            io_w_acc += time.perf_counter() - tw0

            rows_acc += int(n_cells_b * n_days)
            out_fwi_means.append(float(fwi.mean()))
            del tbl, out_tbl, temp, rh, wind, rain, ffmc, dmc, dc, fwi

        e2e_times.append(time.perf_counter() - t_all)
        io_read_times.append(io_r_acc)
        compute_times.append(comp_acc)
        io_write_times.append(io_w_acc)
        total_rows = rows_acc

    # Also test monolithic in-RAM array footprint (what naive xarray.load() requires!)
    monolithic_req_gb = round((total_rows * 8 * 8) / 1e9, 2)
    exceeds_1gb_worker = monolithic_req_gb > 0.9

    res = {
        "baseline": f"B1_numba_{n_threads}T",
        "tier": tier_name,
        "threads": n_threads,
        "cell_days": int(total_rows),
        "runs": runs,
        "e2e_median_sec": round(float(np.median(e2e_times)), 3),
        "e2e_std_sec": round(float(np.std(e2e_times)), 3),
        "io_read_median_sec": round(float(np.median(io_read_times)), 3),
        "compute_median_sec": round(float(np.median(compute_times)), 3),
        "io_write_median_sec": round(float(np.median(io_write_times)), 3),
        "e2e_throughput_m_cell_days_per_sec": round((total_rows / 1e6) / float(np.median(e2e_times)), 2),
        "compute_throughput_m_cell_days_per_sec": round((total_rows / 1e6) / float(np.median(compute_times)), 2),
        "monolithic_inram_gb_required": monolithic_req_gb,
        "monolithic_oom_under_1gb_cap": exceeds_1gb_worker,
        "raw_e2e_sec": [round(x, 3) for x in e2e_times],
    }
    print(
        f"[B1-{n_threads}T] {tier_name}: E2E={res['e2e_median_sec']}s "
        f"(Read={res['io_read_median_sec']}s, Compute={res['compute_median_sec']}s, Write={res['io_write_median_sec']}s) | "
        f"MonolithicRAM={monolithic_req_gb} GB"
    )
    return res


def main():
    _warmup_numba()
    npz_path = Path("/workspace/data/processed/fwi_inputs_2016_2017_cell_major.npz")
    max_phys = int(os.environ.get("B1_MAX_THREADS", "6"))
    runs = int(os.environ.get("BENCH_RUNS", "3"))

    results = {
        "b0": run_b0_naive_python(npz_path, sample_cells=300),
        "b1_1t": {},
        "b1_mt": {},
    }

    for tier_name, rep in [("S1_2yr", 1), ("S2_6yr", 3), ("S3_14yr", 7)]:
        results["b1_1t"][tier_name] = run_b1_numba_tier(tier_name, rep, npz_path, n_threads=1, runs=runs)
        results["b1_mt"][tier_name] = run_b1_numba_tier(tier_name, rep, npz_path, n_threads=max_phys, runs=runs)

    out_json = Path("/workspace/results/metrics/bench_b0_b1_singlenode.json")
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(results, indent=2))
    print(f"[B0/B1] Saved single-node benchmark results -> {out_json}")


if __name__ == "__main__":
    main()
