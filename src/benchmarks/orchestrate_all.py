"""
Host-Side Automated Orchestrator for Hitos 3, 4, and 5.

Executes the full experimental workflow cleanly on the 6C/12T 14 GiB workstation,
strictly separating Spark and Dask Docker profiles so host RAM is never overcommitted:
  1. Unit tests (`pytest tests/test_fwi_physics.py`) inside container
  2. Real public data ingestion (CR2MET via HTTP 206, ARCO-ERA5, CMIP6, FIRMS VIIRS)
  3. Stage 1 Fusion + Stage 2 Corner-Turn & Format Benchmark + Stage 3 Zero-Shuffle Scan
     + Stage 4 Structured Streaming & Apache Sedona ROC-AUC (at N=4 Spark workers)
  4. Build controlled scaling tiers (S1, S2, S3) in MinIO
  5. Baseline B0 & B1 single-node benchmarks + Temporal Warm-Up Halo experiment
  6. Spark Strong Scaling & COST sweep across N in {1, 2, 4, 6, 8}
  7. Dask/Zarr (B2) mirrored Strong Scaling & COST sweep across N in {1, 2, 4, 6, 8}
  8. Consolidate unified CSV/JSON summary tables (COST, Speedup, Amdahl fit, Efficiency)
"""

import csv
import json
import subprocess
import sys
import time
from pathlib import Path

import numpy as np


PROJECT_ROOT = Path(__file__).resolve().parents[2]
CTRL = PROJECT_ROOT / "scripts" / "cluster_ctrl.sh"
METRICS_DIR = PROJECT_ROOT / "results" / "metrics"


def run_cmd(cmd, check=True):
    print(f"\n>>> RUN: {' '.join(str(c) for c in cmd)}", flush=True)
    res = subprocess.run([str(c) for c in cmd], cwd=str(PROJECT_ROOT))
    if check and res.returncode != 0:
        raise RuntimeError(f"Command failed (rc={res.returncode}): {cmd}")
    return res.returncode


def docker_exec(container: str, py_cmd: str, env_extra=None):
    cmd = ["docker", "exec"]
    if env_extra:
        for k, v in env_extra.items():
            cmd.extend(["-e", f"{k}={v}"])
    cmd.extend([container, "bash", "-lc", py_cmd])
    run_cmd(cmd)


def compute_consolidated_tables():
    """Merge all raw benchmark JSONs into publication-ready CSV + unified summary JSON."""
    b01 = json.loads((METRICS_DIR / "bench_b0_b1_singlenode.json").read_text())
    b2 = json.loads((METRICS_DIR / "bench_b2_dask_zarr.json").read_text())["records"]
    s_rec = json.loads((METRICS_DIR / "bench_s_spark_scaling.json").read_text())["records"]

    # Index by (tier, workers)
    spark_map = {(r["tier"], r["workers"]): r for r in s_rec}
    dask_map = {(r["tier"], r["workers"]): r for r in b2}

    # 1. Strong Scaling & Amdahl Fit CSV/JSON
    scaling_rows = []
    amdahl_fits = {}
    for tier in ["S1_2yr", "S2_6yr", "S3_14yr"]:
        t1_s = spark_map.get((tier, 1), {}).get("median_sec")
        t1_d = dask_map.get((tier, 1), {}).get("median_sec")
        b1_1t = b01["b1_1t"][tier]["e2e_median_sec"]
        b1_mt = b01["b1_mt"][tier]["e2e_median_sec"]
        b0_proj = b01["b0"]["tier_projections"][tier]["projected_compute_sec"]

        for n in [1, 2, 4, 6, 8]:
            sr = spark_map.get((tier, n))
            dr = dask_map.get((tier, n))
            if sr:
                sp_s = round(t1_s / sr["median_sec"], 3) if t1_s else None
                eff_s = round((sp_s / n) * 100.0, 1) if sp_s else None
                scaling_rows.append(
                    {
                        "tier": tier,
                        "cell_days": sr["cell_days"],
                        "engine": "Spark_S",
                        "workers": n,
                        "median_sec": sr["median_sec"],
                        "std_sec": sr["std_sec"],
                        "speedup": sp_s,
                        "efficiency_pct": eff_s,
                        "throughput_m_cd_s": sr["throughput_m_cell_days_per_sec"],
                        "shuffle_write_bytes": sr["shuffle_write_bytes"],
                        "b1_1t_sec": b1_1t,
                        "b1_6t_sec": b1_mt,
                        "b0_sec": b0_proj,
                        "beats_b1_1t": sr["median_sec"] < b1_1t,
                    }
                )
            if dr:
                sp_d = round(t1_d / dr["median_sec"], 3) if t1_d else None
                eff_d = round((sp_d / n) * 100.0, 1) if sp_d else None
                scaling_rows.append(
                    {
                        "tier": tier,
                        "cell_days": dr["cell_days"],
                        "engine": "Dask_B2",
                        "workers": n,
                        "median_sec": dr["median_sec"],
                        "std_sec": dr["std_sec"],
                        "speedup": sp_d,
                        "efficiency_pct": eff_d,
                        "throughput_m_cd_s": dr["throughput_m_cell_days_per_sec"],
                        "shuffle_write_bytes": 0,
                        "b1_1t_sec": b1_1t,
                        "b1_6t_sec": b1_mt,
                        "b0_sec": b0_proj,
                        "beats_b1_1t": dr["median_sec"] < b1_1t,
                    }
                )

        # Fit Amdahl serial fraction s on physical cores N in {1, 2, 4, 6} for Spark
        phys_ns = [n for n in [1, 2, 4, 6] if (tier, n) in spark_map]
        if len(phys_ns) >= 3 and t1_s:
            s_vals = []
            for n in phys_ns:
                if n > 1:
                    sp = t1_s / spark_map[(tier, n)]["median_sec"]
                    # S(N) = 1 / (s + (1 - s)/N) => s = (1/S(N) - 1/N) / (1 - 1/N)
                    s_est = ((1.0 / sp) - (1.0 / n)) / (1.0 - (1.0 / n))
                    s_vals.append(max(0.0, min(1.0, s_est)))
            amdahl_s = float(np.median(s_vals)) if s_vals else 0.1
            amdahl_fits[tier] = {
                "spark_serial_fraction_s": round(amdahl_s, 4),
                "spark_parallel_fraction_p": round(1.0 - amdahl_s, 4),
                "max_theoretical_speedup": round(1.0 / max(amdahl_s, 1e-4), 2),
            }

    # 2. Compute empirical COST (McSherry et al., 2015) per tier & engine
    cost_summary = {}
    for tier in ["S1_2yr", "S2_6yr", "S3_14yr"]:
        b1_1t_e2e = b01["b1_1t"][tier]["e2e_median_sec"]
        b1_1t_compute = b01["b1_1t"][tier]["compute_median_sec"]
        b1_6t_e2e = b01["b1_mt"][tier]["e2e_median_sec"]

        spark_cost = None
        dask_cost = None
        for n in [1, 2, 4, 6, 8]:
            if spark_cost is None and (tier, n) in spark_map and spark_map[(tier, n)]["median_sec"] < b1_1t_e2e:
                spark_cost = n
            if dask_cost is None and (tier, n) in dask_map and dask_map[(tier, n)]["median_sec"] < b1_1t_e2e:
                dask_cost = n

        cost_summary[tier] = {
            "cell_days": b01["b1_1t"][tier]["cell_days"],
            "b0_naive_python_sec": b01["b0"]["tier_projections"][tier]["projected_compute_sec"],
            "b1_1t_e2e_sec": b1_1t_e2e,
            "b1_1t_compute_only_sec": b1_1t_compute,
            "b1_6t_e2e_sec": b1_6t_e2e,
            "spark_cost_cores_vs_b1_1t": spark_cost if spark_cost is not None else ">8",
            "dask_cost_cores_vs_b1_1t": dask_cost if dask_cost is not None else ">8",
            "spark_best_sec": min((spark_map[(tier, n)]["median_sec"] for n in [1, 2, 4, 6, 8] if (tier, n) in spark_map), default=None),
            "dask_best_sec": min((dask_map[(tier, n)]["median_sec"] for n in [1, 2, 4, 6, 8] if (tier, n) in dask_map), default=None),
            "monolithic_inram_gb": b01["b1_1t"][tier]["monolithic_inram_gb_required"],
        }

    csv_path = METRICS_DIR / "strong_scaling_summary.csv"
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(scaling_rows[0].keys()))
        writer.writeheader()
        writer.writerows(scaling_rows)

    consolidated = {
        "amdahl_fits": amdahl_fits,
        "cost_summary": cost_summary,
        "scaling_rows": scaling_rows,
    }
    (METRICS_DIR / "consolidated_benchmarks.json").write_text(json.dumps(consolidated, indent=2))
    print(f"\n[ORCH] Consolidated COST & Strong Scaling saved -> {csv_path}")
    print(json.dumps(cost_summary, indent=2))


def main():
    t0 = time.perf_counter()
    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    step_filter = set(sys.argv[1:]) if len(sys.argv) > 1 else {"all"}

    def want(name):
        return "all" in step_filter or name in step_filter

    if want("test"):
        run_cmd([CTRL, "spark", "2"])
        docker_exec("fwi-spark-driver", "pytest -v /workspace/tests/test_fwi_physics.py")

    if want("ingest"):
        run_cmd([CTRL, "spark", "2"])
        docker_exec("fwi-spark-driver", "python3 -m ingest.download_real_data")

    if want("pipeline"):
        run_cmd([CTRL, "spark", "4"])
        docker_exec("fwi-spark-driver", "python3 -m pipeline.stage1_fusion_spark")
        docker_exec("fwi-spark-driver", "python3 -m pipeline.stage2_corner_turn_spark")
        docker_exec("fwi-spark-driver", "python3 -m pipeline.stage3_stateful_scan_spark")
        docker_exec("fwi-spark-driver", "python3 -m pipeline.stage4_streaming_sedona")

    if want("tiers"):
        run_cmd([CTRL, "dask", "2"])
        docker_exec("fwi-dask-client", "python3 -m ingest.generate_scale_tiers")

    if want("b01_halo"):
        # Run B0/B1-1T/B1-6T and Halo in a dedicated unthrottled 6-physical-core single-node container
        # against the live MinIO container so B1-6T is NOT capped by fwi-dask-client's 1.5 vCPU limit!
        run_cmd([CTRL, "dask", "1"])
        run_cmd([
            "docker", "run", "--rm",
            "--network", "fwi-bigdata_fwi-net",
            "--cpus", "6.0",
            "--memory", "4g",
            "-e", "MINIO_ENDPOINT=http://minio:9000",
            "-e", "AWS_ACCESS_KEY_ID=fwiadmin",
            "-e", "AWS_SECRET_ACCESS_KEY=fwipassword123",
            "-e", "PYTHONPATH=/workspace/src",
            "-e", "B1_MAX_THREADS=6",
            "-e", "BENCH_RUNS=3",
            "-v", f"{PROJECT_ROOT}/src:/workspace/src:ro",
            "-v", f"{PROJECT_ROOT}/data:/workspace/data",
            "-v", f"{PROJECT_ROOT}/results:/workspace/results",
            "fwi-dask:3.12",
            "bash", "-lc", "python3 -u -m benchmarks.run_b0_b1_singlenode && python3 -u -m benchmarks.run_halo_experiment",
        ])

    if want("spark_sweep"):
        for n in [1, 2, 4, 6, 8]:
            run_cmd([CTRL, "spark", str(n)])
            docker_exec("fwi-spark-driver", f"python3 -m benchmarks.run_spark_scaling {n} S1_2yr,S2_6yr,S3_14yr", {"BENCH_RUNS": "3"})

    if want("dask_sweep"):
        for n in [1, 2, 4, 6, 8]:
            run_cmd([CTRL, "dask", str(n)])
            docker_exec("fwi-dask-client", f"python3 -m benchmarks.run_b2_dask_zarr {n} S1_2yr,S2_6yr,S3_14yr", {"BENCH_RUNS": "3"})

    if want("consolidate"):
        compute_consolidated_tables()

    if want("viz"):
        run_cmd([
            "docker", "run", "--rm",
            "-e", "PYTHONPATH=/workspace/src",
            "-e", "MPLCONFIGDIR=/tmp/matplotlib",
            "-v", f"{PROJECT_ROOT}/src:/workspace/src:ro",
            "-v", f"{PROJECT_ROOT}/data:/workspace/data:ro",
            "-v", f"{PROJECT_ROOT}/results:/workspace/results",
            "fwi-dask:3.12",
            "python3", "-m", "viz.generate_figures_and_dashboard",
        ])

    print(f"\n[ORCH] Finished requested steps {sorted(step_filter)} in {time.perf_counter() - t0:.1f}s.")


if __name__ == "__main__":
    main()
