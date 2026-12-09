"""
Benchmark Proposed Architecture S: Spatial-First Apache Spark + Parquet (ZSTD) + Arrow-Numba
Zero-Shuffle Stateful Scan across N in {1, 2, 4, 6, 8} workers (1.0 vCPU, 1024 MiB RAM each).

Evaluates Tiers S1_2yr (29.0M), S2_6yr (87.1M), and S3_14yr (203.2M cell-days), recording:
  - End-to-End wall time (median & std across 3 timed runs)
  - Spark REST API Stage Metrics (ShuffleRead/Write == 0, Ousterhout breakdown, Disk/Mem Spill)
  - Host Swap delta verification
"""

import json
import os
import sys
import time
from pathlib import Path
from typing import Dict, Iterator

import numpy as np
import pandas as pd
from pyspark.sql.types import FloatType, IntegerType, StructField, StructType

from common.s3_utils import (
    collect_spark_stage_metrics,
    create_spark_session,
    delete_prefix,
    get_next_stage_id,
)
from fwi_core.van_wagner import compute_fwi_streaming_chunk_numba


BENCH_OUT_SCHEMA = StructType(
    [
        StructField("cell_id", IntegerType(), False),
        StructField("date_int", IntegerType(), False),
        StructField("ffmc", FloatType(), False),
        StructField("dmc", FloatType(), False),
        StructField("dc", FloatType(), False),
        StructField("fwi", FloatType(), False),
    ]
)


def _scan_partition_zero_shuffle(pdf_iter: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
    prev_c, f_c, m_c, d_c = -1, 85.0, 6.0, 15.0
    for pdf in pdf_iter:
        if len(pdf) == 0:
            continue
        cids = np.ascontiguousarray(pdf["cell_id"].values, dtype=np.int64)
        temp = np.ascontiguousarray(pdf["temp_s2"].values, dtype=np.float64)
        rh = np.ascontiguousarray(pdf["rh_s2"].values, dtype=np.float64)
        wind = np.ascontiguousarray(pdf["wind"].values, dtype=np.float64)
        rain = np.ascontiguousarray(pdf["rain"].values, dtype=np.float64)
        months = np.ascontiguousarray(pdf["month"].values, dtype=np.int32)
        lats = np.ascontiguousarray(pdf["lat"].values, dtype=np.float64)

        ffmc, dmc, dc, _isi, _bui, fwi, _dsr, prev_c, f_c, m_c, d_c = compute_fwi_streaming_chunk_numba(
            cids, temp, rh, wind, rain, months, lats, prev_c, f_c, m_c, d_c
        )
        yield pd.DataFrame(
            {
                "cell_id": pdf["cell_id"].values.astype(np.int32),
                "date_int": pdf["date_int"].values.astype(np.int32),
                "ffmc": ffmc.astype(np.float32),
                "dmc": dmc.astype(np.float32),
                "dc": dc.astype(np.float32),
                "fwi": fwi.astype(np.float32),
            }
        )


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


def run_spark_tier(spark, n_workers: int, tier_name: str, runs: int = 3) -> Dict[str, object]:
    src_uri = f"s3a://fwi-lake/bench_tiers/{tier_name}_parquet/"
    dst_uri = "s3a://fwi-lake/bench_out_s/scratch_out/"

    # Map EXACTLY 1 spatial-first Parquet file per Spark task (48 balanced tasks across N={1,2,4,6,8})
    spark.conf.set("spark.sql.files.maxPartitionBytes", "268435456")
    spark.conf.set("spark.sql.files.openCostInBytes", "268435456")

    # Warm-up pass on tiny slice to compile Numba JIT cache on all executors
    _ = spark.read.parquet("s3a://fwi-lake/bench_tiers/S1_2yr_parquet/part-000.parquet").mapInPandas(
        _scan_partition_zero_shuffle, schema=BENCH_OUT_SCHEMA
    ).count()

    wall_times = []
    last_metrics = {}
    has_exchange = False
    swap_before = _read_swap_mb()

    for r in range(runs):
        sid = get_next_stage_id(spark)
        t0 = time.perf_counter()
        df = spark.read.parquet(src_uri)
        out_df = df.mapInPandas(_scan_partition_zero_shuffle, schema=BENCH_OUT_SCHEMA)
        if r == 0:
            plan_str = out_df._jdf.queryExecution().executedPlan().toString()
            has_exchange = "Exchange" in plan_str
        out_df.write.mode("overwrite").option("compression", "snappy").parquet(dst_uri)
        wall_times.append(time.perf_counter() - t0)
        last_metrics = collect_spark_stage_metrics(spark, min_stage_id=sid)

    swap_after = _read_swap_mb()
    cell_days = int(spark.read.parquet(dst_uri).count())
    delete_prefix("bench_out_s/scratch_out/")
    med_s = float(np.median(wall_times))

    res = {
        "engine": "S_spark_spatial_parquet",
        "workers": n_workers,
        "tier": tier_name,
        "cell_days": cell_days,
        "runs": runs,
        "median_sec": round(med_s, 3),
        "std_sec": round(float(np.std(wall_times)), 3),
        "raw_sec": [round(x, 3) for x in wall_times],
        "throughput_m_cell_days_per_sec": round((cell_days / 1e6) / med_s, 2),
        "has_exchange_operator": bool(has_exchange),
        "shuffle_write_bytes": int(last_metrics.get("shuffle_write_bytes", 0)),
        "shuffle_read_bytes": int(last_metrics.get("shuffle_read_bytes", 0)),
        "memory_bytes_spilled": int(last_metrics.get("memory_bytes_spilled", 0)),
        "disk_bytes_spilled": int(last_metrics.get("disk_bytes_spilled", 0)),
        "ousterhout_ms": last_metrics.get("ousterhout_breakdown_ms", {}),
        "swap_delta_mb": round(max(0.0, swap_after - swap_before), 2),
    }
    print(
        f"[S-SPARK] N={n_workers} | {tier_name}: median={res['median_sec']}s (±{res['std_sec']}s) | "
        f"throughput={res['throughput_m_cell_days_per_sec']}M cd/s | ShuffleWrite={res['shuffle_write_bytes']} B | "
        f"Exchange={res['has_exchange_operator']}"
    )
    return res


def main():
    n_workers = int(sys.argv[1]) if len(sys.argv) > 1 else 4
    tiers = sys.argv[2].split(",") if len(sys.argv) > 2 else ["S1_2yr", "S2_6yr", "S3_14yr"]
    runs = int(os.environ.get("BENCH_RUNS", "3"))

    spark = create_spark_session(
        app_name=f"FWI_Bench_S_N{n_workers}",
        shuffle_partitions=48,
    )
    try:
        out_path = Path("/workspace/results/metrics/bench_s_spark_scaling.json")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        existing = json.loads(out_path.read_text()) if out_path.exists() else {"records": []}

        for tier in tiers:
            rec = run_spark_tier(spark, n_workers=n_workers, tier_name=tier, runs=runs)
            existing["records"] = [
                r for r in existing["records"] if not (r["workers"] == rec["workers"] and r["tier"] == rec["tier"])
            ]
            existing["records"].append(rec)

        out_path.write_text(json.dumps(existing, indent=2))
        print(f"[S-SPARK] Updated {out_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
