"""
Stage 3: Zero-Shuffle Vectorized Stateful Scan (Apache Arrow + Numba JIT)
- Daily Van Wagner (1987) with Southern Hemisphere day-length factors
  (evaluating both S2-adjusted CR2MET+ERA5 and unadjusted raw ERA5)
- Hourly FWI2025 (CFS 2025) for 2017 & 2023 megafire peaks
- Terminal state checkpoint persistence S_{c,T} for Stage 4 Structured Streaming
- Direct Naive Time-Partitioned vs. Spatial-First Parquet head-to-head comparison
  capturing Spark REST API Ousterhout (2015) blocked-time breakdown & proving
  ShuffleWriteBytes == 0 during Spatial-First stateful execution.
"""

import json
import os
import time
from pathlib import Path
from typing import Dict, Iterator

import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from common.s3_utils import (
    collect_spark_stage_metrics,
    create_spark_session,
    get_next_stage_id,
)
from fwi_core.van_wagner import (
    compute_fwi_grouped_batch_numba,
    compute_fwi_streaming_chunk_numba,
    compute_fwi_series_numba,
    compute_hourly_fwi_series_numba,
)


FWI_OUT_SCHEMA = StructType(
    [
        StructField("cell_id", IntegerType(), False),
        StructField("h3_id", StringType(), False),
        StructField("date_int", IntegerType(), False),
        StructField("lat", FloatType(), False),
        StructField("lon", FloatType(), False),
        StructField("temp_s2", FloatType(), False),
        StructField("rh_s2", FloatType(), False),
        StructField("wind", FloatType(), False),
        StructField("rain", FloatType(), False),
        StructField("ffmc", FloatType(), False),
        StructField("dmc", FloatType(), False),
        StructField("dc", FloatType(), False),
        StructField("isi", FloatType(), False),
        StructField("bui", FloatType(), False),
        StructField("fwi", FloatType(), False),
        StructField("dsr", FloatType(), False),
        StructField("fwi_raw", FloatType(), False),
    ]
)


def _compute_partition_fwi_arrow(pdf_iter: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
    """
    O(1)-memory Zero-Shuffle mapInPandas stateful scan over a Spatial-First sorted Parquet file.
    Streams 10,000-row Arrow RecordBatches directly through the compiled Numba C-kernel,
    carrying Markov state (cell_id, ffmc, dmc, dc) across Arrow batch boundaries (< 20 MB RAM).
    """
    prev_c_s2, f_s2, m_s2, d_s2 = -1, 85.0, 6.0, 15.0
    prev_c_rw, f_rw, m_rw, d_rw = -1, 85.0, 6.0, 15.0

    for pdf in pdf_iter:
        if len(pdf) == 0:
            continue
        cids = np.ascontiguousarray(pdf["cell_id"].values, dtype=np.int64)
        months = np.ascontiguousarray(pdf["month"].values, dtype=np.int32)
        lats = np.ascontiguousarray(pdf["lat"].values, dtype=np.float64)
        wind = np.ascontiguousarray(pdf["wind"].values, dtype=np.float64)
        rain = np.ascontiguousarray(pdf["rain"].values, dtype=np.float64)

        t_s2 = np.ascontiguousarray(pdf["temp_s2"].values, dtype=np.float64)
        rh_s2 = np.ascontiguousarray(pdf["rh_s2"].values, dtype=np.float64)
        ffmc, dmc, dc, isi, bui, fwi, dsr, prev_c_s2, f_s2, m_s2, d_s2 = compute_fwi_streaming_chunk_numba(
            cids, t_s2, rh_s2, wind, rain, months, lats, prev_c_s2, f_s2, m_s2, d_s2
        )

        t_raw = np.ascontiguousarray(pdf["temp_raw"].values, dtype=np.float64)
        rh_raw = np.ascontiguousarray(pdf["rh_raw"].values, dtype=np.float64)
        _, _, _, _, _, fwi_raw, _, prev_c_rw, f_rw, m_rw, d_rw = compute_fwi_streaming_chunk_numba(
            cids, t_raw, rh_raw, wind, rain, months, lats, prev_c_rw, f_rw, m_rw, d_rw
        )

        yield pd.DataFrame(
            {
                "cell_id": pdf["cell_id"].values.astype(np.int32),
                "h3_id": pdf["h3_id"].values,
                "date_int": pdf["date_int"].values.astype(np.int32),
                "lat": pdf["lat"].values.astype(np.float32),
                "lon": pdf["lon"].values.astype(np.float32),
                "temp_s2": pdf["temp_s2"].values.astype(np.float32),
                "rh_s2": pdf["rh_s2"].values.astype(np.float32),
                "wind": pdf["wind"].values.astype(np.float32),
                "rain": pdf["rain"].values.astype(np.float32),
                "ffmc": ffmc.astype(np.float32),
                "dmc": dmc.astype(np.float32),
                "dc": dc.astype(np.float32),
                "isi": isi.astype(np.float32),
                "bui": bui.astype(np.float32),
                "fwi": fwi.astype(np.float32),
                "dsr": dsr.astype(np.float32),
                "fwi_raw": fwi_raw.astype(np.float32),
            }
        )


def _compute_group_fwi_naive(pdf: pd.DataFrame) -> pd.DataFrame:
    """Naive groupBy('cell_id').applyInPandas over time-major inputs (forces global Exchange Shuffle)."""
    pdf = pdf.sort_values("date_int", kind="mergesort")
    cids = np.ascontiguousarray(pdf["cell_id"].values, dtype=np.int64)
    months = np.ascontiguousarray(pdf["month"].values, dtype=np.int32)
    lats = np.ascontiguousarray(pdf["lat"].values, dtype=np.float64)
    wind = np.ascontiguousarray(pdf["wind"].values, dtype=np.float64)
    rain = np.ascontiguousarray(pdf["rain"].values, dtype=np.float64)
    t_s2 = np.ascontiguousarray(pdf["temp_s2"].values, dtype=np.float64)
    rh_s2 = np.ascontiguousarray(pdf["rh_s2"].values, dtype=np.float64)
    ffmc, dmc, dc, isi, bui, fwi, dsr = compute_fwi_grouped_batch_numba(
        cids, t_s2, rh_s2, wind, rain, months, lats
    )
    t_raw = np.ascontiguousarray(pdf["temp_raw"].values, dtype=np.float64)
    rh_raw = np.ascontiguousarray(pdf["rh_raw"].values, dtype=np.float64)
    _, _, _, _, _, fwi_raw, _ = compute_fwi_grouped_batch_numba(
        cids, t_raw, rh_raw, wind, rain, months, lats
    )
    return pd.DataFrame(
        {
            "cell_id": pdf["cell_id"].values.astype(np.int32),
            "h3_id": pdf["h3_id"].values,
            "date_int": pdf["date_int"].values.astype(np.int32),
            "lat": pdf["lat"].values.astype(np.float32),
            "lon": pdf["lon"].values.astype(np.float32),
            "temp_s2": pdf["temp_s2"].values.astype(np.float32),
            "rh_s2": pdf["rh_s2"].values.astype(np.float32),
            "wind": pdf["wind"].values.astype(np.float32),
            "rain": pdf["rain"].values.astype(np.float32),
            "ffmc": ffmc.astype(np.float32),
            "dmc": dmc.astype(np.float32),
            "dc": dc.astype(np.float32),
            "isi": isi.astype(np.float32),
            "bui": bui.astype(np.float32),
            "fwi": fwi.astype(np.float32),
            "dsr": dsr.astype(np.float32),
            "fwi_raw": fwi_raw.astype(np.float32),
        }
    )


def run_spatial_first_scan(spark, tag: str) -> Dict[str, object]:
    """Execute Zero-Shuffle Spatial-First Stage 3 scan for window `tag`."""
    src_uri = f"s3a://fwi-lake/stage2/spatial_first_{tag}_zstd/"
    dst_uri = f"s3a://fwi-lake/outputs/fwi_daily_{tag}/"

    # Map EXACTLY 1 Spatial-First Parquet file to 1 Spark task (48 balanced tasks, never split mid-cell, never coalesced)
    spark.conf.set("spark.sql.files.maxPartitionBytes", "268435456")  # 256 MiB
    spark.conf.set("spark.sql.files.openCostInBytes", "268435456")    # 256 MiB -> 1 file per partition!

    start_sid = get_next_stage_id(spark)
    t0 = time.perf_counter()

    df_in = spark.read.parquet(src_uri)
    df_out = df_in.mapInPandas(_compute_partition_fwi_arrow, schema=FWI_OUT_SCHEMA)
    # Capture physical plan string to prove ZERO Exchange operator
    plan_str = df_out._jdf.queryExecution().executedPlan().toString()
    has_exchange = "Exchange" in plan_str

    df_out.write.mode("overwrite").option("compression", "snappy").parquet(dst_uri)
    elapsed = time.perf_counter() - t0
    metrics = collect_spark_stage_metrics(spark, min_stage_id=start_sid)

    # Summary stats
    stats = (
        spark.read.parquet(dst_uri)
        .agg(
            F.count("*").alias("rows"),
            F.avg("fwi").alias("mean_fwi"),
            F.expr("percentile_approx(fwi, 0.95)").alias("p95_fwi"),
            F.max("fwi").alias("max_fwi"),
            F.sum(F.when(F.col("fwi") > 50.0, 1).otherwise(0)).alias("extreme_days_gt50"),
        )
        .collect()[0]
    )

    res = {
        "window": tag,
        "elapsed_sec": round(elapsed, 3),
        "has_exchange_operator": bool(has_exchange),
        "shuffle_write_bytes": int(metrics.get("shuffle_write_bytes", 0)),
        "shuffle_read_bytes": int(metrics.get("shuffle_read_bytes", 0)),
        "input_bytes": int(metrics.get("input_bytes", 0)),
        "output_bytes": int(metrics.get("output_bytes", 0)),
        "ousterhout_ms": metrics.get("ousterhout_breakdown_ms", {}),
        "rows": int(stats["rows"]),
        "mean_fwi": round(float(stats["mean_fwi"]), 3),
        "p95_fwi": round(float(stats["p95_fwi"]), 3),
        "max_fwi": round(float(stats["max_fwi"]), 3),
        "extreme_cell_days_gt50": int(stats["extreme_days_gt50"]),
    }
    print(
        f"[STAGE3] Zero-Shuffle Scan '{tag}': {res['elapsed_sec']}s | "
        f"Exchange={res['has_exchange_operator']} | ShuffleWrite={res['shuffle_write_bytes']} B | "
        f"MeanFWI={res['mean_fwi']} MaxFWI={res['max_fwi']}"
    )
    return res


def run_naive_time_partitioned_comparison(spark, tag: str = "2016_2017") -> Dict[str, object]:
    """
    Execute Naive Time-Partitioned groupBy('cell_id').applyInPandas directly over Stage 1
    time-major files to contrast Shuffle Traffic & Ousterhout breakdown vs. Spatial-First.
    """
    src_uri = f"s3a://fwi-lake/stage1/time_major_{tag}/"
    dst_uri = f"s3a://fwi-lake/bench_naive/fwi_naive_{tag}/"

    start_sid = get_next_stage_id(spark)
    t0 = time.perf_counter()

    df_in = spark.read.parquet(src_uri)
    df_out = df_in.groupBy("cell_id").applyInPandas(_compute_group_fwi_naive, schema=FWI_OUT_SCHEMA)
    plan_str = df_out._jdf.queryExecution().executedPlan().toString()
    has_exchange = "Exchange" in plan_str

    df_out.write.mode("overwrite").option("compression", "snappy").parquet(dst_uri)
    elapsed = time.perf_counter() - t0
    metrics = collect_spark_stage_metrics(spark, min_stage_id=start_sid)

    res = {
        "window": tag,
        "mode": "naive_time_major_groupby",
        "elapsed_sec": round(elapsed, 3),
        "has_exchange_operator": bool(has_exchange),
        "shuffle_write_bytes": int(metrics.get("shuffle_write_bytes", 0)),
        "shuffle_read_bytes": int(metrics.get("shuffle_read_bytes", 0)),
        "memory_bytes_spilled": int(metrics.get("memory_bytes_spilled", 0)),
        "disk_bytes_spilled": int(metrics.get("disk_bytes_spilled", 0)),
        "ousterhout_ms": metrics.get("ousterhout_breakdown_ms", {}),
    }
    print(
        f"[STAGE3] Naive Time-Major '{tag}': {res['elapsed_sec']}s | "
        f"Exchange={res['has_exchange_operator']} | ShuffleWrite={res['shuffle_write_bytes']/1e6:.2f} MB"
    )
    return res


def export_checkpoint_and_disaster_snapshots(spark) -> Dict[str, object]:
    """
    1. Persist terminal state checkpoint S_{c,T} on 2016-12-31 for Stage 4 Structured Streaming.
    2. Export spatial FWI snapshots for key disaster dates (Jan 26, 2017 & Feb 3, 2023)
       plus CMIP6 2023 vs 2050 distribution summaries for publication figures.
    """
    ckpt_uri = "s3a://fwi-lake/outputs/checkpoints/state_20161231.parquet"
    df_1617 = spark.read.parquet("s3a://fwi-lake/outputs/fwi_daily_2016_2017/")

    # Terminal state checkpoint on 2016-12-31 (just prior to Jan 2017 Tormenta de Fuego)
    ckpt = df_1617.filter(F.col("date_int") == 20161231).select(
        "cell_id", "h3_id", "lat", "lon", "ffmc", "dmc", "dc"
    )
    ckpt.write.mode("overwrite").parquet(ckpt_uri)
    ckpt_local = Path("/workspace/results/metrics/checkpoint_20161231.parquet")
    ckpt.toPandas().to_parquet(ckpt_local, index=False)

    # Save Jan 2017 daily ground truth (for exact Streaming parity verification)
    jan17_gt = (
        df_1617.filter((F.col("date_int") >= 20170101) & (F.col("date_int") <= 20170130))
        .select("cell_id", "date_int", "ffmc", "dmc", "dc", "fwi")
        .toPandas()
    )
    jan17_gt.to_parquet("/workspace/results/metrics/jan2017_batch_ground_truth.parquet", index=False)

    # Snapshot maps for Jan 26, 2017 ("Tormenta de Fuego" peak: Santa Olga burned Jan 25-26)
    snap_2017 = df_1617.filter(F.col("date_int") == 20170126).toPandas()
    snap_2017.to_parquet("/workspace/results/metrics/map_snapshot_20170126.parquet", index=False)

    # Snapshot maps for Feb 3, 2023 (Biobio/Nuble/Araucania peak megafire day)
    df_2223 = spark.read.parquet("s3a://fwi-lake/outputs/fwi_daily_2022_2023/")
    snap_2023 = df_2223.filter(F.col("date_int") == 20230203).toPandas()
    snap_2023.to_parquet("/workspace/results/metrics/map_snapshot_20230203.parquet", index=False)

    # CMIP6 2023 vs 2050 Austral Summer (Jan-Feb) FWI distribution comparison in Central-South Chile (-32..-42S)
    cmip_summary = {}
    for yr in [2023, 2050]:
        dfc = spark.read.parquet(f"s3a://fwi-lake/outputs/fwi_daily_cmip6_{yr}/")
        summer = dfc.filter(
            (F.col("lat") <= -32.0)
            & (F.col("lat") >= -42.0)
            & ((F.col("date_int") % 10000) <= 315)
        )
        pdf_s = summer.select("fwi", "dc", "temp_s2").toPandas()
        cmip_summary[str(yr)] = {
            "mean_fwi": round(float(pdf_s["fwi"].mean()), 3),
            "p90_fwi": round(float(np.percentile(pdf_s["fwi"], 90)), 3),
            "p95_fwi": round(float(np.percentile(pdf_s["fwi"], 95)), 3),
            "pct_extreme_gt50": round(float((pdf_s["fwi"] > 50.0).mean() * 100.0), 2),
            "mean_temp_c": round(float(pdf_s["temp_s2"].mean()), 2),
            "sample_fwi": np.round(pdf_s["fwi"].sample(min(5000, len(pdf_s)), random_state=42).values, 2).tolist(),
        }

    return {
        "checkpoint_cells": int(len(pd.read_parquet(ckpt_local))) if ckpt_local.exists() else 0,
        "snapshot_20170126_max_fwi": round(float(snap_2017["fwi"].max()), 2),
        "snapshot_20230203_max_fwi": round(float(snap_2023["fwi"].max()), 2),
        "cmip6_summer_central_south": cmip_summary,
    }


def compute_hourly_fwi2025_megafires(spark) -> Dict[str, object]:
    """
    Evaluate Hourly FWI2025 (CFS 2025) over Jan-Feb 2017 & Jan-Feb 2023 Central-South Chile
    coupling real hourly ARCO-ERA5 forcing with daily Stage 3 BUI, and export daily-peak
    hourly FWI for Stage 4 ROC-AUC comparison against daily noon FWI.
    """
    summary = {}
    for tag, daily_uri in [
        ("2017_jf", "s3a://fwi-lake/outputs/fwi_daily_2016_2017/"),
        ("2023_jf", "s3a://fwi-lake/outputs/fwi_daily_2022_2023/"),
    ]:
        t0 = time.perf_counter()
        npz = np.load(f"/workspace/data/processed/hourly_fused_{tag}.npz")
        cell_ids = npz["cell_ids"]
        times = pd.to_datetime(npz["times"])
        temp_h = npz["temp_h"].astype(np.float64)  # (H, C)
        rh_h = npz["rh_h"].astype(np.float64)
        wind_h = npz["wind_h"].astype(np.float64)
        rain_h = npz["rain_h"].astype(np.float64)
        n_h, n_c = temp_h.shape

        date_ints = (times.year * 10000 + times.month * 100 + times.day).values.astype(np.int32)
        d_min, d_max = int(date_ints.min()), int(date_ints.max())

        # Fetch corresponding daily BUI & initial FFMC from Stage 3 Spark output
        daily_pdf = (
            spark.read.parquet(daily_uri)
            .filter((F.col("date_int") >= d_min) & (F.col("date_int") <= d_max))
            .select("cell_id", "date_int", "bui", "ffmc", "fwi")
            .toPandas()
        )
        bui_piv = daily_pdf.pivot(index="date_int", columns="cell_id", values="bui").reindex(columns=cell_ids).ffill().bfill().fillna(60.0)
        ffmc_init = daily_pdf[daily_pdf["date_int"] == d_min].set_index("cell_id")["ffmc"].reindex(cell_ids).fillna(85.0).values

        # Map daily BUI onto hourly axis
        bui_h = np.empty((n_h, n_c), dtype=np.float64)
        u_dates = sorted(set(date_ints))
        for d in u_dates:
            mask = date_ints == d
            if d in bui_piv.index:
                bui_h[mask] = bui_piv.loc[d].values
            else:
                bui_h[mask] = 60.0

        # Execute compiled Hourly FWI2025 kernel for every fire-zone cell
        hfwi_cube = np.empty((n_h, n_c), dtype=np.float32)
        for c in range(n_c):
            _, _, hfwi_c = compute_hourly_fwi_series_numba(
                np.ascontiguousarray(temp_h[:, c]),
                np.ascontiguousarray(rh_h[:, c]),
                np.ascontiguousarray(wind_h[:, c]),
                np.ascontiguousarray(rain_h[:, c]),
                np.ascontiguousarray(bui_h[:, c]),
                hffmc0=float(ffmc_init[c]),
            )
            hfwi_cube[:, c] = hfwi_c.astype(np.float32)

        # Compute daily peak hourly FWI (max over 24 hours) per cell-day
        rows = []
        for d in u_dates:
            mask = date_ints == d
            peak_fwi = hfwi_cube[mask].max(axis=0)
            rows.append(
                pd.DataFrame(
                    {
                        "cell_id": cell_ids.astype(np.int32),
                        "date_int": np.full(n_c, d, dtype=np.int32),
                        "hfwi_daily_max": peak_fwi.astype(np.float32),
                    }
                )
            )
        peak_df = pd.concat(rows, ignore_index=True)
        out_p = Path(f"/workspace/results/metrics/hourly_fwi2025_daily_peak_{tag}.parquet")
        peak_df.to_parquet(out_p, index=False)

        # Compare daily noon FWI vs hourly peak FWI on fire days
        merged = daily_pdf.merge(peak_df, on=["cell_id", "date_int"], how="inner")
        summary[tag] = {
            "n_cells": int(n_c),
            "n_hours": int(n_h),
            "cell_hours_evaluated": int(n_h * n_c),
            "elapsed_sec": round(time.perf_counter() - t0, 3),
            "mean_daily_noon_fwi": round(float(merged["fwi"].mean()), 2),
            "mean_hourly_peak_fwi2025": round(float(merged["hfwi_daily_max"].mean()), 2),
            "p95_daily_noon_fwi": round(float(np.percentile(merged["fwi"], 95)), 2),
            "p95_hourly_peak_fwi2025": round(float(np.percentile(merged["hfwi_daily_max"], 95)), 2),
            "max_hourly_fwi2025": round(float(merged["hfwi_daily_max"].max()), 2),
        }
        print(f"[STAGE3] Hourly FWI2025 '{tag}': {summary[tag]}")

    return summary


def main():
    spark = create_spark_session(app_name="FWI_Stage3_ZeroShuffleScan", shuffle_partitions=48)
    try:
        results = {"spatial_first_scans": {}}
        for tag in ["2016_2017", "2020_2021", "2022_2023", "cmip6_2023", "cmip6_2050"]:
            results["spatial_first_scans"][tag] = run_spatial_first_scan(spark, tag)

        # Head-to-head Naive Time-Partitioned vs. Spatial-First on 2016-2017
        results["naive_comparison_2016_2017"] = run_naive_time_partitioned_comparison(spark, "2016_2017")
        results["snapshots_and_cmip6"] = export_checkpoint_and_disaster_snapshots(spark)
        results["hourly_fwi2025"] = compute_hourly_fwi2025_megafires(spark)

        out_json = Path("/workspace/results/metrics/stage3_stateful_summary.json")
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(results, indent=2))
        print(f"[STAGE3] Complete -> {out_json}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
