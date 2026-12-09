"""
Stage 4: Stateful Incremental Streaming (Spark Structured Streaming with applyInPandasWithState)
and Distributed Geospatial Validation (Apache Sedona Spatial Join + ROC-AUC against NASA FIRMS VIIRS).

Part A - Operational Incremental Streaming:
  - Loads terminal Markovian state checkpoint S_{c,T} from Dec 31, 2016 (s3a://fwi-lake/outputs/checkpoints/).
  - Replays 30 operational daily micro-batches (Jan 1-30, 2017 "Tormenta de Fuego", 39,702 cells/day)
    into a Structured Streaming source simulating daily DMC telemetry ingestion.
  - Uses `groupBy("cell_id").applyInPandasWithState(...)` to maintain per-cell (ffmc, dmc, dc)
    state across micro-batches, measuring per-batch trigger latency (p50, p95, p99), throughput,
    and verifying exact numerical parity (< 1e-4) against Stage 3 batch computation.

Part B - Apache Sedona Distributed Spatial Join & ROC-AUC Validation:
  - Uses Apache Sedona (`ST_PolygonFromEnvelope`, `ST_Point`, `ST_Contains`) to spatially join
    0.05-deg FWI grid polygons against real NASA FIRMS VIIRS-SNPP active fire detections for
    Chile in 2017 ("Tormenta de Fuego") and 2023 (Biobio/Nuble/Araucania megafires).
  - Computes ROC-AUC, PR-AUC, FWI>50 fire capture rate, and compares:
      (1) S2-adjusted Daily FWI (CR2MET + ARCO-ERA5)
      (2) Unadjusted Raw ERA5 Daily FWI
      (3) Hourly FWI2025 Daily Peak (Central-South fire zone)
"""

import json
import os
import shutil
import time
from pathlib import Path
from typing import Dict, Iterator, Tuple

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, roc_auc_score, roc_curve
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState
from pyspark.sql.types import (
    DoubleType,
    FloatType,
    IntegerType,
    StructField,
    StructType,
)

from common.s3_utils import create_spark_session
from fwi_core.van_wagner import _fwi_step_numba


STREAM_OUT_SCHEMA = StructType(
    [
        StructField("cell_id", IntegerType(), False),
        StructField("date_int", IntegerType(), False),
        StructField("ffmc", FloatType(), False),
        StructField("dmc", FloatType(), False),
        StructField("dc", FloatType(), False),
        StructField("fwi", FloatType(), False),
    ]
)

STATE_SCHEMA = StructType(
    [
        StructField("ffmc", DoubleType(), False),
        StructField("dmc", DoubleType(), False),
        StructField("dc", DoubleType(), False),
    ]
)


def run_stage4_streaming(spark) -> Dict[str, object]:
    """
    Run Spark Structured Streaming with applyInPandasWithState seeded from Dec 31, 2016
    terminal checkpoints, replaying Jan 1-30, 2017 daily operational micro-batches.
    """
    print("[STAGE4-STREAM] Preparing 30 daily operational micro-batches (Jan 1-30, 2017)...")
    drop_dir = Path("/workspace/data/processed/stream_dmc_input")
    ckpt_dir = Path("/workspace/data/processed/stream_spark_ckpt")
    out_dir = Path("/workspace/data/processed/stream_fwi_output")
    for d in (drop_dir, ckpt_dir, out_dir):
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True, exist_ok=True)

    # Load Jan 2017 daily inputs + initial Dec 31, 2016 checkpoint state
    ckpt_pdf = pd.read_parquet("/workspace/results/metrics/checkpoint_20161231.parquet")
    ckpt_lookup = ckpt_pdf.set_index("cell_id")[["ffmc", "dmc", "dc"]]

    jan_shard = pd.read_parquet("/workspace/data/processed/stage1_2016_2017/time_slice_2017-01.parquet")
    jan_shard = jan_shard[jan_shard["date_int"] <= 20170130].copy()
    dates = sorted(jan_shard["date_int"].unique())

    # Attach seed state ONLY on Day 1 (20170101) to bootstrap GroupState from checkpoint table
    jan_shard["init_ffmc"] = jan_shard["cell_id"].map(ckpt_lookup["ffmc"]).fillna(85.0).astype(np.float32)
    jan_shard["init_dmc"] = jan_shard["cell_id"].map(ckpt_lookup["dmc"]).fillna(6.0).astype(np.float32)
    jan_shard["init_dc"] = jan_shard["cell_id"].map(ckpt_lookup["dc"]).fillna(15.0).astype(np.float32)

    input_schema = StructType(
        [
            StructField("cell_id", IntegerType(), False),
            StructField("date_int", IntegerType(), False),
            StructField("month", IntegerType(), False),
            StructField("lat", FloatType(), False),
            StructField("temp_s2", FloatType(), False),
            StructField("rh_s2", FloatType(), False),
            StructField("wind", FloatType(), False),
            StructField("rain", FloatType(), False),
            StructField("init_ffmc", FloatType(), False),
            StructField("init_dmc", FloatType(), False),
            StructField("init_dc", FloatType(), False),
        ]
    )

    cols = [f.name for f in input_schema.fields]
    for d in dates:
        day_df = jan_shard[jan_shard["date_int"] == d][cols].copy()
        day_df["month"] = day_df["month"].astype(np.int32)
        day_df.to_parquet(drop_dir / f"dmc_batch_{d}.parquet", index=False)

    def _stateful_fwi_update(
        key: Tuple[int],
        pdf_iter: Iterator[pd.DataFrame],
        state: GroupState,
    ) -> Iterator[pd.DataFrame]:
        cell_id = int(key[0])
        frames = [f for f in pdf_iter if len(f) > 0]
        if not frames:
            return
        pdf = pd.concat(frames, ignore_index=True).sort_values("date_int")

        if state.exists:
            ffmc_prev, dmc_prev, dc_prev = state.get
        else:
            ffmc_prev = float(pdf["init_ffmc"].iloc[0])
            dmc_prev = float(pdf["init_dmc"].iloc[0])
            dc_prev = float(pdf["init_dc"].iloc[0])

        n = len(pdf)
        out_ffmc = np.empty(n, dtype=np.float32)
        out_dmc = np.empty(n, dtype=np.float32)
        out_dc = np.empty(n, dtype=np.float32)
        out_fwi = np.empty(n, dtype=np.float32)

        temps = pdf["temp_s2"].values
        rhs = pdf["rh_s2"].values
        winds = pdf["wind"].values
        rains = pdf["rain"].values
        months = pdf["month"].values
        lats = pdf["lat"].values

        ffmc, dmc, dc = ffmc_prev, dmc_prev, dc_prev
        for i in range(n):
            ffmc, dmc, dc, _isi, _bui, fwi, _dsr = _fwi_step_numba(
                float(temps[i]),
                float(rhs[i]),
                float(winds[i]),
                float(rains[i]),
                int(months[i]),
                float(lats[i]),
                ffmc,
                dmc,
                dc,
            )
            out_ffmc[i] = ffmc
            out_dmc[i] = dmc
            out_dc[i] = dc
            out_fwi[i] = fwi

        state.update((float(ffmc), float(dmc), float(dc)))
        yield pd.DataFrame(
            {
                "cell_id": np.full(n, cell_id, dtype=np.int32),
                "date_int": pdf["date_int"].values.astype(np.int32),
                "ffmc": out_ffmc,
                "dmc": out_dmc,
                "dc": out_dc,
                "fwi": out_fwi,
            }
        )

    # Read 1 daily file per micro-batch (maxFilesPerTrigger=1) via availableNow to measure realistic
    # sequential micro-batch trigger latencies across all 30 days
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    stream_df = (
        spark.readStream.schema(input_schema)
        .option("maxFilesPerTrigger", 1)
        .parquet(str(drop_dir))
    )

    stateful_df = stream_df.groupBy("cell_id").applyInPandasWithState(
        _stateful_fwi_update,
        outputStructType=STREAM_OUT_SCHEMA,
        stateStructType=STATE_SCHEMA,
        outputMode="append",
        timeoutConf="NoTimeout",
    )

    batch_metrics = []

    def _foreach_batch_sink(batch_df, batch_id):
        t_b = time.perf_counter()
        batch_df.write.mode("append").parquet(str(out_dir))
        dt = time.perf_counter() - t_b
        batch_metrics.append({"batch_id": int(batch_id), "sink_sec": round(dt, 4)})

    t0_all = time.perf_counter()
    query = (
        stateful_df.writeStream.outputMode("append")
        .option("checkpointLocation", str(ckpt_dir))
        .trigger(availableNow=True)
        .foreachBatch(_foreach_batch_sink)
        .start()
    )
    query.awaitTermination()
    total_wall = time.perf_counter() - t0_all

    # Extract Spark Streaming progress telemetry for each micro-batch
    recent_prog = query.recentProgress or []
    trigger_ms_list = [
        float(p.get("durationMs", {}).get("triggerExecution", p.get("batchDuration", 0)))
        for p in recent_prog
        if p.get("numInputRows", 0) > 0
    ]
    rows_per_sec_list = [float(p.get("processedRowsPerSecond", 0.0)) for p in recent_prog if p.get("numInputRows", 0) > 0]

    # Verify exact numerical parity against Stage 3 batch ground truth
    stream_out = pd.read_parquet(out_dir)
    gt = pd.read_parquet("/workspace/results/metrics/jan2017_batch_ground_truth.parquet")
    comp = stream_out.merge(gt, on=["cell_id", "date_int"], suffixes=("_stream", "_batch"))
    max_abs_diff = float(np.max(np.abs(comp["fwi_stream"] - comp["fwi_batch"]))) if len(comp) > 0 else -1.0
    mean_abs_diff = float(np.mean(np.abs(comp["fwi_stream"] - comp["fwi_batch"]))) if len(comp) > 0 else -1.0

    # Skip warm-up batch 0 (Numba JIT compilation) when reporting steady-state operational latency
    steady_ms = trigger_ms_list[1:] if len(trigger_ms_list) > 2 else trigger_ms_list
    res = {
        "n_daily_microbatches": len(trigger_ms_list),
        "total_cells_updated": int(len(stream_out)),
        "total_wall_sec": round(total_wall, 3),
        "cold_start_batch0_ms": round(trigger_ms_list[0], 1) if trigger_ms_list else 0.0,
        "steady_latency_p50_ms": round(float(np.percentile(steady_ms, 50)), 1) if steady_ms else 0.0,
        "steady_latency_p95_ms": round(float(np.percentile(steady_ms, 95)), 1) if steady_ms else 0.0,
        "steady_latency_p99_ms": round(float(np.percentile(steady_ms, 99)), 1) if steady_ms else 0.0,
        "steady_mean_throughput_cells_per_sec": round(float(np.mean(rows_per_sec_list[1:])), 1) if len(rows_per_sec_list) > 1 else 0.0,
        "batch_latencies_ms": [round(x, 1) for x in trigger_ms_list],
        "batch_throughputs": [round(x, 1) for x in rows_per_sec_list],
        "parity_rows_compared": int(len(comp)),
        "parity_max_abs_diff_fwi": round(max_abs_diff, 7),
        "parity_mean_abs_diff_fwi": round(mean_abs_diff, 7),
    }
    print(
        f"[STAGE4-STREAM] 30-day replay done: p50={res['steady_latency_p50_ms']}ms, "
        f"p95={res['steady_latency_p95_ms']}ms, throughput={res['steady_mean_throughput_cells_per_sec']} cells/s, "
        f"max_diff_vs_batch={res['parity_max_abs_diff_fwi']}"
    )
    return res


def run_stage4_sedona_roc_auc(spark) -> Dict[str, object]:
    """
    Execute Apache Sedona distributed spatial join (ST_Contains) between 0.05-deg FWI grid
    cell polygons and official NASA FIRMS VIIRS-SNPP Chile active fire detections (2017 & 2023).
    Evaluates ROC-AUC, PR-AUC, and FWI>50 fire capture rate for S2 Daily, Raw ERA5, and Hourly FWI2025.
    """
    print("[STAGE4-SEDONA] Running Apache Sedona distributed spatial join & ROC-AUC calibration...")
    validation_results = {}

    for year, daily_uri, firms_csv, hourly_tag in [
        (2017, "s3a://fwi-lake/outputs/fwi_daily_2016_2017/", "/workspace/data/raw/firms/viirs-snpp_2017_Chile.csv", "2017_jf"),
        (2023, "s3a://fwi-lake/outputs/fwi_daily_2022_2023/", "/workspace/data/raw/firms/viirs-snpp_2023_Chile.csv", "2023_jf"),
    ]:
        t0 = time.perf_counter()
        # Filter fire season window (Jan 1 - Mar 31) in Central-South Chile fire belt (-30S to -44S)
        d_start, d_end = year * 10000 + 101, year * 10000 + 331
        fwi_df = (
            spark.read.parquet(daily_uri)
            .filter(
                (F.col("date_int") >= d_start)
                & (F.col("date_int") <= d_end)
                & (F.col("lat") <= -30.0)
                & (F.col("lat") >= -44.0)
            )
            .select("cell_id", "date_int", "lat", "lon", "fwi", "fwi_raw", "dc", "ffmc")
        )

        # Unique spatial grid polygons for Sedona spatial join (0.05 deg x 0.05 deg cells)
        cells_geo = (
            fwi_df.select("cell_id", "lat", "lon")
            .distinct()
            .withColumn(
                "geom",
                F.expr("ST_PolygonFromEnvelope(lon - 0.025, lat - 0.025, lon + 0.025, lat + 0.025)"),
            )
        )
        cells_geo.createOrReplaceTempView(f"fwi_cells_{year}")

        # Load NASA FIRMS VIIRS-SNPP detections (high & nominal confidence wildfires)
        firms_df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(firms_csv)
            .withColumn("date_int", F.regexp_replace(F.col("acq_date").cast("string"), "-", "").cast("int"))
            .filter(
                (F.col("date_int") >= d_start)
                & (F.col("date_int") <= d_end)
                & (F.col("latitude") <= -30.0)
                & (F.col("latitude") >= -44.0)
                & (F.col("confidence").isin("h", "n"))
                & (F.col("type") == 0)
            )
            .withColumn("pt", F.expr("ST_Point(CAST(longitude AS DOUBLE), CAST(latitude AS DOUBLE))"))
        )
        firms_df.createOrReplaceTempView(f"firms_pts_{year}")

        # Apache Sedona Spatial Join (ST_Contains) mapping satellite fire pixels -> CR2MET cells
        joined = spark.sql(
            f"""
            SELECT c.cell_id, f.date_int, COUNT(*) AS fire_count, MAX(f.frp) AS max_frp
            FROM fwi_cells_{year} c, firms_pts_{year} f
            WHERE ST_Contains(c.geom, f.pt)
            GROUP BY c.cell_id, f.date_int
            """
        )

        eval_pdf = (
            fwi_df.join(joined, on=["cell_id", "date_int"], how="left")
            .fillna({"fire_count": 0, "max_frp": 0.0})
            .withColumn("fire_occurred", (F.col("fire_count") > 0).cast("int"))
            .select("cell_id", "date_int", "fwi", "fwi_raw", "fire_occurred", "fire_count", "max_frp")
            .toPandas()
        )
        sedona_sec = time.perf_counter() - t0

        y_true = eval_pdf["fire_occurred"].values
        y_s2 = eval_pdf["fwi"].values
        y_raw = eval_pdf["fwi_raw"].values

        auc_s2 = float(roc_auc_score(y_true, y_s2))
        auc_raw = float(roc_auc_score(y_true, y_raw))
        ap_s2 = float(average_precision_score(y_true, y_s2))
        ap_raw = float(average_precision_score(y_true, y_raw))

        fpr_s2, tpr_s2, thr_s2 = roc_curve(y_true, y_s2)
        fpr_raw, tpr_raw, _ = roc_curve(y_true, y_raw)
        youden_idx = int(np.argmax(tpr_s2 - fpr_s2))
        opt_thr = float(thr_s2[youden_idx])

        # Downsample ROC curve to 120 points for compact JSON plotting
        idx_sub = np.linspace(0, len(fpr_s2) - 1, 120).astype(int)
        idx_sub_r = np.linspace(0, len(fpr_raw) - 1, 120).astype(int)

        # Also evaluate Hourly FWI2025 ROC-AUC on its Jan-Feb megafire window
        hourly_peak = pd.read_parquet(f"/workspace/results/metrics/hourly_fwi2025_daily_peak_{hourly_tag}.parquet")
        hm = eval_pdf.merge(hourly_peak, on=["cell_id", "date_int"], how="inner")
        auc_hourly = float(roc_auc_score(hm["fire_occurred"].values, hm["hfwi_daily_max"].values)) if hm["fire_occurred"].sum() > 0 else 0.0
        auc_daily_on_hwin = float(roc_auc_score(hm["fire_occurred"].values, hm["fwi"].values)) if hm["fire_occurred"].sum() > 0 else 0.0
        fpr_h, tpr_h, _ = roc_curve(hm["fire_occurred"].values, hm["hfwi_daily_max"].values)
        idx_sub_h = np.linspace(0, len(fpr_h) - 1, 120).astype(int)

        fire_days = eval_pdf[eval_pdf["fire_occurred"] == 1]
        nonfire_days = eval_pdf[eval_pdf["fire_occurred"] == 0]

        validation_results[str(year)] = {
            "sedona_join_elapsed_sec": round(sedona_sec, 3),
            "evaluated_cell_days": int(len(eval_pdf)),
            "positive_fire_cell_days": int(y_true.sum()),
            "total_viirs_hotspots_matched": int(eval_pdf["fire_count"].sum()),
            "roc_auc_s2_daily": round(auc_s2, 4),
            "roc_auc_raw_era5_daily": round(auc_raw, 4),
            "pr_auc_s2_daily": round(ap_s2, 4),
            "pr_auc_raw_era5_daily": round(ap_raw, 4),
            "roc_auc_hourly_fwi2025_peak": round(auc_hourly, 4),
            "roc_auc_daily_on_hourly_window": round(auc_daily_on_hwin, 4),
            "youden_optimal_fwi_threshold": round(opt_thr, 2),
            "mean_fwi_on_fire_cell_days": round(float(fire_days["fwi"].mean()), 2),
            "mean_fwi_on_nonfire_cell_days": round(float(nonfire_days["fwi"].mean()), 2),
            "pct_fires_above_fwi30": round(float((fire_days["fwi"] >= 30.0).mean() * 100.0), 2),
            "pct_fires_above_fwi50": round(float((fire_days["fwi"] >= 50.0).mean() * 100.0), 2),
            "roc_curve_s2": {"fpr": np.round(fpr_s2[idx_sub], 4).tolist(), "tpr": np.round(tpr_s2[idx_sub], 4).tolist()},
            "roc_curve_raw": {"fpr": np.round(fpr_raw[idx_sub_r], 4).tolist(), "tpr": np.round(tpr_raw[idx_sub_r], 4).tolist()},
            "roc_curve_hourly": {"fpr": np.round(fpr_h[idx_sub_h], 4).tolist(), "tpr": np.round(tpr_h[idx_sub_h], 4).tolist()},
        }
        print(
            f"[STAGE4-SEDONA] {year}: SedonaJoin={sedona_sec:.2f}s | Matched={int(eval_pdf['fire_count'].sum()):,} VIIRS pts | "
            f"ROC-AUC(S2)={auc_s2:.4f} vs Raw={auc_raw:.4f} vs HourlyFWI2025={auc_hourly:.4f}"
        )

    return validation_results


def main():
    spark = create_spark_session(
        app_name="FWI_Stage4_Streaming_Sedona",
        shuffle_partitions=16,
        enable_sedona=True,
    )
    try:
        out = {
            "structured_streaming": run_stage4_streaming(spark),
            "sedona_roc_auc": run_stage4_sedona_roc_auc(spark),
        }
        out_json = Path("/workspace/results/metrics/stage4_streaming_sedona_summary.json")
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(out, indent=2))
        print(f"[STAGE4] Complete -> {out_json}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
