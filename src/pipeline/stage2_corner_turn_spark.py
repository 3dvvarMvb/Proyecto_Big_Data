"""
Stage 2: Distributed Corner-Turn (Time-Major -> Spatial-First Columnar Materialization)
and Storage Format / Read-Amplification Benchmark.

Reads time-major monthly Parquet shards from MinIO (s3a://fwi-lake/stage1/time_major_<tag>/),
executes a controlled global spatial repartition keyed by Uber H3 spatial rank:

    df.repartition(P, "h3_bucket")
      .sortWithinPartitions("cell_id", "date_int")
      .write.mode("overwrite")
      .option("compression", "zstd")
      .parquet("s3a://fwi-lake/stage2/spatial_first_<tag>_zstd/")

Because every `cell_id` belongs deterministically to exactly one `h3_bucket` (0..P-1)
and each output file holds contiguous sorted time-series for its assigned spatial tile,
Stage 3 executes with ZERO inter-node network shuffle.

Also benchmarks storage footprint and full-scan read throughput across:
  - NetCDF-4 (time-major)
  - CSV (uncompressed flat)
  - Parquet Snappy
  - Parquet ZSTD
  - Zarr (Blosc, chunked for Dask B2 comparison)
"""

import json
import os
import sys
import time
from pathlib import Path
from typing import Dict

import numpy as np
import pandas as pd
import xarray as xr
import zarr
from pyspark.sql import functions as F

from common.s3_utils import (
    create_spark_session,
    collect_spark_stage_metrics,
    get_next_stage_id,
    get_prefix_size_bytes,
    get_storage_options,
    upload_file_to_minio,
)


def run_corner_turn_for_window(spark, tag: str, num_buckets: int = 16) -> Dict[str, object]:
    """Execute one-time Distributed Corner-Turn for a given fused climate window."""
    src_uri = f"s3a://fwi-lake/stage1/time_major_{tag}/"
    dst_uri = f"s3a://fwi-lake/stage2/spatial_first_{tag}_zstd/"

    start_sid = get_next_stage_id(spark)
    t0 = time.perf_counter()

    df = spark.read.parquet(src_uri)
    # Assign deterministic H3 spatial locality bucket (contiguous geographic tiles)
    max_rank = int(df.agg(F.max("h3_rank")).collect()[0][0] or 1)
    bucket_width = max(1, (max_rank + num_buckets) // num_buckets)

    df_spatial = (
        df.withColumn("h3_bucket", F.least(F.lit(num_buckets - 1), (F.col("h3_rank") / F.lit(bucket_width)).cast("int")))
        .repartition(num_buckets, F.col("h3_bucket"))
        .sortWithinPartitions("cell_id", "date_int")
    )

    df_spatial.write.mode("overwrite").option("compression", "zstd").parquet(dst_uri)
    elapsed = time.perf_counter() - t0
    metrics = collect_spark_stage_metrics(spark, min_stage_id=start_sid)
    out_bytes = get_prefix_size_bytes(f"stage2/spatial_first_{tag}_zstd/")

    res = {
        "window": tag,
        "num_spatial_buckets": num_buckets,
        "corner_turn_elapsed_sec": round(elapsed, 3),
        "parquet_zstd_bytes": out_bytes,
        "parquet_zstd_mb": round(out_bytes / 1e6, 2),
        "shuffle_write_bytes": metrics.get("shuffle_write_bytes", 0),
        "shuffle_read_bytes": metrics.get("shuffle_read_bytes", 0),
        "ousterhout_ms": metrics.get("ousterhout_breakdown_ms", {}),
    }
    print(
        f"[STAGE2] Corner-Turn '{tag}': {res['corner_turn_elapsed_sec']}s | "
        f"ZSTD={res['parquet_zstd_mb']} MB | ShuffleWrite={res['shuffle_write_bytes']/1e6:.2f} MB"
    )
    return res


def benchmark_storage_formats(spark, tag: str = "2016_2017", num_buckets: int = 16) -> Dict[str, object]:
    """
    Compare disk footprint and read latency on the exact same real 2016-2017 Chile dataset (~14.6M rows):
      1. Parquet ZSTD (Spatial-First)
      2. Parquet Snappy (Spatial-First)
      3. CSV (Flat uncompressed)
      4. NetCDF-4 (Time-Major compressed)
      5. Zarr (Blosc cell-chunked for Dask B2)
    """
    src_zstd = f"s3a://fwi-lake/stage2/spatial_first_{tag}_zstd/"
    dst_snappy = f"s3a://fwi-lake/bench_formats/{tag}_snappy/"
    dst_csv = f"s3a://fwi-lake/bench_formats/{tag}_csv/"

    df_base = spark.read.parquet(src_zstd)
    # Materialize Parquet Snappy
    t0 = time.perf_counter()
    df_base.coalesce(num_buckets).write.mode("overwrite").option("compression", "snappy").parquet(dst_snappy)
    snappy_write_s = time.perf_counter() - t0

    # Materialize CSV (use subset or full — 14.6M rows CSV is ~1.1 GB, fits easily in temp MinIO!)
    t0 = time.perf_counter()
    df_base.coalesce(num_buckets).write.mode("overwrite").option("header", "true").csv(dst_csv)
    csv_write_s = time.perf_counter() - t0

    # Measure full-scan read latencies in Spark across Parquet ZSTD, Parquet Snappy, CSV
    def _time_spark_read(fmt: str, uri: str) -> float:
        t_r = time.perf_counter()
        if fmt == "parquet":
            _ = spark.read.parquet(uri).agg(F.sum("temp_s2"), F.avg("rh_s2"), F.count("*")).collect()
        else:
            _ = spark.read.option("header", "true").option("inferSchema", "false").csv(uri).agg(
                F.sum(F.col("temp_s2").cast("double")),
                F.avg(F.col("rh_s2").cast("double")),
                F.count("*"),
            ).collect()
        return round(time.perf_counter() - t_r, 3)

    # Also measure selective column projection (predicate pushdown on 1 spatial tile)
    def _time_spark_pruned_read(uri: str) -> float:
        t_r = time.perf_counter()
        _ = (
            spark.read.parquet(uri)
            .filter((F.col("lat") >= -37.0) & (F.col("lat") <= -35.0) & (F.col("temp_s2") > 30.0))
            .agg(F.count("*"))
            .collect()
        )
        return round(time.perf_counter() - t_r, 3)

    zstd_bytes = get_prefix_size_bytes(f"stage2/spatial_first_{tag}_zstd/")
    snappy_bytes = get_prefix_size_bytes(f"bench_formats/{tag}_snappy/")
    csv_bytes = get_prefix_size_bytes(f"bench_formats/{tag}_csv/")

    zstd_read_s = _time_spark_read("parquet", src_zstd)
    snappy_read_s = _time_spark_read("parquet", dst_snappy)
    csv_read_s = _time_spark_read("csv", dst_csv)
    zstd_pruned_s = _time_spark_pruned_read(src_zstd)

    # Build time-major NetCDF-4 & cell-chunked Zarr representations of the SAME 2016-2017 dataset
    # reading month-by-month with column projection to stay well under 1.5 GiB driver RAM!
    proc_dir = Path(f"/workspace/data/processed/stage1_{tag}")
    shard_files = sorted(proc_dir.glob("time_slice_*.parquet"))
    meta_c = pd.read_parquet("/workspace/data/processed/chile_cells_h3.parquet").sort_values("cell_id")
    cells_u = meta_c["cell_id"].values.astype(np.int32)
    lats_c = meta_c["lat"].values.astype(np.float32)
    n_c = len(cells_u)

    # First pass: collect sorted unique dates (tiny)
    date_chunks = [np.sort(pd.read_parquet(p, columns=["date_int"])["date_int"].unique()) for p in shard_files]
    dates_u = np.concatenate(date_chunks).astype(np.int32)
    n_t = len(dates_u)
    months_t = ((dates_u // 100) % 100).astype(np.int32)

    temp_tc = np.empty((n_t, n_c), dtype=np.float32)
    rh_tc = np.empty((n_t, n_c), dtype=np.float32)
    wind_tc = np.empty((n_t, n_c), dtype=np.float32)
    rain_tc = np.empty((n_t, n_c), dtype=np.float32)

    offset = 0
    for p in shard_files:
        sh = pd.read_parquet(p, columns=["date_int", "cell_id", "temp_s2", "rh_s2", "wind", "rain"])
        sh.sort_values(["date_int", "cell_id"], inplace=True)
        m_t = len(sh) // n_c
        temp_tc[offset : offset + m_t] = sh["temp_s2"].values.reshape(m_t, n_c)
        rh_tc[offset : offset + m_t] = sh["rh_s2"].values.reshape(m_t, n_c)
        wind_tc[offset : offset + m_t] = sh["wind"].values.reshape(m_t, n_c)
        rain_tc[offset : offset + m_t] = sh["rain"].values.reshape(m_t, n_c)
        offset += m_t
        del sh

    # 4a. Time-major NetCDF-4 (simulating raw climate archive chunked [1, n_c])
    nc_path = Path(f"/workspace/data/processed/bench_{tag}_time_major.nc")
    ds_tm = xr.Dataset(
        data_vars={
            "temp": (("time", "cell"), temp_tc),
            "rh": (("time", "cell"), rh_tc),
            "wind": (("time", "cell"), wind_tc),
            "rain": (("time", "cell"), rain_tc),
            "lat": (("cell",), lats_c),
            "month": (("time",), months_t),
        },
        coords={"time": dates_u, "cell": cells_u},
    )
    t0 = time.perf_counter()
    ds_tm.to_netcdf(
        nc_path,
        encoding={
            v: {"zlib": True, "complevel": 4, "chunksizes": (1, n_c)}
            for v in ["temp", "rh", "wind", "rain"]
        },
    )
    nc_write_s = time.perf_counter() - t0
    nc_bytes = nc_path.stat().st_size

    # Measure random cell-series read amplification on time-major NetCDF (100 cells -> extrapolated to full grid)
    t_nc_r = time.perf_counter()
    with xr.open_dataset(nc_path) as dsr:
        _ = float(dsr["temp"].isel(cell=slice(0, 200)).values.sum())
    nc_200cells_s = time.perf_counter() - t_nc_r
    # Full sequential time-major read
    t_nc_full = time.perf_counter()
    with xr.open_dataset(nc_path) as dsr:
        _ = float(dsr["temp"].values.sum() + dsr["rh"].values.mean())
    nc_full_read_s = time.perf_counter() - t_nc_full

    # 4b. Cell-chunked Zarr on MinIO using pure zarr + s3fs (no Dask dependency needed in Spark image)
    import s3fs

    storage_opts = get_storage_options()
    s3_fs = s3fs.S3FileSystem(
        key=storage_opts["key"],
        secret=storage_opts["secret"],
        client_kwargs=storage_opts["client_kwargs"],
    )
    zarr_s3_path = f"fwi-lake/curated/fwi_{tag}_spatial.zarr"
    if s3_fs.exists(zarr_s3_path):
        s3_fs.rm(zarr_s3_path, recursive=True)

    chunk_c = max(256, int(np.ceil(n_c / num_buckets)))
    compressor = zarr.Blosc(cname="zstd", clevel=3, shuffle=zarr.Blosc.BITSHUFFLE)

    t0 = time.perf_counter()
    z_store = s3fs.S3Map(root=zarr_s3_path, s3=s3_fs, check=False)
    z_root = zarr.group(store=z_store, overwrite=True)
    for vname, arr in [
        ("temp", np.ascontiguousarray(temp_tc.T)),
        ("rh", np.ascontiguousarray(rh_tc.T)),
        ("wind", np.ascontiguousarray(wind_tc.T)),
        ("rain", np.ascontiguousarray(rain_tc.T)),
    ]:
        za = z_root.array(vname, data=arr, chunks=(chunk_c, n_t), dtype="float32", compressor=compressor)
        za.attrs["_ARRAY_DIMENSIONS"] = ["cell", "time"]
    z_root.array("lat", data=lats_c, chunks=(n_c,)).attrs["_ARRAY_DIMENSIONS"] = ["cell"]
    z_root.array("month", data=months_t, chunks=(n_t,)).attrs["_ARRAY_DIMENSIONS"] = ["time"]
    z_root.array("cell", data=cells_u, chunks=(n_c,)).attrs["_ARRAY_DIMENSIONS"] = ["cell"]
    z_root.array("time", data=dates_u, chunks=(n_t,)).attrs["_ARRAY_DIMENSIONS"] = ["time"]
    zarr.consolidate_metadata(z_store)
    zarr_write_s = time.perf_counter() - t0
    zarr_bytes = get_prefix_size_bytes(f"curated/fwi_{tag}_spatial.zarr/")

    t_zr = time.perf_counter()
    zr_grp = zarr.open_consolidated(z_store, mode="r")
    _ = float(zr_grp["temp"][:].sum() + zr_grp["rh"][:].mean())
    zarr_read_s = time.perf_counter() - t_zr

    # Also save compact contiguous cell-major NPZ locally for B0 / B1 / Halo benchmarks
    npz_path = Path(f"/workspace/data/processed/fwi_inputs_{tag}_cell_major.npz")
    np.savez(
        npz_path,
        temp=np.ascontiguousarray(temp_tc.T),
        rh=np.ascontiguousarray(rh_tc.T),
        wind=np.ascontiguousarray(wind_tc.T),
        rain=np.ascontiguousarray(rain_tc.T),
        lats=lats_c,
        months=months_t,
        dates=dates_u,
        cell_ids=cells_u,
    )

    result = {
        "dataset": tag,
        "rows": int(n_t * n_c),
        "n_cells": int(n_c),
        "n_days": int(n_t),
        "formats": {
            "parquet_zstd": {
                "size_bytes": zstd_bytes,
                "size_mb": round(zstd_bytes / 1e6, 2),
                "full_read_sec": zstd_read_s,
                "pruned_predicate_read_sec": zstd_pruned_s,
            },
            "parquet_snappy": {
                "size_bytes": snappy_bytes,
                "size_mb": round(snappy_bytes / 1e6, 2),
                "write_sec": round(snappy_write_s, 3),
                "full_read_sec": snappy_read_s,
            },
            "csv_uncompressed": {
                "size_bytes": csv_bytes,
                "size_mb": round(csv_bytes / 1e6, 2),
                "write_sec": round(csv_write_s, 3),
                "full_read_sec": csv_read_s,
            },
            "netcdf4_time_major": {
                "size_bytes": nc_bytes,
                "size_mb": round(nc_bytes / 1e6, 2),
                "write_sec": round(nc_write_s, 3),
                "full_read_sec": round(nc_full_read_s, 3),
                "cell_slice_200_sec": round(nc_200cells_s, 3),
                "read_amplification_factor_est": round((nc_200cells_s * (n_c / 200.0)) / max(zstd_read_s, 0.05), 1),
            },
            "zarr_blosc_spatial": {
                "size_bytes": zarr_bytes,
                "size_mb": round(zarr_bytes / 1e6, 2),
                "write_sec": round(zarr_write_s, 3),
                "full_read_sec": round(zarr_read_s, 3),
            },
        },
    }
    print(f"[STAGE2] Storage benchmark summary: {json.dumps(result['formats'], indent=2)}")
    return result


def main():
    num_buckets = int(os.environ.get("FWI_SPATIAL_BUCKETS", "48"))
    spark = create_spark_session(
        app_name="FWI_Stage2_CornerTurn",
        shuffle_partitions=num_buckets,
    )
    try:
        summary = {"corner_turns": {}}
        for tag in ["2016_2017", "2020_2021", "2022_2023", "cmip6_2023", "cmip6_2050"]:
            summary["corner_turns"][tag] = run_corner_turn_for_window(spark, tag, num_buckets=num_buckets)

        summary["storage_benchmark"] = benchmark_storage_formats(spark, tag="2016_2017", num_buckets=num_buckets)

        out_json = Path("/workspace/results/metrics/stage2_corner_turn_summary.json")
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(summary, indent=2))
        print(f"[STAGE2] Saved summary -> {out_json}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
