"""
Shared MinIO S3, SparkSession (with Hadoop-AWS + Apache Sedona), and Spark REST telemetry utilities.
"""

import os
import json
import time
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

import boto3
from botocore.client import Config


MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "fwiadmin")
MINIO_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "fwipassword123")
DEFAULT_BUCKET = os.environ.get("FWI_BUCKET", "fwi-lake")


def get_s3_client(endpoint: Optional[str] = None):
    return boto3.client(
        "s3",
        endpoint_url=endpoint or MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(bucket: str = DEFAULT_BUCKET, endpoint: Optional[str] = None) -> None:
    s3 = get_s3_client(endpoint)
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)


def upload_file_to_minio(local_path: str, s3_key: str, bucket: str = DEFAULT_BUCKET) -> None:
    ensure_bucket(bucket)
    s3 = get_s3_client()
    s3.upload_file(str(local_path), bucket, s3_key)


def upload_dir_to_minio(local_dir: str, s3_prefix: str, bucket: str = DEFAULT_BUCKET) -> int:
    ensure_bucket(bucket)
    s3 = get_s3_client()
    base = Path(local_dir)
    count = 0
    for p in base.rglob("*"):
        if p.is_file():
            rel = p.relative_to(base).as_posix()
            key = f"{s3_prefix.rstrip('/')}/{rel}"
            s3.upload_file(str(p), bucket, key)
            count += 1
    return count


def get_prefix_size_bytes(s3_prefix: str, bucket: str = DEFAULT_BUCKET) -> int:
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    total = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=s3_prefix):
        for obj in page.get("Contents", []):
            total += int(obj["Size"])
    return total


def delete_prefix(s3_prefix: str, bucket: str = DEFAULT_BUCKET) -> int:
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=s3_prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys})
            deleted += len(keys)
    return deleted


def get_storage_options(endpoint: Optional[str] = None) -> Dict[str, Any]:
    """Return fsspec/s3fs storage_options dictionary for Dask/Xarray/Zarr over MinIO."""
    return {
        "key": MINIO_ACCESS_KEY,
        "secret": MINIO_SECRET_KEY,
        "client_kwargs": {"endpoint_url": endpoint or MINIO_ENDPOINT},
    }


def create_spark_session(
    app_name: str,
    master_url: Optional[str] = None,
    executor_cores: int = 1,
    executor_memory: str = "512m",
    memory_overhead: str = "384m",
    driver_memory: str = "1024m",
    shuffle_partitions: int = 48,
    enable_sedona: bool = False,
):
    """
    Create a hardware-safe Apache Spark session configured for MinIO S3A, Arrow, and optional Sedona.
    Designed to stay strictly within 1024 MiB cgroup limits per worker on a 14 GiB RAM workstation.
    """
    from pyspark.sql import SparkSession

    master = master_url or os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.executor.cores", str(executor_cores))
        .config("spark.executor.memory", executor_memory)
        .config("spark.executor.memoryOverhead", memory_overhead)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "10000")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.fast.upload.buffer", "bytebuffer")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "4040")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if enable_sedona:
        builder = (
            builder.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if enable_sedona:
        from sedona.spark import SedonaContext
        spark = SedonaContext.create(spark)

    return spark


def collect_spark_stage_metrics(spark, min_stage_id: int = 0) -> Dict[str, Any]:
    """
    Query the live Spark Driver Web UI REST API to gather exact Ousterhout (2015)
    stage/task execution metrics (CPU, JVM GC, Deserialization, Shuffle, Spill, I/O).
    """
    app_id = spark.sparkContext.applicationId
    ui_url = spark.sparkContext.uiWebUrl or "http://localhost:4040"
    stages_url = f"{ui_url}/api/v1/applications/{app_id}/stages"

    # Give Spark listener bus a brief moment to flush completed stage metrics
    time.sleep(0.4)
    try:
        with urllib.request.urlopen(stages_url, timeout=10) as resp:
            stages: List[Dict[str, Any]] = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        return {"error": str(exc), "stages": []}

    filtered = [s for s in stages if s.get("stageId", -1) >= min_stage_id and s.get("status") == "COMPLETE"]

    totals = {
        "num_stages": len(filtered),
        "num_tasks": 0,
        "executor_run_time_ms": 0,
        "executor_cpu_time_ms": 0.0,
        "jvm_gc_time_ms": 0,
        "executor_deserialize_time_ms": 0,
        "result_serialization_time_ms": 0,
        "shuffle_read_bytes": 0,
        "shuffle_write_bytes": 0,
        "input_bytes": 0,
        "output_bytes": 0,
        "memory_bytes_spilled": 0,
        "disk_bytes_spilled": 0,
        "stages": [],
    }

    for st in filtered:
        sid = st.get("stageId", -1)
        attempt = st.get("attemptId", 0)
        detail_url = f"{stages_url}/{sid}/{attempt}"
        task_deser_ms = 0
        task_ser_ms = 0
        task_shuffle_fetch_ms = 0
        task_shuffle_write_ms = 0.0
        try:
            with urllib.request.urlopen(detail_url, timeout=10) as dresp:
                djson = json.loads(dresp.read().decode("utf-8"))
                tasks = djson.get("tasks", {}) or {}
                for tinfo in tasks.values():
                    tm = tinfo.get("taskMetrics", {}) or {}
                    task_deser_ms += int(tm.get("executorDeserializeTime", 0))
                    task_ser_ms += int(tm.get("resultSerializationTime", 0))
                    srm = tm.get("shuffleReadMetrics", {}) or {}
                    task_shuffle_fetch_ms += int(srm.get("fetchWaitTime", 0))
                    swm = tm.get("shuffleWriteMetrics", {}) or {}
                    task_shuffle_write_ms += float(swm.get("writeTime", 0)) / 1e6  # ns -> ms
        except Exception:
            pass

        run_ms = int(st.get("executorRunTime", 0))
        cpu_ms = float(st.get("executorCpuTime", 0)) / 1e6  # Spark reports executorCpuTime in nanoseconds
        gc_ms = int(st.get("jvmGcTime", 0))
        sr_bytes = int(st.get("shuffleReadBytes", 0))
        sw_bytes = int(st.get("shuffleWriteBytes", 0))
        in_bytes = int(st.get("inputBytes", 0))
        out_bytes = int(st.get("outputBytes", 0))
        mem_spill = int(st.get("memoryBytesSpilled", 0))
        disk_spill = int(st.get("diskBytesSpilled", 0))
        deser_ms = int(st.get("executorDeserializeTime", task_deser_ms))
        ser_ms = int(st.get("resultSerializationTime", task_ser_ms))

        totals["num_tasks"] += int(st.get("numCompleteTasks", 0))
        totals["executor_run_time_ms"] += run_ms
        totals["executor_cpu_time_ms"] += cpu_ms
        totals["jvm_gc_time_ms"] += gc_ms
        totals["executor_deserialize_time_ms"] += deser_ms
        totals["result_serialization_time_ms"] += ser_ms
        totals["shuffle_read_bytes"] += sr_bytes
        totals["shuffle_write_bytes"] += sw_bytes
        totals["input_bytes"] += in_bytes
        totals["output_bytes"] += out_bytes
        totals["memory_bytes_spilled"] += mem_spill
        totals["disk_bytes_spilled"] += disk_spill

        totals["stages"].append(
            {
                "stage_id": sid,
                "name": st.get("name", ""),
                "tasks": int(st.get("numCompleteTasks", 0)),
                "executor_run_time_ms": run_ms,
                "executor_cpu_time_ms": round(cpu_ms, 2),
                "jvm_gc_time_ms": gc_ms,
                "deserialize_time_ms": deser_ms,
                "serialize_time_ms": ser_ms,
                "shuffle_fetch_wait_ms": task_shuffle_fetch_ms,
                "shuffle_write_time_ms": round(task_shuffle_write_ms, 2),
                "shuffle_read_bytes": sr_bytes,
                "shuffle_write_bytes": sw_bytes,
                "input_bytes": in_bytes,
                "output_bytes": out_bytes,
                "memory_bytes_spilled": mem_spill,
                "disk_bytes_spilled": disk_spill,
            }
        )

    # Derived Ousterhout blocked-time decomposition
    total_run = max(totals["executor_run_time_ms"], 1)
    cpu = min(totals["executor_cpu_time_ms"], float(total_run))
    gc = float(totals["jvm_gc_time_ms"])
    ser_deser = float(totals["executor_deserialize_time_ms"] + totals["result_serialization_time_ms"])
    shuffle_wait = sum(s["shuffle_fetch_wait_ms"] + s["shuffle_write_time_ms"] for s in totals["stages"])
    io_and_python_blocked = max(0.0, float(total_run) - cpu - gc - shuffle_wait)

    totals["ousterhout_breakdown_ms"] = {
        "jvm_cpu_ms": round(cpu, 2),
        "jvm_gc_ms": round(gc, 2),
        "serialization_ms": round(ser_deser, 2),
        "shuffle_network_ms": round(shuffle_wait, 2),
        "io_arrow_python_ms": round(io_and_python_blocked, 2),
        "total_task_time_ms": total_run,
    }
    return totals


def get_next_stage_id(spark) -> int:
    app_id = spark.sparkContext.applicationId
    ui_url = spark.sparkContext.uiWebUrl or "http://localhost:4040"
    try:
        with urllib.request.urlopen(f"{ui_url}/api/v1/applications/{app_id}/stages", timeout=5) as resp:
            stages = json.loads(resp.read().decode("utf-8"))
            if not stages:
                return 0
            return max(int(s.get("stageId", -1)) for s in stages) + 1
    except Exception:
        return 0
