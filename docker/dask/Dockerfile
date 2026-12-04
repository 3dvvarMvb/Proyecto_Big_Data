FROM python:3.12-slim

ENV DEBIAN_FRONTEND=noninteractive \
    NUMBA_CACHE_DIR=/tmp/numba_cache \
    MPLCONFIGDIR=/tmp/matplotlib \
    PIP_NO_CACHE_DIR=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
    procps \
    libgomp1 \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    "numpy>=1.26,<2.2" \
    "pandas==2.2.3" \
    "pyarrow==17.0.0" \
    "numba>=0.60,<0.62" \
    "dask[distributed]==2024.11.2" \
    "xarray==2024.11.0" \
    "zarr==2.18.3" \
    "numcodecs==0.13.1" \
    "netCDF4==1.7.2" \
    "h5netcdf==1.4.1" \
    "boto3==1.35.36" \
    "botocore==1.35.36" \
    "aiobotocore==2.15.2" \
    "fsspec==2024.10.0" \
    "s3fs==2024.10.0" \
    "gcsfs==2024.10.0" \
    "remotezip>=0.12" \
    "h3>=4.1,<5" \
    "scipy>=1.13,<1.16" \
    "scikit-learn>=1.5,<1.7" \
    "shapely>=2.0,<2.1" \
    "requests>=2.32" \
    "matplotlib>=3.9,<3.11" \
    "seaborn>=0.13" \
    "pytest>=8.3"

RUN mkdir -p /tmp/numba_cache /tmp/matplotlib /workspace && \
    chmod -R 777 /tmp/numba_cache /tmp/matplotlib /workspace

WORKDIR /workspace
