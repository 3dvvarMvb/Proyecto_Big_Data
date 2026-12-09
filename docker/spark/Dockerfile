FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

ENV DEBIAN_FRONTEND=noninteractive \
    PYSPARK_PYTHON=/usr/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/usr/bin/python3 \
    NUMBA_CACHE_DIR=/tmp/numba_cache \
    MPLCONFIGDIR=/tmp/matplotlib \
    PIP_NO_CACHE_DIR=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
    procps \
    libgomp1 \
    python3-pip \
    && rm -rf /var/lib/apt/lists/*

# Pin Python stack compatible with Spark 3.5 + Arrow + Numba + Zarr v2 + Sedona 1.7
RUN pip3 install --no-cache-dir \
    "numpy>=1.26,<2.2" \
    "pandas==2.2.3" \
    "pyarrow==17.0.0" \
    "numba>=0.60,<0.62" \
    "h3>=4.1,<5" \
    "xarray==2024.11.0" \
    "netCDF4==1.7.2" \
    "h5netcdf==1.4.1" \
    "zarr==2.18.3" \
    "numcodecs==0.13.1" \
    "scipy>=1.13,<1.16" \
    "scikit-learn>=1.5,<1.7" \
    "boto3==1.35.36" \
    "botocore==1.35.36" \
    "aiobotocore==2.15.2" \
    "fsspec==2024.10.0" \
    "s3fs==2024.10.0" \
    "gcsfs==2024.10.0" \
    "remotezip>=0.12" \
    "apache-sedona==1.7.0" \
    "shapely>=2.0,<2.1" \
    "requests>=2.32" \
    "matplotlib>=3.9,<3.11" \
    "seaborn>=0.13" \
    "pytest>=8.3"

# Pre-bake Hadoop-AWS 3.3.4 (matching bundled hadoop-client-runtime-3.3.4.jar) and Apache Sedona 1.7.0 JARs
RUN curl -fSL -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
      "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" && \
    curl -fSL -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
      "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" && \
    curl -fSL -o /opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.7.0.jar \
      "https://repo1.maven.org/maven2/org/apache/sedona/sedona-spark-shaded-3.5_2.12/1.7.0/sedona-spark-shaded-3.5_2.12-1.7.0.jar" && \
    curl -fSL -o /opt/spark/jars/geotools-wrapper-1.7.0-28.5.jar \
      "https://repo1.maven.org/maven2/org/datasyslab/geotools-wrapper/1.7.0-28.5/geotools-wrapper-1.7.0-28.5.jar" && \
    chmod 644 /opt/spark/jars/*.jar

RUN mkdir -p /tmp/numba_cache /tmp/matplotlib /tmp/spark-events /workspace && \
    chmod -R 777 /tmp/numba_cache /tmp/matplotlib /tmp/spark-events /workspace

WORKDIR /workspace
