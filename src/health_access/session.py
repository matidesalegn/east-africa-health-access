"""Spark session with Apache Sedona registered."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

from health_access.config import Config


def build_session(cfg: Config, app: str = "health-access") -> SparkSession:
    """Create (or reuse) a Spark session with Sedona's SQL functions and Kryo serializer.

    SPARK_MASTER picks the cluster (spark://spark-master:7077 in Docker Compose, local[*]
    for tests). Every other setting lives here or in spark-defaults.conf, not in job code.
    """
    os.environ.setdefault("SCARF_NO_ANALYTICS", "true")  # Sedona's optional usage ping
    from sedona.spark import SedonaContext

    builder = (
        SedonaContext.builder()
        .appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.session.timeZone", "UTC")
        # Arrow batches for mapInArrow (raster reads, BallTree benchmark).
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "200000")
    )
    spark = builder.getOrCreate()
    return SedonaContext.create(spark)
