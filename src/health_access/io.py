"""Lake I/O helpers: one place that decides formats, partitioning and overwrite semantics."""
from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger(__name__)


def has_geometry(df: DataFrame) -> bool:
    from sedona.spark import GeometryType

    return any(isinstance(f.dataType, GeometryType) for f in df.schema.fields)


def is_geoparquet(path: str) -> bool:
    """True if the table's first data file carries GeoParquet `geo` metadata."""
    import pyarrow.parquet as pq

    root = path.removeprefix("file://")
    if not os.path.isdir(root):
        raise FileNotFoundError(f"table not found: {path}")
    for dirpath, dirnames, files in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if not d.startswith(("_", ".")))
        for f in sorted(files):
            if f.endswith(".parquet") and not f.startswith(("_", ".")):
                return b"geo" in (pq.read_metadata(os.path.join(dirpath, f)).metadata or {})
    raise FileNotFoundError(f"no parquet files under {path}")


def write_table(df: DataFrame, path: str, partition_by: list[str] | None = None, mode: str = "overwrite",
                max_records_per_file: int | None = None, sort_by: list[str] | None = None,
                row_group_mb: int | None = None, replace_all: bool = False) -> None:
    """Write GeoParquet when the frame has a geometry column, Parquet otherwise.

    With partition columns, overwrite is dynamic (set on the session): only the partitions
    present in `df` are replaced, so re-running one country or one tile is idempotent and
    leaves the others alone. A table that every run rebuilds as a whole needs `replace_all`:
    otherwise a country that left the study area keeps its old partition, and readers that
    do not filter by country still see it. Sedona writes GeoParquet 1.1 with a `<geometry>_bbox` covering
    column, which lets DuckDB, Sedona and GDAL skip row groups on spatial filters.
    """
    fmt = "geoparquet" if has_geometry(df) else "parquet"
    if sort_by:
        # H3 ids sort spatially (nearby cells share a prefix), so sorting inside each file
        # clusters row groups in space and their bbox statistics become selective.
        df = df.sortWithinPartitions(*sort_by)
    w = df.write.mode(mode).format(fmt)
    if row_group_mb:
        w = w.option("parquet.block.size", row_group_mb * 1024 * 1024)
    if max_records_per_file:
        w = w.option("maxRecordsPerFile", max_records_per_file)
    if partition_by:
        w = w.partitionBy(*partition_by)
        if replace_all:
            w = w.option("partitionOverwriteMode", "static")  # wins over the session's dynamic setting
    w.save(path)
    log.info("wrote %s (%s, partitions=%s)", path, fmt, partition_by)


def read_table(spark: SparkSession, path: str) -> DataFrame:
    """Read a lake table as GeoParquet (geometry decoded) or plain Parquet.

    The lake is a shared file system (a bind mount in Docker Compose), so the driver can
    look at one file footer to decide. On object storage this would use fsspec instead.
    """
    if is_geoparquet(path):
        return spark.read.format("geoparquet").load(path)
    return spark.read.parquet(path)
