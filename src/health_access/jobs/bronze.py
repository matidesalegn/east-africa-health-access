"""Bronze: land Overture extracts and HRSL population pixels as published.

- overture_divisions / overture_places / overture_land_use: GeoParquet, partitioned by
  Overture release, columns as extracted plus lineage (release, run_id, ingested_at).
- hrsl_tiles: one row per population tile (bounds, geotransform, VRT order, checksum).
- population_pixels: one row per populated 30 m pixel, stored as integer (row, col) in its
  tile's grid plus the population value. That is lossless (coordinates are recomputed from
  the tile geotransform) and about four times smaller than storing longitude and latitude.
  Pixels are read in parallel: every Spark task reads one chunk of COG blocks with rasterio.
  `in_overlap` flags pixels where this tile overlaps another downloaded tile, computed in
  numpy during the read; silver resolves only those.
"""
from __future__ import annotations

import json
import logging
import time
from pathlib import Path

import numpy as np
import pyarrow as pa
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from health_access import quality as dq
from health_access.config import Config
from health_access.io import read_table, write_table
from health_access.jobs.common import hrsl_manifest, overlap_rects, study_area_shape
from health_access.raster import Chunk, GridInfo, grid_info, in_rects, pixel_centres, plan_chunks, read_chunk

log = logging.getLogger(__name__)

OVERTURE_TABLES = {
    "overture_divisions": "divisions.parquet",
    "overture_places": "places_health.parquet",
    "overture_land_use": "land_use_medical.parquet",
}
DENSE_PIXEL = 1000
PIXEL_SCHEMA = "tile_id INT, row INT, col INT, population DOUBLE, in_overlap BOOLEAN"


def overture(spark: SparkSession, cfg: Config, run_id: str) -> list[dq.CheckResult]:
    results = []
    for table, file in OVERTURE_TABLES.items():
        df = (spark.read.format("geoparquet").load(f"{cfg.overture_landing}/{file}")
              .drop("bbox")  # Sedona writes its own GeoParquet 1.1 covering column
              .withColumn("release", F.lit(cfg.overture_release))
              .withColumn("run_id", F.lit(run_id))
              .withColumn("ingested_at", F.current_timestamp()))
        write_table(df.coalesce(4), cfg.table("bronze", table), partition_by=["release"])
        written = read_table(spark, cfg.table("bronze", table)).where(F.col("release") == cfg.overture_release)
        results += [dq.row_count_at_least(written, table, 1), dq.unique(written, table, ["id"]),
                    dq.not_null(written, table, ["id", "geometry"])]
    return results


def _read_chunks(batches):
    """mapInArrow body: each input row is one chunk to read; output is populated pixels."""
    for batch in batches:
        for t in batch.to_pylist():
            grid = GridInfo(0, 0, 0, t["x0"], t["dx"], t["y0"], t["dy"])
            rects = json.loads(t["overlaps"])
            for rows, cs, pop in read_chunk(t["path"], Chunk(t["row_off"], t["col_off"], t["height"], t["width"])):
                flag = in_rects(*pixel_centres(grid, rows, cs), rects) if rects else np.zeros(len(pop), bool)
                yield pa.RecordBatch.from_arrays(
                    [pa.array(np.full(len(pop), t["tile_id"], dtype=np.int32)), pa.array(rows), pa.array(cs),
                     pa.array(pop), pa.array(flag)],
                    names=["tile_id", "row", "col", "population", "in_overlap"])


def population(spark: SparkSession, cfg: Config, run_id: str) -> list[dq.CheckResult]:
    manifest = hrsl_manifest(cfg)
    area = study_area_shape(spark, cfg)
    tiles, tasks = [], []
    for e in manifest["tiles"]:
        others = [o for o in manifest["tiles"] if o["name"] != e["name"]]
        overlaps = json.dumps([r for o in others for r in overlap_rects([e, o])])
        path = str(Path(cfg.hrsl_landing) / e["name"])
        g = grid_info(path)
        tile_id = int(e["vrt_order"])
        tiles.append((tile_id, e["name"], e["vrt_order"], e["xmin"], e["ymin"], e["xmax"], e["ymax"],
                      g.x0, g.dx, g.y0, g.dy, g.width, g.height, g.block, e["sha256"], run_id))
        chunks = plan_chunks(g, cfg.chunk_blocks, area)
        tasks += [(tile_id, path, ch.row_off, ch.col_off, ch.height, ch.width, g.x0, g.dx, g.y0, g.dy, overlaps)
                  for ch in chunks]
        log.info("%s: %d of %d chunks intersect the study area", e["name"], len(chunks),
                 len(plan_chunks(g, cfg.chunk_blocks)))

    tiles_df = spark.createDataFrame(tiles, "tile_id INT, name STRING, vrt_order INT, xmin DOUBLE, ymin DOUBLE, "
                                            "xmax DOUBLE, ymax DOUBLE, x0 DOUBLE, dx DOUBLE, y0 DOUBLE, dy DOUBLE, "
                                            "width INT, height INT, block INT, sha256 STRING, run_id STRING")
    write_table(tiles_df.coalesce(1), cfg.table("bronze", "hrsl_tiles"))

    t0 = time.time()
    tasks_df = spark.createDataFrame(tasks, "tile_id INT, path STRING, row_off INT, col_off INT, height INT, "
                                            "width INT, x0 DOUBLE, dx DOUBLE, y0 DOUBLE, dy DOUBLE, overlaps STRING"
                                     ).repartition(len(tasks))
    pixels = tasks_df.mapInArrow(_read_chunks, PIXEL_SCHEMA)
    write_table(pixels, cfg.table("bronze", "population_pixels"), partition_by=["tile_id"],
                max_records_per_file=20_000_000)
    log.info("population pixels: %d chunks read in %.0f s", len(tasks), time.time() - t0)

    written = read_table(spark, cfg.table("bronze", "population_pixels")).where(
        F.col("tile_id").isin([t[0] for t in tiles]))
    dense = F.col("population") > DENSE_PIXEL
    stats = written.agg(F.count("*").alias("n"), F.min("population").alias("lo"), F.max("population").alias("hi"),
                        F.sum("population").alias("pop"),
                        F.sum(F.when(dense, F.col("population")).otherwise(0)).alias("dense_pop"),
                        F.sum(F.when(dense, 1).otherwise(0)).alias("dense_n")).first()
    return [
        dq.CheckResult("population_pixels", "row_count_at_least", stats.n >= 1, stats.n, 1),
        dq.CheckResult("population_pixels", "population_positive", (stats.lo or 0) > 0, stats.lo or 0, 0),
        # A 30 m pixel with more than 1,000 people is not a city block: HRSL spreads census
        # counts over detected buildings, so an area where few buildings were detected gets
        # a few extreme pixels. Totals stay census-consistent, so they are kept and counted.
        dq.ratio_at_most(stats.dense_pop or 0.0, stats.pop or 1.0, "population_pixels",
                         f"population_in_pixels_over_{DENSE_PIXEL}", 0.005, severity="warn"),
        dq.CheckResult("population_pixels", "max_population_per_pixel", True, stats.hi or 0,
                       details=f"{stats.dense_n} pixels over {DENSE_PIXEL}", severity="info"),
    ]


def run(spark: SparkSession, cfg: Config, run_id: str) -> list[dq.CheckResult]:
    return overture(spark, cfg, run_id) + population(spark, cfg, run_id)
