"""Helpers shared by the jobs."""
from __future__ import annotations

import json
from pathlib import Path

import shapely
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from health_access.config import Config
from health_access.io import read_table


def hrsl_manifest(cfg: Config) -> dict:
    path = Path(cfg.hrsl_landing) / "_manifest.json"
    if not path.exists():
        raise FileNotFoundError(f"{path} missing: run `health-access download-population` first")
    return json.loads(path.read_text())


def admin_areas(spark: SparkSession, cfg: Config, level: int | None = None) -> DataFrame:
    df = read_table(spark, cfg.table("silver", "admin_areas")).where(F.col("country").isin(cfg.countries))
    return df if level is None else df.where(F.col("level") == level)


def admin_pieces(spark: SparkSession, cfg: Config) -> DataFrame:
    return read_table(spark, cfg.table("silver", "admin_area_pieces")).where(F.col("country").isin(cfg.countries))


def study_area_shape(spark: SparkSession, cfg: Config, tolerance: float = 0.01) -> shapely.Geometry:
    """Union of the study countries, simplified and slightly buffered, for planning reads."""
    rows = (read_table(spark, cfg.table("bronze", "overture_divisions"))
            .where((F.col("release") == cfg.overture_release) & (F.col("subtype") == "country")
                   & F.col("country").isin(cfg.countries))
            .selectExpr("ST_AsBinary(geometry) AS wkb").collect())
    if not rows:
        raise RuntimeError(f"no country polygons for {cfg.countries} in bronze; run the bronze job first")
    area = shapely.union_all([shapely.from_wkb(bytes(r.wkb)) for r in rows])
    return area.simplify(tolerance).buffer(2 * tolerance)


def overlap_rects(tiles: list[dict]) -> list[tuple[float, float, float, float]]:
    """(xmin, ymin, xmax, ymax) of every area where two population tiles overlap."""
    rects = []
    for i, a in enumerate(tiles):
        for b in tiles[i + 1:]:
            xmin, xmax = max(a["xmin"], b["xmin"]), min(a["xmax"], b["xmax"])
            ymin, ymax = max(a["ymin"], b["ymin"]), min(a["ymax"], b["ymax"])
            if xmin < xmax and ymin < ymax:
                rects.append((xmin, ymin, xmax, ymax))
    return rects
