"""Gold: access indicators ready for planners, dashboards and maps.

- cell_access: every populated H3 cell with the distance to its nearest facility and its
  nearest hospital (great-circle on the WGS84 spheroid), and its distance band.
- admin_access: per country, region and county: people within each distance band, share
  within the headline distance, population-weighted median distance, facility counts.
- underserved_hotspots: coarse H3 cells where most people live beyond `underserved_km`,
  ranked per country. These are where a new facility would reach the most people.
- access_grid: cell_access rolled up to the hotspot resolution, with hexagon polygons, for maps.
"""
from __future__ import annotations

import logging

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from health_access import quality as dq
from health_access.config import Config
from health_access.io import read_table, write_table
from health_access.jobs.common import admin_areas

log = logging.getLogger(__name__)

def nearest(spark: SparkSession, cells: DataFrame, facilities: DataFrame, prefix: str, k: int = 5) -> DataFrame:
    """Nearest facility per cell: Sedona KNN join, then exact spheroid re-ranking.

    A planar KNN on longitude/latitude is fast but measures degrees, and a degree of
    longitude shrinks away from the equator, so the planar nearest is sometimes not the
    true nearest. Taking k planar candidates and re-ranking them by spheroid distance fixes
    that at a fraction of the cost of a spheroid KNN; `health-access-bench --only nearest`
    measures how many cells each k gets wrong against the exact answer.
    """
    cells.select("h3", "geometry").createOrReplaceTempView("q")
    facilities.select("facility_id", "geometry").createOrReplaceTempView("o")
    cand = spark.sql(f"""
        SELECT q.h3, o.facility_id, ST_DistanceSpheroid(q.geometry, o.geometry) AS d
        FROM q JOIN o ON ST_KNN(q.geometry, o.geometry, {k}, false)
    """)
    w = Window.partitionBy("h3").orderBy("d", "facility_id")
    return (cand.withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .select("h3", F.col("facility_id").alias(f"nearest_{prefix}_id"),
                    (F.col("d") / 1000).alias(f"dist_{prefix}_km")))


def band_label(dist: Column, bands: list[float]) -> Column:
    expr = None
    lo = 0.0
    for b in bands:
        label = f"{lo:g}-{b:g} km"
        expr = F.when(dist <= b, label) if expr is None else expr.when(dist <= b, label)
        lo = b
    return expr.otherwise(f">{bands[-1]:g} km")


def build_cell_access(spark: SparkSession, cfg: Config, run_id: str) -> DataFrame:
    cells = read_table(spark, cfg.table("silver", "population_h3")).where(F.col("country").isin(cfg.countries))
    fac = read_table(spark, cfg.table("silver", "facilities"))
    any_ = nearest(spark, cells, fac, "facility", cfg.knn_candidates)
    hosp = nearest(spark, cells, fac.where(F.col("level") == "hospital"), "hospital", cfg.knn_candidates)
    out = (cells.join(any_, "h3").join(hosp, "h3", "left")
           .withColumn("band", band_label(F.col("dist_facility_km"), cfg.distance_bands_km))
           .withColumn("run_id", F.lit(run_id)))
    write_table(out.repartition("country"), cfg.table("gold", "cell_access"), partition_by=["country"],
                sort_by=["h3"], row_group_mb=16)
    return read_table(spark, cfg.table("gold", "cell_access")).where(F.col("country").isin(cfg.countries))


def weighted_median(df: DataFrame, keys: list[str], value: str, weight: str) -> DataFrame:
    """Population-weighted median of `value` per group: the value at which half the weight is reached."""
    w = Window.partitionBy(*keys).orderBy(value).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    tot = Window.partitionBy(*keys)
    return (df.withColumn("_cum", F.sum(weight).over(w)).withColumn("_tot", F.sum(weight).over(tot))
            .where(F.col("_cum") >= F.col("_tot") / 2)
            .groupBy(*keys).agg(F.min(value).alias(f"median_{value}")))


def build_admin_access(spark: SparkSession, cfg: Config, cell_access: DataFrame, run_id: str) -> DataFrame:
    areas = admin_areas(spark, cfg)
    fac = read_table(spark, cfg.table("silver", "facilities")).where("in_study_area")
    frames = []
    for level, col in ((0, "country"), (1, "admin1_id"), (2, "admin2_id")):
        c = cell_access.where(F.col(col).isNotNull()).withColumn("area_id_key", F.col(col))
        metrics = [F.sum("population").alias("population"), F.count("*").alias("populated_cells")]
        for b in cfg.distance_bands_km:
            metrics.append(F.sum(F.when(F.col("dist_facility_km") <= b, F.col("population")).otherwise(0))
                           .alias(f"pop_within_{b:g}km"))
        g = c.groupBy("area_id_key").agg(*metrics)
        med = (weighted_median(c, ["area_id_key"], "dist_facility_km", "population")
               .join(weighted_median(c.where(F.col("dist_hospital_km").isNotNull()), ["area_id_key"],
                                     "dist_hospital_km", "population"), "area_id_key", "left"))
        fc = (fac.where(F.col(col).isNotNull()).groupBy(F.col(col).alias("area_id_key"))
              .agg(F.count("*").alias("facilities"),
                   F.sum(F.when(F.col("level") == "hospital", 1).otherwise(0)).alias("hospitals")))
        lv = areas.where(F.col("level") == level)
        key = "country" if level == 0 else "area_id"
        frames.append(lv.join(g, lv[key] == g["area_id_key"], "left").drop("area_id_key")
                      .join(med, lv[key] == med["area_id_key"], "left").drop("area_id_key")
                      .join(fc, lv[key] == fc["area_id_key"], "left").drop("area_id_key"))
    out = frames[0].unionByName(frames[1]).unionByName(frames[2])
    out = out.fillna(0, subset=["population", "populated_cells", "facilities", "hospitals"]
                     + [f"pop_within_{b:g}km" for b in cfg.distance_bands_km])
    for b in cfg.distance_bands_km:
        out = out.withColumn(f"share_within_{b:g}km",
                             F.when(F.col("population") > 0, F.col(f"pop_within_{b:g}km") / F.col("population")))
    out = (out.withColumn("facilities_per_100k", F.when(F.col("population") > 0,
                                                        F.col("facilities") / F.col("population") * 1e5))
           .withColumn("geometry", F.expr("ST_SimplifyPreserveTopology(geometry, 0.005)"))
           .drop("run_id").withColumn("run_id", F.lit(run_id)))
    write_table(out.repartition("country"), cfg.table("gold", "admin_access"), partition_by=["country"])
    return read_table(spark, cfg.table("gold", "admin_access")).where(F.col("country").isin(cfg.countries))


def build_hotspots(spark: SparkSession, cfg: Config, cell_access: DataFrame, run_id: str) -> DataFrame:
    res = cfg.hotspot_resolution
    under = cell_access.where(F.col("dist_facility_km") > cfg.underserved_km)
    # Sedona has no H3 parent function; the coarse cell containing the fine cell's centroid
    # is used instead (H3 cells do not nest exactly, so this is the usual approximation).
    hs = (under.withColumn("hotspot_h3", F.expr(f"ST_H3CellIDs(geometry, {res}, false)[0]"))
          .groupBy("country", "hotspot_h3")
          .agg(F.sum("population").alias("underserved_population"),
               F.sum(F.col("population") * F.col("dist_facility_km")).alias("_pd"),
               F.max("dist_facility_km").alias("max_dist_km"),
               F.max_by("admin1_id", "population").alias("admin1_id"),
               F.max_by("admin2_id", "population").alias("admin2_id"))
          .withColumn("mean_dist_km", F.col("_pd") / F.col("underserved_population")).drop("_pd")
          .withColumn("rank", F.row_number().over(
              Window.partitionBy("country").orderBy(F.desc("underserved_population"), "hotspot_h3")))
          .where(F.col("rank") <= cfg.top_hotspots_per_country))
    names = admin_areas(spark, cfg).select("area_id", "name")
    out = (hs.join(names.withColumnRenamed("area_id", "admin1_id").withColumnRenamed("name", "admin1_name"),
                   "admin1_id", "left")
           .join(names.withColumnRenamed("area_id", "admin2_id").withColumnRenamed("name", "admin2_name"),
                 "admin2_id", "left")
           .withColumn("geometry", F.expr("ST_H3ToGeom(array(hotspot_h3))[0]"))
           .withColumn("run_id", F.lit(run_id)))
    write_table(out.coalesce(1), cfg.table("gold", "underserved_hotspots"))
    return read_table(spark, cfg.table("gold", "underserved_hotspots"))


def build_access_grid(spark: SparkSession, cfg: Config, cell_access: DataFrame, run_id: str) -> None:
    res, k = cfg.hotspot_resolution, cfg.headline_km
    grid = (cell_access.withColumn("grid_h3", F.expr(f"ST_H3CellIDs(geometry, {res}, false)[0]"))
            .groupBy("country", "grid_h3")
            .agg(F.sum("population").alias("population"),
                 (F.sum(F.col("population") * F.col("dist_facility_km")) / F.sum("population")).alias("mean_dist_km"),
                 (F.sum(F.when(F.col("dist_facility_km") <= k, F.col("population")).otherwise(0))
                  / F.sum("population")).alias(f"share_within_{k:g}km"))
            .withColumn("geometry", F.expr("ST_H3ToGeom(array(grid_h3))[0]"))
            .withColumn("run_id", F.lit(run_id)))
    write_table(grid.repartition("country"), cfg.table("gold", "access_grid"), partition_by=["country"])


def run(spark: SparkSession, cfg: Config, run_id: str) -> list[dq.CheckResult]:
    cell_access = build_cell_access(spark, cfg, run_id).cache()
    silver_pop = read_table(spark, cfg.table("silver", "population_h3")).where(
        F.col("country").isin(cfg.countries)).agg(F.sum("population")).first()[0]
    gold_pop = cell_access.agg(F.sum("population")).first()[0]
    admin = build_admin_access(spark, cfg, cell_access, run_id)
    hotspots = build_hotspots(spark, cfg, cell_access, run_id)
    build_access_grid(spark, cfg, cell_access, run_id)

    k = cfg.headline_km
    country = admin.where("level = 0")
    bad_share = admin.where(f"share_within_{k:g}km < 0 OR share_within_{k:g}km > 1").count()
    # Within one country, regions must add up to the country (a check on the admin joins).
    sums = (admin.where("level = 1").groupBy("country").agg(F.sum("population").alias("regions"))
            .join(country.select("country", F.col("population").alias("national")), "country"))
    worst = sums.select(F.max(F.abs(F.col("regions") - F.col("national")) / F.col("national"))).first()[0] or 0.0
    results = [
        dq.unique(cell_access, "cell_access", ["h3"]),
        dq.not_null(cell_access, "cell_access", ["dist_facility_km", "nearest_facility_id"]),
        dq.in_range(cell_access, "cell_access", "dist_facility_km", 0, 2000),
        dq.close_to(gold_pop, silver_pop, "cell_access", "population_matches_silver", rel_tol=1e-9),
        dq.CheckResult("admin_access", "shares_in_unit_interval", bad_share == 0, bad_share, 0),
        dq.CheckResult("admin_access", "regions_sum_to_country", worst <= 0.01, round(worst, 6), 0.01,
                       severity="warn"),
        dq.row_count_at_least(hotspots, "underserved_hotspots", 0, severity="warn"),
    ]
    cell_access.unpersist()
    return results
