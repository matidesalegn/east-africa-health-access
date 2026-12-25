"""Silver: clean, conformed, spatially joined tables.

- admin_areas: country / region / county polygons, made valid, with parent links.
- population_h3: population per H3 cell (resolution 8), after resolving tile overlaps,
  with country, admin1 and admin2 assigned by point-in-polygon joins.
- facilities: hospitals and primary care facilities from two sources, classified,
  de-duplicated and placed in admin areas. Rejected records go to facilities_rejected.
"""
from __future__ import annotations

import logging
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from health_access import quality as dq
from health_access.config import Config
from health_access.facilities import map_level, name_similarity, normalized_name
from health_access.io import read_table, write_table
from health_access.jobs.common import admin_areas, admin_pieces, hrsl_manifest, overlap_rects

log = logging.getLogger(__name__)

LEVELS = {0: "country", 1: "region", 2: "county"}
MIN_DENSITY = 2.0  # people per km2


def areas_km2(spark: SparkSession, cfg: Config) -> DataFrame:
    return admin_areas(spark, cfg, level=0).select("country", F.col("area_km2").alias("km2"))


# ---------------------------------------------------------------- admin areas
def build_admin_areas(spark: SparkSession, cfg: Config, run_id: str) -> list[dq.CheckResult]:
    div = (read_table(spark, cfg.table("bronze", "overture_divisions"))
           .where((F.col("release") == cfg.overture_release) & F.col("is_land")
                  & F.col("subtype").isin(*LEVELS.values()) & F.col("country").isin(cfg.countries)))
    areas = div.selectExpr(
        "id AS area_id", "country", "subtype",
        "CASE subtype WHEN 'country' THEN 0 WHEN 'region' THEN 1 ELSE 2 END AS level",
        "coalesce(names.common['en'], names.primary) AS name", "names.primary AS name_local",
        "region AS region_code",
        "ST_MakeValid(geometry) AS geometry",
    ).withColumn("area_km2", F.expr("ST_AreaSpheroid(geometry) / 1e6")).cache()

    # Parent links by containment, not by codes: newer regions (e.g. Central Ethiopia) have no
    # ISO 3166-2 code yet, but every county still lies inside one region polygon.
    areas.createOrReplaceTempView("areas")
    parents = spark.sql("""
        SELECT c.area_id, p.area_id AS parent_id
        FROM areas c JOIN areas p
          ON p.level = c.level - 1 AND p.country = c.country
         AND ST_Contains(p.geometry, ST_PointOnSurface(c.geometry))
    """).groupBy("area_id").agg(F.min("parent_id").alias("parent_id"))
    out = (areas.join(parents, "area_id", "left")
           .withColumn("run_id", F.lit(run_id)))
    write_table(out.repartition("country"), cfg.table("silver", "admin_areas"), partition_by=["country"])
    # Pieces for point-in-polygon joins, computed once and reused by every join below.
    write_table(subdivided(admin_areas(spark, cfg)).repartition("country"), cfg.table("silver", "admin_area_pieces"),
                partition_by=["country"])

    written = admin_areas(spark, cfg)
    per_country = {r.country: r.n for r in written.where("level = 0").groupBy("country").agg(
        F.count("*").alias("n")).collect()}
    orphans = written.where("level > 0 AND parent_id IS NULL").count()
    areas.unpersist()
    return [
        dq.unique(written, "admin_areas", ["area_id"]),
        dq.valid_geometries(written, "admin_areas"),
        dq.CheckResult("admin_areas", "one_country_polygon_each",
                       all(per_country.get(c) == 1 for c in cfg.countries), len(per_country), len(cfg.countries),
                       details=str(per_country)),
        dq.CheckResult("admin_areas", "areas_without_parent", orphans == 0, orphans, 0, severity="warn"),
    ]


# ---------------------------------------------------------------- population
def resolved_pixels(spark: SparkSession, cfg: Config) -> tuple[DataFrame, int]:
    """Pixel centres (lon, lat, population) after resolving overlapping tile edges.

    Adjacent tiles overlap by a few dozen pixels. As in the VRT mosaic, the later tile's
    populated pixel wins. Only pixels flagged `in_overlap` at ingest go through the shuffle
    that resolves this; every other pixel streams straight through.
    """
    manifest = hrsl_manifest(cfg)
    tile_ids = [int(t["vrt_order"]) for t in manifest["tiles"]]
    tiles = read_table(spark, cfg.table("bronze", "hrsl_tiles")).where(F.col("tile_id").isin(tile_ids))
    pix = read_table(spark, cfg.table("bronze", "population_pixels")).where(F.col("tile_id").isin(tile_ids))
    px = pix.join(F.broadcast(tiles.select("tile_id", "vrt_order", "x0", "dx", "y0", "dy")), "tile_id").select(
        "vrt_order", "population", "in_overlap",
        (F.col("x0") + (F.col("col") + 0.5) * F.col("dx")).alias("lon"),
        (F.col("y0") + (F.col("row") + 0.5) * F.col("dy")).alias("lat"),
    )
    g = manifest["grid"]
    resolved = (px.where("in_overlap")
                .withColumn("gx", F.floor((F.col("lon") - g["x0"]) / g["dx"]).cast("long"))
                .withColumn("gy", F.floor((F.col("lat") - g["y0"]) / g["dy"]).cast("long"))
                .groupBy("gx", "gy")
                .agg(F.max_by(F.struct("lon", "lat", "population"), "vrt_order").alias("p"))
                .select("p.lon", "p.lat", "p.population"))
    rest = px.where("NOT in_overlap").select("lon", "lat", "population")
    return rest.unionByName(resolved), len(overlap_rects(manifest["tiles"]))


MAX_VERTICES = 256


def subdivided(areas: DataFrame) -> DataFrame:
    """Admin polygons cut into pieces of at most MAX_VERTICES vertices.

    A coastline or a river border can have tens of thousands of vertices, and a
    point-in-polygon test walks them all. Small pieces keep each test cheap and make the
    spatial index far more selective; the pieces keep their area_id.
    """
    return areas.select("area_id", "country", "level",
                        F.expr(f"ST_SubDivideExplode(geometry, {MAX_VERTICES})").alias("geometry"))


def _assign(spark: SparkSession, points: DataFrame, key: str, areas: DataFrame, level: int) -> DataFrame:
    """area_id at one admin level for each point (smallest id if a point sits on a shared edge)."""
    points.select(key, "geometry").createOrReplaceTempView("pts")
    areas.where(F.col("level") == level).select("area_id", "country", "geometry").createOrReplaceTempView("lvl")
    col = "country" if level == 0 else f"admin{level}_id"
    pick = "a.country" if level == 0 else "a.area_id"
    return spark.sql(f"""
        SELECT /*+ BROADCAST(a) */ p.{key}, {pick} AS {col}
        FROM pts p JOIN lvl a ON ST_Intersects(a.geometry, p.geometry)
    """).groupBy(key).agg(F.min(col).alias(col))


def assign_admin(spark: SparkSession, points: DataFrame, key: str, pieces: DataFrame) -> DataFrame:
    """Add country, admin1_id, admin2_id (NULL where a level has no polygon there).

    `pieces` are subdivided admin polygons; `points` should be cached by the caller, since
    it is read once per level.
    """
    out = points
    for level in (0, 1, 2):
        out = out.join(_assign(spark, points, key, pieces, level), key, "left")
    return out


def build_population(spark: SparkSession, cfg: Config, run_id: str) -> list[dq.CheckResult]:
    res = cfg.h3_resolution
    pixels, n_overlaps = resolved_pixels(spark, cfg)
    cells = (pixels
             .select(F.expr(f"ST_H3CellIDs(ST_Point(lon, lat), {res}, false)[0]").alias("h3"), "population")
             .groupBy("h3")
             .agg(F.sum("population").alias("population"), F.count("*").alias("pixels"))
             .withColumn("geometry", F.expr("ST_Centroid(ST_H3ToGeom(array(h3))[0])"))
             .cache())
    t0 = time.time()
    total_in = cells.agg(F.sum("population")).first()[0] or 0.0
    log.info("population: pixels to %d H3 cells in %.0f s", cells.count(), time.time() - t0)
    t0 = time.time()
    areas = admin_pieces(spark, cfg).cache()
    assigned = assign_admin(spark, cells, "h3", areas).cache()
    log.info("population: admin assignment of %d cells in %.0f s", assigned.count(), time.time() - t0)
    in_study = assigned.where(F.col("country").isNotNull()).withColumn("run_id", F.lit(run_id))
    write_table(in_study.repartition("country"), cfg.table("silver", "population_h3"), partition_by=["country"],
                sort_by=["h3"], row_group_mb=16)

    written = read_table(spark, cfg.table("silver", "population_h3")).where(F.col("country").isin(cfg.countries))
    agg = written.agg(F.sum("population").alias("pop"), F.count("*").alias("n"),
                      F.sum(F.when(F.col("admin1_id").isNull(), F.col("population")).otherwise(0)).alias("no_a1"),
                      ).first()
    outside = assigned.where(F.col("country").isNull()).agg(F.sum("population")).first()[0] or 0.0
    # Coverage check: a country whose population layer is mostly missing shows up as an
    # implausibly low density (the least dense study country has well over 10 people/km2).
    density = {r.country: r.d for r in written.groupBy("country").agg(F.sum("population").alias("p")).join(
        areas_km2(spark, cfg), "country").select("country", (F.col("p") / F.col("km2")).alias("d")).collect()}
    sparse = sorted(c for c in cfg.countries if density.get(c, 0.0) < MIN_DENSITY)
    log.info("population cells: %d in study area (%.0f people), %.0f people in cells outside it, "
             "%d tile overlap rectangles resolved", agg.n, agg.pop, outside, n_overlaps)
    for df in (cells, areas, assigned):
        df.unpersist()
    return [
        dq.unique(written, "population_h3", ["h3"]),
        dq.row_count_at_least(written, "population_h3", 1),
        # Every person read from bronze is either in a study-area cell or counted as outside.
        dq.close_to(agg.pop + outside, total_in, "population_h3", "population_conserved", rel_tol=1e-9),
        dq.ratio_at_most(agg.no_a1 or 0.0, agg.pop, "population_h3", "population_without_admin1", 0.01,
                         severity="warn"),
        dq.CheckResult("population_h3", "population_density_plausible", not sparse, len(sparse), 0,
                       severity="warn", details=", ".join(f"{c}={density.get(c, 0):.2f}/km2" for c in sparse)),
    ]


# ---------------------------------------------------------------- facilities
def candidate_facilities(spark: SparkSession, cfg: Config) -> DataFrame:
    rel = F.col("release") == cfg.overture_release
    places = read_table(spark, cfg.table("bronze", "overture_places")).where(rel).select(
        F.concat(F.lit("place:"), F.col("id")).alias("facility_id"),
        F.lit("overture_places").alias("source"),
        F.col("sources")[0]["dataset"].alias("source_dataset"),
        F.col("names.primary").alias("name"),
        F.col("basic_category").alias("category"),
        map_level("basic_category", cfg.facilities.place_level()).alias("level"),
        F.col("confidence"),
        F.col("operating_status"),
        F.col("geometry"),
    )
    land_use = read_table(spark, cfg.table("bronze", "overture_land_use")).where(rel).select(
        F.concat(F.lit("osm:"), F.col("id")).alias("facility_id"),
        F.lit("osm_land_use").alias("source"),
        F.col("sources")[0]["dataset"].alias("source_dataset"),
        F.col("names.primary").alias("name"),
        F.col("class").alias("category"),
        map_level("class", cfg.facilities.land_use_level()).alias("level"),
        F.lit(None).cast("double").alias("confidence"),
        F.lit(None).cast("string").alias("operating_status"),
        # A hospital's grounds are a polygon; its representative point is inside it.
        F.expr("ST_PointOnSurface(ST_MakeValid(geometry))").alias("geometry"),
    )
    out = places.unionByName(land_use)
    if cfg.facilities.extra_facility_csv:
        out = out.unionByName(extra_facilities(spark, cfg.facilities.extra_facility_csv))
    return out


def extra_facilities(spark: SparkSession, path: str) -> DataFrame:
    """A master facility list (CSV: id, name, level, lon, lat) in the candidate schema."""
    src = path.rsplit("/", 1)[-1].removesuffix(".csv")
    df = spark.read.option("header", True).schema(
        "id STRING, name STRING, level STRING, lon DOUBLE, lat DOUBLE").csv(path)
    return df.select(
        F.concat(F.lit(f"{src}:"), F.col("id")).alias("facility_id"),
        F.lit("extra").alias("source"), F.lit(src).alias("source_dataset"), F.col("name"),
        F.col("level").alias("category"),
        F.when(F.col("level").isin("hospital", "primary_care"), F.col("level")).alias("level"),
        F.lit(None).cast("double").alias("confidence"), F.lit(None).cast("string").alias("operating_status"),
        F.expr("CASE WHEN lon BETWEEN -180 AND 180 AND lat BETWEEN -90 AND 90 THEN ST_Point(lon, lat) END")
        .alias("geometry"),
    )


def reject_reason(cfg: Config) -> F.Column:
    return (F.when(F.col("geometry").isNull() | F.expr("ST_IsEmpty(geometry)"), "invalid_geometry")
            .when(F.col("level").isNull(), "out_of_scope_category")
            .when(F.col("operating_status").isin("permanently_closed", "temporarily_closed"), "closed")
            .when(F.col("confidence") < cfg.facilities.min_place_confidence, "low_confidence"))


def find_duplicates(spark: SparkSession, df: DataFrame, radius_m: float) -> DataFrame:
    """facility_ids that duplicate a better record of the same level within radius_m.

    "Better" = a master facility list first, then mapped OSM grounds, then named, then higher
    confidence, then id, so the choice is deterministic. Names must be similar unless one side has no distinctive name.
    """
    ranked = df.withColumn("norm", normalized_name(F.col("name"))).withColumn(
        "rank_key", F.struct(
            F.when(F.col("source") == "extra", 0).when(F.col("source") == "osm_land_use", 1).otherwise(2)
            .alias("src"),
            F.when(F.length("norm") > 0, 0).otherwise(1).alias("unnamed"),
            (-F.coalesce(F.col("confidence"), F.lit(1.0))).alias("conf"),
            F.col("facility_id").alias("id")))
    # Distance join on a degree buffer (index-friendly), then the exact spheroid distance.
    # One join per level: with `a.level = b.level` in the condition, Spark would plan a hash
    # join on level and evaluate the distance for every pair of the same level instead.
    deg = radius_m / 111_000 * 1.5
    found = None
    for (level,) in ranked.select("level").distinct().collect():
        ranked.where(F.col("level") == level).createOrReplaceTempView("fac")
        pairs = spark.sql(f"""
            SELECT a.facility_id, a.norm AS a_norm, b.norm AS b_norm,
                   ST_DistanceSpheroid(a.geometry, b.geometry) AS d
            FROM fac a JOIN fac b
              ON ST_DWithin(a.geometry, b.geometry, {deg}) AND a.rank_key > b.rank_key
        """)
        dup = (pairs.where(F.col("d") <= radius_m)
               .where(name_similarity(F.col("a_norm"), F.col("b_norm")) >= 0.8)
               .select("facility_id").distinct()).localCheckpoint()
        found = dup if found is None else found.unionByName(dup)
    return found if found is not None else ranked.select("facility_id").limit(0)


def build_facilities(spark: SparkSession, cfg: Config, run_id: str) -> list[dq.CheckResult]:
    t0 = time.time()
    cand = candidate_facilities(spark, cfg).withColumn("reject_reason", reject_reason(cfg)).cache()
    accepted = cand.where(F.col("reject_reason").isNull()).drop("reject_reason")
    dups = find_duplicates(spark, accepted, cfg.facilities.dedup_radius_m)
    flagged = accepted.join(dups.withColumn("is_dup", F.lit(True)), "facility_id", "left").cache()
    log.info("facilities: %d candidates classified and de-duplicated in %.0f s", flagged.count(), time.time() - t0)
    kept = flagged.where(F.col("is_dup").isNull()).drop("is_dup")
    rejected = (cand.where(F.col("reject_reason").isNotNull())
                .unionByName(flagged.where("is_dup").drop("is_dup").withColumn("reject_reason", F.lit("duplicate"))))

    areas = admin_pieces(spark, cfg).cache()
    placed = (assign_admin(spark, kept, "facility_id", areas)
              # Facilities in neighbouring countries stay: people near a border may use them.
              .withColumn("in_study_area", F.col("country").isNotNull())
              .withColumn("partition_country", F.coalesce(F.col("country"), F.lit("outside")))
              .withColumn("run_id", F.lit(run_id)))
    # The whole table is rebuilt from the study area of this run. Gold reads it without a country
    # filter (facilities across a border count), so partitions of an earlier study area must go.
    write_table(placed.repartition("partition_country"), cfg.table("silver", "facilities"),
                partition_by=["partition_country"], replace_all=True)
    # repartition(1), not coalesce(1): coalesce would also run the upstream joins in one task.
    write_table(rejected.withColumn("run_id", F.lit(run_id)).repartition(1), cfg.table("silver", "facilities_rejected"))

    written = read_table(spark, cfg.table("silver", "facilities"))
    by_reason = {r.reject_reason: r.n for r in read_table(spark, cfg.table("silver", "facilities_rejected"))
                 .groupBy("reject_reason").agg(F.count("*").alias("n")).collect()}
    n_cand = cand.count()
    per_country = {r.country: r.n for r in written.where("in_study_area").groupBy("country")
                   .agg(F.count("*").alias("n")).collect()}
    log.info("facilities: %d candidates, kept %d, rejected %s, per country %s",
             n_cand, written.count(), by_reason, per_country)
    for df in (cand, areas, flagged):
        df.unpersist()
    return [
        dq.unique(written, "facilities", ["facility_id"]),
        dq.not_null(written, "facilities", ["facility_id", "level", "geometry"]),
        dq.CheckResult("facilities", "every_study_country_has_facilities",
                       all(per_country.get(c, 0) > 0 for c in cfg.countries), len(per_country), len(cfg.countries),
                       details=str(per_country)),
        dq.ratio_at_most(by_reason.get("duplicate", 0), n_cand, "facilities", "duplicate_share", 0.3, severity="warn"),
    ]


def run(spark: SparkSession, cfg: Config, run_id: str) -> list[dq.CheckResult]:
    results = build_admin_areas(spark, cfg, run_id)
    results += build_population(spark, cfg, run_id)
    results += build_facilities(spark, cfg, run_id)
    return results
