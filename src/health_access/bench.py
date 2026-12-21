"""Engineering experiments on the real lake: `health-access-bench [--sample|--countries ..]`.

Each experiment answers one design question with A/B variants of the same computation on
the same data. Timed actions write to Spark's `noop` sink, so only the computation is timed.
Every variant runs `--repeats` times and the median is reported. Results go to
benchmarks/results/ as JSON and Markdown, with the cluster shape they were measured on.

1. nearest:   which nearest-facility method is fast AND exact?
2. admin_join: broadcast index join vs partitioned spatial join vs nested loop.
3. overlap:   resolve tile overlaps with a shuffle of overlap pixels only vs all pixels.
4. layout:    does sorting by H3 make GeoParquet bbox statistics selective?
5. h3_error:  how much does aggregating to H3 cells change the access indicator,
              compared with exact pixel-level distances?
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import statistics
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from health_access import config as config_mod
from health_access.io import read_table
from health_access.jobs.silver import resolved_pixels
from health_access.session import build_session

log = logging.getLogger("health_access.bench")
OUT = Path(os.environ.get("BENCH_DIR", "benchmarks/results"))
EARTH_RADIUS_M = 6_371_008.8


def timed(fn: Callable[[], object], repeats: int) -> dict:
    runs = []
    for _ in range(repeats):
        t0 = time.time()
        fn()
        runs.append(round(time.time() - t0, 2))
    return {"seconds": statistics.median(runs), "runs": runs}


def noop(df: DataFrame) -> None:
    df.write.mode("overwrite").format("noop").save()


# ----------------------------------------------------------------- 1. nearest
def _knn(spark, k: int, spheroid: bool) -> DataFrame:
    df = spark.sql(f"""
        SELECT q.h3, o.facility_id, ST_DistanceSpheroid(q.geometry, o.geometry) AS d
        FROM q JOIN o ON ST_KNN(q.geometry, o.geometry, {k}, {str(spheroid).lower()})""")
    if k == 1:
        return df
    return df.groupBy("h3").agg(F.min_by(F.struct("facility_id", "d"), "d").alias("b")).select("h3", "b.*")


def _balltree(spark, cells: DataFrame, fac: DataFrame) -> DataFrame:
    import numpy as np
    import pandas as pd
    from sklearn.neighbors import BallTree

    fp = fac.selectExpr("facility_id", "ST_X(geometry) AS x", "ST_Y(geometry) AS y").toPandas()
    bc = spark.sparkContext.broadcast((fp.facility_id.values, np.radians(fp[["y", "x"]].values)))

    def query(batches):
        ids, pts = bc.value
        tree = BallTree(pts, metric="haversine")
        for b in batches:
            d, i = tree.query(np.radians(b[["y", "x"]].values), k=1)
            yield pd.DataFrame({"h3": b.h3.values, "facility_id": ids[i[:, 0]], "d": d[:, 0] * EARTH_RADIUS_M})

    return (cells.selectExpr("h3", "ST_X(geometry) AS x", "ST_Y(geometry) AS y")
            .mapInPandas(query, "h3 LONG, facility_id STRING, d DOUBLE"))


def exp_nearest(spark, cfg, repeats: int) -> dict:
    cells = (read_table(spark, cfg.table("silver", "population_h3")).where(F.col("country").isin(cfg.countries))
             .select("h3", "geometry").repartition(spark.sparkContext.defaultParallelism * 4).cache())
    fac = read_table(spark, cfg.table("silver", "facilities")).select("facility_id", "geometry").cache()
    n_cells, n_fac = cells.count(), fac.count()
    cells.createOrReplaceTempView("q")
    fac.createOrReplaceTempView("o")
    out = {"cells": n_cells, "facilities": n_fac, "variants": {}}
    with tempfile.TemporaryDirectory(dir=cfg.lake) as tmp:
        # The exact answer (spheroid KNN) is slow, so it runs once: timed, saved, reused.
        t0 = time.time()
        _knn(spark, 1, True).select("h3", F.col("d").alias("d_exact")).write.parquet(f"{tmp}/exact")
        out["variants"]["sedona_knn_spheroid_k1 (exact, 1 run)"] = {
            "seconds": round(time.time() - t0, 2), "cells_not_nearest": 0, "max_error_m": 0.0}
        exact = spark.read.parquet(f"{tmp}/exact").cache()
        exact.count()
        variants = {"sedona_knn_planar_k1": lambda: _knn(spark, 1, False)}
        for k in (3, 5, 10):
            label = f"sedona_knn_planar_k{k}_rerank" + (" (pipeline)" if k == cfg.knn_candidates else "")
            variants[label] = lambda k=k: _knn(spark, k, False)
        variants["broadcast_balltree_haversine"] = lambda: _balltree(spark, cells, fac)
        for name, make in variants.items():
            res = timed(lambda m=make: noop(m()), repeats)
            cmp = (make().select("h3", "facility_id").join(fac.withColumnRenamed("geometry", "fg"), "facility_id")
                   .join(cells, "h3").withColumn("d", F.expr("ST_DistanceSpheroid(geometry, fg)"))
                   .join(exact, "h3").withColumn("err", F.col("d") - F.col("d_exact")))
            acc = cmp.agg(F.sum(F.when(F.col("err") > 1.0, 1).otherwise(0)).alias("wrong"),
                          F.max("err").alias("max_err_m")).first()
            res.update({"cells_not_nearest": int(acc.wrong or 0), "max_error_m": round(acc.max_err_m or 0.0, 1)})
            out["variants"][name] = res
            log.info("nearest %s: %s", name, res)
        exact.unpersist()
    cells.unpersist()
    fac.unpersist()
    return out


# -------------------------------------------------------------- 2. admin join
def exp_admin_join(spark, cfg, repeats: int) -> dict:
    cells = (read_table(spark, cfg.table("silver", "population_h3")).where(F.col("country").isin(cfg.countries))
             .select("h3", "geometry").cache())
    def level(table: str, lv: int) -> DataFrame:
        return (read_table(spark, cfg.table("silver", table)).where(F.col("country").isin(cfg.countries))
                .where(f"level = {lv}").select("area_id", "geometry").cache())

    whole, pieces = level("admin_areas", 2), level("admin_area_pieces", 2)
    whole0, pieces0 = level("admin_areas", 0), level("admin_area_pieces", 0)
    n_cells, n_areas, n_pieces = cells.count(), whole.count(), pieces.count()
    vertices = whole.selectExpr("max(ST_NPoints(geometry)) AS mx", "sum(ST_NPoints(geometry)) AS total").first()
    vertices0 = whole0.selectExpr("max(ST_NPoints(geometry)) AS mx", "sum(ST_NPoints(geometry)) AS total").first()
    sample = cells.sample(fraction=min(1.0, 20_000 / max(n_cells, 1)), seed=7).cache()
    n_sample = sample.count()
    for name, df in (("c", cells), ("s", sample), ("whole", whole), ("pieces", pieces), ("whole0", whole0),
                     ("pieces0", pieces0)):
        df.createOrReplaceTempView(name)

    def join(points: str, polys: str, hint: bool) -> DataFrame:
        h = "/*+ BROADCAST(a) */" if hint else ""
        return spark.sql(f"SELECT {h} p.h3, a.area_id FROM {points} p "
                         f"JOIN {polys} a ON ST_Intersects(a.geometry, p.geometry)")

    def with_conf(conf: dict, fn):
        def run():
            old = {k: spark.conf.get(k, None) for k in conf}
            for k, v in conf.items():
                spark.conf.set(k, v)
            try:
                noop(fn())
            finally:
                for k, v in old.items():
                    spark.conf.unset(k) if v is None else spark.conf.set(k, v)
        return run

    no_bcast = {"spark.sql.autoBroadcastJoinThreshold": "-1", "sedona.join.autoBroadcastJoinThreshold": "-1"}
    out = {"cells": n_cells, "counties": n_areas, "county_pieces": n_pieces,
           "max_vertices_per_county": vertices.mx, "total_vertices": vertices.total,
           "country_pieces": pieces0.count(), "max_vertices_per_country": vertices0.mx,
           "sample_cells": n_sample, "variants": {}}
    plan = {
        "broadcast index join, subdivided pieces (pipeline), all cells":
            with_conf({}, lambda: join("c", "pieces", True)),
        "broadcast index join, whole polygons, all cells": with_conf({}, lambda: join("c", "whole", True)),
        "partitioned spatial join, subdivided pieces, all cells":
            with_conf(no_bcast, lambda: join("c", "pieces", False)),
        "countries: broadcast index join, subdivided pieces (pipeline), all cells":
            with_conf({}, lambda: join("c", "pieces0", True)),
        "countries: broadcast index join, whole polygons, all cells":
            with_conf({}, lambda: join("c", "whole0", True)),
        "broadcast index join, subdivided pieces, sample": with_conf({}, lambda: join("s", "pieces", True)),
        "nested loop (Sedona optimiser off), whole polygons, sample": with_conf(
            {**no_bcast, "sedona.join.optimizationmode": "none"}, lambda: join("s", "whole", False)),
    }
    for name, run in plan.items():
        out["variants"][name] = timed(run, repeats)
        log.info("admin_join %s: %s", name, out["variants"][name])
    for df in (cells, whole, pieces, whole0, pieces0, sample):
        df.unpersist()
    return out


# ----------------------------------------------------------------- 3. overlap
def exp_overlap(spark, cfg, repeats: int) -> dict:
    from health_access.jobs.common import hrsl_manifest

    manifest = hrsl_manifest(cfg)
    res = cfg.h3_resolution

    def cells(px: DataFrame) -> DataFrame:
        return (px.select(F.expr(f"ST_H3CellIDs(ST_Point(lon, lat), {res}, false)[0]").alias("h3"), "population")
                .groupBy("h3").agg(F.sum("population").alias("population")))

    def all_pixels() -> DataFrame:
        tile_ids = [int(t["vrt_order"]) for t in manifest["tiles"]]
        tiles = read_table(spark, cfg.table("bronze", "hrsl_tiles")).where(F.col("tile_id").isin(tile_ids))
        pix = read_table(spark, cfg.table("bronze", "population_pixels")).where(F.col("tile_id").isin(tile_ids))
        g = manifest["grid"]
        px = pix.join(F.broadcast(tiles.select("tile_id", "vrt_order", "x0", "dx", "y0", "dy")), "tile_id").select(
            "vrt_order", "population",
            (F.col("x0") + (F.col("col") + 0.5) * F.col("dx")).alias("lon"),
            (F.col("y0") + (F.col("row") + 0.5) * F.col("dy")).alias("lat"))
        return (px.withColumn("gx", F.floor((F.col("lon") - g["x0"]) / g["dx"]).cast("long"))
                .withColumn("gy", F.floor((F.col("lat") - g["y0"]) / g["dy"]).cast("long"))
                .groupBy("gx", "gy").agg(F.max_by(F.struct("lon", "lat", "population"), "vrt_order").alias("p"))
                .select("p.lon", "p.lat", "p.population"))

    px, _ = resolved_pixels(spark, cfg)
    raw = read_table(spark, cfg.table("bronze", "population_pixels")).where(
        F.col("tile_id").isin([int(t["vrt_order"]) for t in manifest["tiles"]]))
    in_overlap = raw.where("in_overlap").count()
    a = px.agg(F.sum("population")).first()[0]
    b = all_pixels().agg(F.sum("population")).first()[0]
    out = {"pixels": raw.count(), "pixels_in_overlaps": in_overlap, "population_overlap_only": a,
           "population_full_dedup": b, "variants": {
               "shuffle overlap pixels only (pipeline)": timed(lambda: noop(cells(resolved_pixels(spark, cfg)[0])),
                                                               repeats),
               "shuffle every pixel": timed(lambda: noop(cells(all_pixels())), repeats)}}
    log.info("overlap: %s", out)
    return out


# ------------------------------------------------------------------ 4. layout
def _row_groups_hit(path: str, bbox: tuple[float, float, float, float]) -> tuple[int, int]:
    import pyarrow.parquet as pq

    xmin, ymin, xmax, ymax = bbox
    hit = total = 0
    for f in sorted(Path(path).rglob("*.parquet")):
        md = pq.ParquetFile(f).metadata
        names = [md.schema.column(i).path for i in range(md.num_columns)]
        idx = {k: names.index(f"geometry_bbox.{k}") for k in ("xmin", "ymin", "xmax", "ymax")}
        for rg in range(md.num_row_groups):
            st = {k: md.row_group(rg).column(i).statistics for k, i in idx.items()}
            total += 1
            if st["xmin"].min <= xmax and st["xmax"].max >= xmin and st["ymin"].min <= ymax and st["ymax"].max >= ymin:
                hit += 1
    return hit, total


def exp_layout(spark, cfg, repeats: int) -> dict:
    """Row groups a city-sized bbox query must read, H3-sorted vs unsorted.

    Both layouts are written with 1 MB row groups so that one country's table (tens of MB)
    has enough row groups to show the effect; at 128 MB row groups the same holds per file
    on tables thousands of times larger.
    """
    import duckdb

    country = (read_table(spark, cfg.table("gold", "admin_access")).where("level = 0")
               .where(F.col("country").isin(cfg.countries)).orderBy(F.desc("population")).first())
    src = (read_table(spark, cfg.table("gold", "cell_access")).where(F.col("country") == country.country)
           .drop("country", "geometry_bbox"))
    top = src.orderBy(F.desc("population")).selectExpr("ST_X(geometry) AS x", "ST_Y(geometry) AS y").first()
    bbox = (top.x - 0.15, top.y - 0.15, top.x + 0.15, top.y + 0.15)
    out = {"country": country.country, "bbox": [round(v, 3) for v in bbox], "row_group_mb": 1, "variants": {}}
    with tempfile.TemporaryDirectory(dir=cfg.lake) as tmp:
        layouts = {"sorted by H3 (pipeline layout)": src.repartition(1).sortWithinPartitions("h3"),
                   "hash order (what a groupBy leaves)": src.repartition(1).orderBy(F.xxhash64("h3"))}
        con = duckdb.connect()
        for i, (name, df) in enumerate(layouts.items()):
            path = f"{tmp}/{i}"
            df.write.option("parquet.block.size", 1024 * 1024).format("geoparquet").save(path)
            hit, total = _row_groups_hit(path, bbox)
            q = (f"SELECT count(*), sum(population) FROM read_parquet('{path}/*.parquet') WHERE "
                 f"geometry_bbox.xmin <= {bbox[2]} AND geometry_bbox.xmax >= {bbox[0]} AND "
                 f"geometry_bbox.ymin <= {bbox[3]} AND geometry_bbox.ymax >= {bbox[1]}")
            res = timed(lambda q=q: con.execute(q).fetchall(), max(repeats, 5))
            rows, pop = con.execute(q).fetchall()[0]
            res.update({"row_groups_read": hit, "row_groups_total": total, "rows": rows, "population": pop})
            out["variants"][name] = res
            log.info("layout %s: %s", name, res)
    return out


# ----------------------------------------------------------------- 5. h3 error
def exp_h3_error(spark, cfg, repeats: int) -> dict:
    """Exact pixel-level distance (BallTree over every populated pixel) vs H3 cell centroids."""
    import numpy as np
    import pandas as pd
    from sklearn.neighbors import BallTree

    fac = read_table(spark, cfg.table("silver", "facilities")).selectExpr("ST_X(geometry) AS x",
                                                                          "ST_Y(geometry) AS y").toPandas()
    bc = spark.sparkContext.broadcast(np.radians(fac[["y", "x"]].values))
    countries = read_table(spark, cfg.table("silver", "admin_area_pieces")).where("level = 0").where(
        F.col("country").isin(cfg.countries)).select("country", "geometry")
    px, _ = resolved_pixels(spark, cfg)
    px = px.withColumn("geometry", F.expr("ST_Point(lon, lat)"))
    px.createOrReplaceTempView("px")
    countries.createOrReplaceTempView("ctry")
    # A pixel on a shared edge of two pieces would match twice; keep one row per pixel.
    in_study = spark.sql("""SELECT /*+ BROADCAST(c) */ p.lon, p.lat, first(p.population) AS population,
                                   min(c.country) AS country
                            FROM px p JOIN ctry c ON ST_Intersects(c.geometry, p.geometry)
                            GROUP BY p.lon, p.lat""")

    def query(batches):
        tree = BallTree(bc.value, metric="haversine")
        for b in batches:
            d, _ = tree.query(np.radians(b[["lat", "lon"]].values), k=1)
            yield pd.DataFrame({"country": b.country.values, "population": b.population.values,
                                "d_km": d[:, 0] * EARTH_RADIUS_M / 1000})

    pixel = in_study.mapInPandas(query, "country STRING, population DOUBLE, d_km DOUBLE")
    t0 = time.time()
    k = cfg.headline_km
    exact = {r.country: (r.pop, r.within) for r in pixel.groupBy("country").agg(
        F.sum("population").alias("pop"),
        F.sum(F.when(F.col("d_km") <= k, F.col("population")).otherwise(0)).alias("within")).collect()}
    seconds = round(time.time() - t0, 1)
    cells = {r.country: (r.population, r[f"pop_within_{k:g}km"]) for r in
             read_table(spark, cfg.table("gold", "admin_access")).where("level = 0").collect()
             if r.country in cfg.countries}
    out = {"pixel_level_seconds": seconds, "headline_km": k, "countries": {}}
    for c in sorted(exact):
        pe, we = exact[c]
        pc_, wc = cells[c]
        out["countries"][c] = {"pixel_share": round(we / pe, 4), "h3_share": round(wc / pc_, 4),
                               "difference_points": round(100 * (wc / pc_ - we / pe), 2)}
    log.info("h3_error: %s", out)
    return out


EXPERIMENTS = {"nearest": exp_nearest, "admin_join": exp_admin_join, "overlap": exp_overlap,
               "layout": exp_layout, "h3_error": exp_h3_error}


def to_markdown(results: dict) -> str:
    lines = [f"# Benchmarks ({results['scope']}, {results['measured_at']})", "",
             f"Cluster: {results['cluster']}", ""]
    for name, r in results["experiments"].items():
        lines += [f"## {name}", "", "```json", json.dumps(r, indent=2), "```", ""]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="health-access-bench")
    p.add_argument("--config", default=str(config_mod.DEFAULT_CONFIG))
    p.add_argument("--sample", action="store_true")
    p.add_argument("--countries")
    p.add_argument("--only", help="comma-separated experiments: " + ",".join(EXPERIMENTS))
    p.add_argument("--repeats", type=int, default=2)
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = config_mod.load(args.config)
    if args.sample:
        cfg = cfg.with_countries(cfg.sample_countries)
    if args.countries:
        cfg = cfg.with_countries([c.strip().upper() for c in args.countries.split(",")])
    spark: SparkSession = build_session(cfg, "health-access-bench")
    names = args.only.split(",") if args.only else list(EXPERIMENTS)
    sc = spark.sparkContext
    results = {"scope": ",".join(cfg.countries), "measured_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%MZ"),
               "cluster": f"master={sc.master}, default parallelism={sc.defaultParallelism}",
               "repeats": args.repeats, "experiments": {}}
    try:
        for n in names:
            results["experiments"][n] = EXPERIMENTS[n](spark, cfg, args.repeats)
    finally:
        OUT.mkdir(parents=True, exist_ok=True)
        stem = f"bench_{'-'.join(cfg.countries) if len(cfg.countries) < 4 else 'all'}_{datetime.now(UTC):%Y%m%dT%H%M}"
        (OUT / f"{stem}.json").write_text(json.dumps(results, indent=2, default=str))
        (OUT / f"{stem}.md").write_text(to_markdown(results))
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
