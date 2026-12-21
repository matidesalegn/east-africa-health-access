"""Facility rules, distance bands, weighted median and the nearest-facility join (local Spark)."""
import math

import pytest
from pyspark.sql import functions as F

from health_access.facilities import map_level, name_similarity, normalized_name
from health_access.jobs.gold import band_label, nearest, weighted_median
from health_access.jobs.silver import find_duplicates


def test_normalized_name_removes_generic_words_and_punctuation(spark):
    df = spark.createDataFrame([("Black Lion Specialized Hospital",), ("  St. Paul's  Hospital ",),
                                ("ጥቁር አንበሳ ሆስፒታል",), ("Health Centre",), (None,)], "name STRING")
    out = [r.n for r in df.select(normalized_name(F.col("name")).alias("n")).collect()]
    assert out == ["black lion", "paul s", "ጥቁር አንበሳ ሆስፒታል", "", None]


def test_name_similarity(spark):
    df = spark.createDataFrame([("black lion", "black lion"), ("black lion", "black loin"),
                                ("black lion", "zewditu"), ("", "zewditu"), (None, "x")], "a STRING, b STRING")
    sims = [round(r.s, 2) for r in df.select(name_similarity(F.col("a"), F.col("b")).alias("s")).collect()]
    assert sims[0] == 1.0 and sims[1] == 0.8 and sims[2] < 0.5 and sims[3] == 1.0 and sims[4] == 1.0


def test_map_level(spark):
    df = spark.createDataFrame([("hospital",), ("dental_clinic",)], "c STRING")
    out = [r.level for r in df.select(map_level("c", {"hospital": "hospital"}).alias("level")).collect()]
    assert out == ["hospital", None]


def test_band_label(spark):
    df = spark.createDataFrame([(0.5,), (2.0,), (7.0,), (25.0,)], "d DOUBLE")
    out = [r.b for r in df.select(band_label(F.col("d"), [2.0, 5.0, 10.0, 20.0]).alias("b")).collect()]
    assert out == ["0-2 km", "0-2 km", "5-10 km", ">20 km"]


def test_weighted_median(spark):
    # 1 person at 1 km, 1 at 2 km, 10 at 9 km -> half the people (6) are reached at 9 km.
    df = spark.createDataFrame([("a", 1.0, 1.0), ("a", 2.0, 1.0), ("a", 9.0, 10.0), ("b", 4.0, 3.0)],
                               "k STRING, d DOUBLE, w DOUBLE")
    out = {r.k: r.median_d for r in weighted_median(df, ["k"], "d", "w").collect()}
    assert out == {"a": 9.0, "b": 4.0}


def _facilities(spark, rows):
    return spark.createDataFrame(rows, "facility_id STRING, source STRING, name STRING, level STRING, "
                                       "confidence DOUBLE, lon DOUBLE, lat DOUBLE").withColumn(
        "geometry", F.expr("ST_Point(lon, lat)"))


def test_find_duplicates_keeps_the_better_record(spark):
    fac = _facilities(spark, [
        ("osm:1", "osm_land_use", "Kigali Hospital", "hospital", None, 30.0600, -1.9500),
        ("place:2", "overture_places", "Kigali Hospital", "hospital", 0.9, 30.0605, -1.9502),   # ~60 m: dup
        ("place:3", "overture_places", "Kigali Clinic", "primary_care", 0.9, 30.0601, -1.9500),  # other level
        ("place:4", "overture_places", "Zewditu Hospital", "hospital", 0.9, 30.0602, -1.9501),   # other name
        ("place:5", "overture_places", "Kigali Hospital", "hospital", 0.9, 30.0700, -1.9500),    # ~1.1 km
    ])
    dups = sorted(r.facility_id for r in find_duplicates(spark, fac, 150).collect())
    assert dups == ["place:2"]


def _haversine_km(lon1, lat1, lon2, lat2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * 6371.0088 * math.asin(math.sqrt(a))


def test_nearest_matches_brute_force(spark):
    cells = spark.createDataFrame([(1, 38.70, 9.00), (2, 39.50, 8.00), (3, 36.00, 12.00)],
                                  "h3 LONG, lon DOUBLE, lat DOUBLE")
    cells = cells.withColumn("geometry", F.expr("ST_Point(lon, lat)"))
    fac_rows = [("a", "x", None, "hospital", 1.0, 38.75, 9.02), ("b", "x", None, "hospital", 1.0, 39.40, 8.10),
                ("c", "x", None, "hospital", 1.0, 35.00, 12.50), ("d", "x", None, "hospital", 1.0, 38.60, 8.95)]
    fac = _facilities(spark, fac_rows)
    got = {r.h3: (r.nearest_facility_id, r.dist_facility_km) for r in nearest(spark, cells, fac, "facility").collect()}
    for h3, lon, lat in [(1, 38.70, 9.00), (2, 39.50, 8.00), (3, 36.00, 12.00)]:
        best = min(fac_rows, key=lambda f: _haversine_km(lon, lat, f[5], f[6]))
        assert got[h3][0] == best[0]
        # Spheroid vs sphere differ by < 0.5 %.
        assert got[h3][1] == pytest.approx(_haversine_km(lon, lat, best[5], best[6]), rel=5e-3)
