"""The whole pipeline on a synthetic country, with local Spark and real Sedona.

Country ZZ (studied) and its neighbour YY (not studied) are covered by two population tiles
that overlap by 10 pixels, like adjacent HRSL tiles. Every populated pixel holds exactly one
person, so population totals can be checked exactly. Facility records cover each rejection
rule once.
"""
import json
import shutil
from dataclasses import replace
from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest
import shapely
from pyspark.sql import functions as F

from health_access import config, quality
from health_access.io import read_table
from health_access.jobs import bronze, gold, silver
from health_access.sources.overture import _write

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
PX = 0.001                       # pixel size in degrees
TOP, SIZE, OVERLAP = -1.0, 256, 10
A_WEST = 30.0
B_WEST = A_WEST + (SIZE - OVERLAP) * PX
EAST = B_WEST + SIZE * PX        # 30.502
SOUTH = TOP - SIZE * PX
UNIQUE_PIXELS = round((EAST - A_WEST) / PX) * SIZE   # 502 x 256


def _names(name):
    return {"primary": name, "common": [("en", name)] if name else None}


def _bbox(g):
    x0, y0, x1, y1 = g.bounds
    return {"xmin": x0, "ymin": y0, "xmax": x1, "ymax": y1}


NAMES = pa.struct([("primary", pa.string()), ("common", pa.map_(pa.string(), pa.string()))])
SOURCES = pa.list_(pa.struct([("dataset", pa.string()), ("license", pa.string())]))
BBOX = pa.struct([(k, pa.float64()) for k in ("xmin", "ymin", "xmax", "ymax")])


def _divisions():
    zz, yy = shapely.box(A_WEST, SOUTH, 30.3, TOP), shapely.box(30.3, SOUTH, EAST, TOP)
    mid_x, mid_y = 30.15, (SOUTH + TOP) / 2
    rows = [("zz", zz, "ZZ", "country", 0, "Zedland", None), ("yy", yy, "YY", "country", 0, "Ypsilon", None),
            ("zz-w", shapely.box(A_WEST, SOUTH, mid_x, TOP), "ZZ", "region", 1, "West", "ZZ-W"),
            ("zz-e", shapely.box(mid_x, SOUTH, 30.3, TOP), "ZZ", "region", 1, "East", "ZZ-E")]
    for i, (x0, x1) in enumerate([(A_WEST, mid_x), (mid_x, 30.3)]):
        for j, (y0, y1) in enumerate([(SOUTH, mid_y), (mid_y, TOP)]):
            rows.append((f"zz-c{i}{j}", shapely.box(x0, y0, x1, y1), "ZZ", "county", 2, f"County {i}{j}",
                         "ZZ-W" if i == 0 else "ZZ-E"))
    return pa.table({
        "id": [r[0] for r in rows], "geometry": [shapely.to_wkb(r[1]) for r in rows],
        "country": [r[2] for r in rows], "subtype": [r[3] for r in rows], "class": ["land"] * len(rows),
        "admin_level": pa.array([r[4] for r in rows], pa.int32()),
        "names": pa.array([_names(r[5]) for r in rows], NAMES), "region": [r[6] for r in rows],
        "is_land": [True] * len(rows), "is_territorial": [True] * len(rows), "division_id": [r[0] for r in rows],
        "sources": pa.array([[{"dataset": "OpenStreetMap", "license": "ODbL-1.0"}]] * len(rows), SOURCES),
        "version": pa.array([1] * len(rows), pa.int32()), "bbox": pa.array([_bbox(r[1]) for r in rows], BBOX),
    })


PLACES = [  # id, category, confidence, status, name, lon, lat
    ("p1", "hospital", 0.9, None, "Alpha Hospital", 30.05, -1.05),
    ("p2", "hospital", 0.8, None, "Alpha Hospital", 30.0505, -1.0502),          # duplicate of p1 (~60 m)
    ("p3", "pharmacy_and_drug_store", 0.9, None, "Corner Pharmacy", 30.10, -1.10),  # out of scope
    ("p4", "health_care", 0.2, None, "Maybe Clinic", 30.12, -1.12),             # low confidence
    ("p5", "outpatient_care_facility", 0.7, None, "Beta Clinic", 30.25, -1.20),
    ("p6", "hospital", 0.9, "permanently_closed", "Old Hospital", 30.20, -1.05),  # closed
]


def _places():
    pts = [shapely.Point(p[5], p[6]) for p in PLACES]
    return pa.table({
        "id": [p[0] for p in PLACES], "geometry": [shapely.to_wkb(g) for g in pts],
        "confidence": [p[2] for p in PLACES], "names": pa.array([_names(p[4]) for p in PLACES], NAMES),
        "basic_category": [p[1] for p in PLACES],
        "taxonomy": pa.array([{"primary": p[1], "hierarchy": ["health_care", p[1]]} for p in PLACES],
                             pa.struct([("primary", pa.string()), ("hierarchy", pa.list_(pa.string()))])),
        "operating_status": [p[3] for p in PLACES],
        "sources": pa.array([[{"dataset": "meta", "license": "CDLA-Permissive-2.0"}]] * len(PLACES), SOURCES),
        "version": pa.array([1] * len(PLACES), pa.int32()), "bbox": pa.array([_bbox(g) for g in pts], BBOX),
    })


def _land_use():
    grounds = shapely.box(30.148, -1.152, 30.152, -1.148)   # hospital grounds, ~450 m across
    return pa.table({
        "id": ["l1"], "geometry": [shapely.to_wkb(grounds)], "subtype": ["medical"], "class": ["hospital"],
        "names": pa.array([_names("Gamma Hospital")], NAMES),
        "sources": pa.array([[{"dataset": "OpenStreetMap", "license": "ODbL-1.0"}]], SOURCES),
        "version": pa.array([1], pa.int32()), "bbox": pa.array([_bbox(grounds)], BBOX),
    })


def _tile(path: Path, west: float):
    import rasterio
    from rasterio.transform import from_origin

    with rasterio.open(path, "w", driver="GTiff", width=SIZE, height=SIZE, count=1, dtype="float64",
                       crs="EPSG:4326", transform=from_origin(west, TOP, PX, PX), nodata=np.nan,
                       tiled=True, blockxsize=256, blockysize=256) as dst:
        dst.write(np.ones((SIZE, SIZE)), 1)


@pytest.fixture(scope="module")
def cfg(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("pipeline")
    base = config.load(ROOT / "config" / "pipeline.yaml")
    master_list = tmp / "moh_list.csv"   # a ministry list: one record matches p5, one is new
    master_list.write_text("id,name,level,lon,lat\nm1,Beta Clinic,primary_care,30.2501,-1.2001\n"
                           "m2,Delta Health Post,primary_care,30.02,-1.22\n")
    c = replace(base, countries=["ZZ"], landing=str(tmp / "landing"), lake=str(tmp / "lake"), shuffle_partitions=4,
                facilities=replace(base.facilities, extra_facility_csv=str(master_list)))
    land = Path(c.overture_landing)
    _write(_divisions(), land / "divisions.parquet", ["Polygon"])
    _write(_places(), land / "places_health.parquet", ["Point"])
    _write(_land_use(), land / "land_use_medical.parquet", ["Polygon"])
    hrsl = Path(c.hrsl_landing)
    hrsl.mkdir(parents=True)
    tiles = []
    for order, west in enumerate([A_WEST, B_WEST]):
        name = f"tile{order}.tif"
        _tile(hrsl / name, west)
        tiles.append({"file": name, "name": name, "vrt_order": order, "xmin": west, "xmax": west + SIZE * PX,
                      "ymin": SOUTH, "ymax": TOP, "bytes": 0, "sha256": "test"})
    (hrsl / "_manifest.json").write_text(json.dumps(
        {"tiles": tiles, "grid": {"x0": A_WEST, "dx": PX, "y0": TOP, "dy": -PX}}))
    return c


def _run(spark, cfg, run_id):
    for job in (bronze, silver, gold):
        quality.record(spark, job.run(spark, cfg, run_id), run_id, cfg.table("ops", "dq_results"))


def test_pipeline_end_to_end(spark, cfg, tmp_path, monkeypatch):
    _run(spark, cfg, "run-1")

    # Bronze keeps both tiles as published, overlap included.
    pixels = read_table(spark, cfg.table("bronze", "population_pixels"))
    assert pixels.count() == 2 * SIZE * SIZE
    assert pixels.where("in_overlap").count() == 2 * OVERLAP * SIZE   # the shared strip, once per tile

    # Silver: overlap resolved, every person counted once, split by country at cell level.
    pop = read_table(spark, cfg.table("silver", "population_h3"))
    in_zz = pop.agg(F.sum("population")).first()[0]
    assert set(r.country for r in pop.select("country").distinct().collect()) == {"ZZ"}
    assert in_zz == pytest.approx(300 * SIZE, rel=0.03)        # ZZ is 300 of the 502 pixel columns
    dq = read_table(spark, cfg.table("ops", "dq_results"))
    conserved = dq.where("check_name = 'population_conserved'").first()
    assert conserved.passed and f"expected={UNIQUE_PIXELS}." in conserved.details
    assert pop.where("admin2_id IS NULL").count() == 0

    # Silver facilities: one per rule. The ministry list outranks the open sources.
    fac = {r.facility_id: r.level for r in read_table(spark, cfg.table("silver", "facilities")).collect()}
    assert fac == {"place:p1": "hospital", "moh_list:m1": "primary_care", "moh_list:m2": "primary_care",
                   "osm:l1": "hospital"}
    rejected = {r.facility_id: r.reject_reason
                for r in read_table(spark, cfg.table("silver", "facilities_rejected")).collect()}
    assert rejected == {"place:p2": "duplicate", "place:p3": "out_of_scope_category",
                        "place:p4": "low_confidence", "place:p5": "duplicate", "place:p6": "closed"}

    # Gold: distances, admin roll-ups and hotspots.
    cells = read_table(spark, cfg.table("gold", "cell_access"))
    assert cells.count() == pop.count()
    assert dq.where("check_name = 'population_density_plausible'").first().passed
    near_alpha = cells.where("ST_DistanceSpheroid(geometry, ST_Point(30.05, -1.05)) < 400").collect()
    assert near_alpha and all(r.nearest_facility_id == "place:p1" and r.dist_facility_km < 0.8 for r in near_alpha)
    admin = read_table(spark, cfg.table("gold", "admin_access"))
    zz = admin.where("level = 0").first()
    assert (zz.facilities, zz.hospitals) == (4, 2)
    assert zz.population == pytest.approx(in_zz)
    assert 0 < zz.share_within_2km < zz.share_within_5km < zz.share_within_10km <= zz.share_within_20km <= 1
    assert admin.where("level = 2").agg(F.sum("population")).first()[0] == pytest.approx(in_zz)
    assert read_table(spark, cfg.table("gold", "access_grid")).count() > 0

    # Idempotency: a second run replaces partitions instead of appending to them.
    n_cells, n_admin = pop.count(), admin.count()
    # A country that is no longer in the study area must not stay in the facilities table.
    facilities_dir = Path(cfg.table("silver", "facilities").removeprefix("file://"))
    shutil.copytree(facilities_dir / "partition_country=ZZ", facilities_dir / "partition_country=OLD")
    _run(spark, cfg, "run-2")
    assert read_table(spark, cfg.table("silver", "population_h3")).count() == n_cells
    assert read_table(spark, cfg.table("gold", "admin_access")).count() == n_admin
    assert read_table(spark, cfg.table("silver", "facilities")).count() == len(fac)

    # Serving: the DuckDB report reads the lake and draws the maps.
    from health_access import report

    monkeypatch.setattr(report, "OUT", tmp_path / "report")
    report.main(cfg)
    assert (tmp_path / "report" / "summary.md").read_text().startswith("# Results: ZZ")
    assert (tmp_path / "report" / "distance_map.png").stat().st_size > 10_000
