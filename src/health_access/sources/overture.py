"""Extract the study area from Overture Maps GeoParquet on S3, reading only what is needed.

Overture publishes each theme as a few large GeoParquet files (places alone is ~13 GB) with
a `bbox` struct column whose min/max statistics are stored per row group. A filter on that
struct lets Arrow skip every row group outside the study area, so a continental extract
reads a small fraction of the files. The output is GeoParquet in the landing zone, exactly
as published (same columns we keep, same WKB), plus a manifest for lineage.
"""
from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from health_access.config import Config
from health_access.sources.common import read_manifest, write_manifest

log = logging.getLogger(__name__)

BUCKET = "overturemaps-us-west-2"
DIVISION_SUBTYPES = ["country", "region", "county"]
# Land a broad health-related set so silver can show what it rejects and why.
HEALTH_HINT = "health"


def s3_filesystem() -> pafs.S3FileSystem:
    proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
    kwargs = {"anonymous": True, "region": "us-west-2"}
    if proxy:
        kwargs["proxy_options"] = proxy
    return pafs.S3FileSystem(**kwargs)


def bbox_filter(xmin: float, ymin: float, xmax: float, ymax: float) -> ds.Expression:
    """Rows whose bbox intersects the query box (pushdown on row-group statistics)."""
    b = "bbox"
    return ((pc.field(b, "xmin") <= xmax) & (pc.field(b, "xmax") >= xmin)
            & (pc.field(b, "ymin") <= ymax) & (pc.field(b, "ymax") >= ymin))


def study_bbox(countries: pa.Table, buffer_deg: float) -> tuple[float, float, float, float]:
    bb = countries.column("bbox").combine_chunks()
    return (pc.min(bb.field("xmin")).as_py() - buffer_deg, pc.min(bb.field("ymin")).as_py() - buffer_deg,
            pc.max(bb.field("xmax")).as_py() + buffer_deg, pc.max(bb.field("ymax")).as_py() + buffer_deg)


def is_health_place(basic_category: str | None, hierarchy: list[str] | None, wanted: set[str]) -> bool:
    if basic_category in wanted:
        return True
    return bool(hierarchy) and any(HEALTH_HINT in h for h in hierarchy[:2])


def _geo_metadata(geometry_types: list[str]) -> bytes:
    return json.dumps({
        "version": "1.1.0", "primary_column": "geometry",
        "columns": {"geometry": {
            "encoding": "WKB", "geometry_types": geometry_types,  # no "crs": OGC:CRS84
            "covering": {"bbox": {k: ["bbox", k] for k in ("xmin", "ymin", "xmax", "ymax")}},
        }},
    }).encode()


def _write(table: pa.Table, path: Path, geometry_types: list[str]) -> None:
    meta = dict(table.schema.metadata or {})
    meta[b"geo"] = _geo_metadata(geometry_types)
    table = table.replace_schema_metadata(meta)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd", row_group_size=50_000)
    os.replace(tmp, path)


def _dataset(fs: pafs.FileSystem, release: str, theme: str, typ: str) -> ds.Dataset:
    return ds.dataset(f"{BUCKET}/release/{release}/theme={theme}/type={typ}/", filesystem=fs, format="parquet")


def extract(cfg: Config, countries: list[str], force: bool = False, buffer_deg: float = 0.5,
            fs: pafs.FileSystem | None = None) -> dict:
    out = Path(cfg.overture_landing)
    manifest_path = out / "_manifest.json"
    previous = read_manifest(manifest_path)
    if previous and not force and sorted(previous["countries"]) == sorted(countries):
        log.info("overture extract for %s already landed, skipping (use --force)", countries)
        return previous
    fs = fs or s3_filesystem()
    stats: dict[str, dict] = {}

    # 1. Administrative areas: filter on the country code (pushdown on a dictionary column).
    t0 = time.time()
    div = _dataset(fs, cfg.overture_release, "divisions", "division_area").to_table(
        columns=["id", "geometry", "country", "subtype", "class", "admin_level", "names", "region",
                 "is_land", "is_territorial", "division_id", "sources", "version", "bbox"],
        filter=pc.field("country").isin(countries) & pc.field("subtype").isin(DIVISION_SUBTYPES),
    )
    _write(div, out / "divisions.parquet", ["Polygon", "MultiPolygon"])
    stats["divisions"] = {"rows": div.num_rows, "seconds": round(time.time() - t0, 1)}

    country_rows = div.filter(pc.equal(div.column("subtype"), "country"))
    missing = sorted(set(countries) - set(country_rows.column("country").to_pylist()))
    if missing:
        raise RuntimeError(f"no country polygon in Overture divisions for {missing}")
    bbox = study_bbox(country_rows, buffer_deg)
    flt = bbox_filter(*bbox)

    # 2. Places: bbox pushdown, then keep health-related categories.
    t0 = time.time()
    wanted = set(cfg.facilities.place_level())
    places = _dataset(fs, cfg.overture_release, "places", "place").to_table(
        columns=["id", "geometry", "confidence", "names", "basic_category", "taxonomy",
                 "operating_status", "addresses", "sources", "version", "bbox"],
        filter=flt,
    )
    scanned = places.num_rows
    keep = [is_health_place(c, (t or {}).get("hierarchy"), wanted)
            for c, t in zip(places.column("basic_category").to_pylist(), places.column("taxonomy").to_pylist(),
                            strict=True)]
    places = places.filter(pa.array(keep))
    _write(places, out / "places_health.parquet", ["Point"])
    stats["places"] = {"rows": places.num_rows, "rows_in_bbox": scanned, "seconds": round(time.time() - t0, 1)}

    # 3. OpenStreetMap medical areas (hospital and clinic grounds) from base/land_use.
    t0 = time.time()
    lu = _dataset(fs, cfg.overture_release, "base", "land_use").to_table(
        columns=["id", "geometry", "subtype", "class", "names", "sources", "version", "bbox"],
        filter=flt & (pc.field("subtype") == "medical"),
    )
    _write(lu, out / "land_use_medical.parquet", ["Point", "Polygon", "MultiPolygon", "LineString"])
    stats["land_use"] = {"rows": lu.num_rows, "seconds": round(time.time() - t0, 1)}

    manifest = {"release": cfg.overture_release, "countries": sorted(countries),
                "bbox": [round(v, 4) for v in bbox], "tables": stats,
                "extracted_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    write_manifest(manifest_path, manifest)
    log.info("overture extract: %s", json.dumps(stats))
    return manifest
