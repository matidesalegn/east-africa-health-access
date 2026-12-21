"""Download the HRSL population tiles (Cloud Optimized GeoTIFF) that cover the study area.

The bucket's VRT index lists every 10 x 10 degree tile with its pixel offsets in a global
grid, so tile bounds come from the index alone. Only tiles that intersect a study country
are downloaded. Downloads are idempotent (skip when the local size matches the remote
size) and atomic (".part" file, then rename), and the manifest records each file's
SHA-256 for lineage.
"""
from __future__ import annotations

import hashlib
import logging
import re
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path

import pyarrow.parquet as pq
import shapely
from shapely.prepared import prep

from health_access.config import Config
from health_access.sources.common import write_manifest

log = logging.getLogger(__name__)

_GT = re.compile(r"<GeoTransform>\s*([^<]+)</GeoTransform>")
_SRC = re.compile(
    r'<SourceFilename relativeToVRT="1">([^<]+)</SourceFilename>.*?'
    r'<DstRect xOff="(\d+)" yOff="(\d+)" xSize="(\d+)" ySize="(\d+)"', re.S)


@dataclass(frozen=True)
class Tile:
    file: str            # path relative to the VRT, e.g. v1.5/cog_globallat_0_lon_30_general-v1.5.10.tif
    xmin: float
    ymin: float
    xmax: float
    ymax: float
    vrt_order: int = 0   # position in the VRT: where tiles overlap, the later valid pixel wins

    @property
    def name(self) -> str:
        return self.file.rsplit("/", 1)[-1]

    def polygon(self) -> shapely.Polygon:
        return shapely.box(self.xmin, self.ymin, self.xmax, self.ymax)


def parse_geotransform(text: str) -> tuple[float, float, float, float]:
    """(x0, dx, y0, dy) of the global grid every tile is aligned to."""
    x0, dx, _, y0, _, dy = (float(v) for v in _GT.search(text).group(1).split(","))
    return x0, dx, y0, dy


def parse_vrt(text: str) -> list[Tile]:
    """Tile bounds from a GDAL VRT mosaic (north-up geotransform, offsets in global pixels)."""
    x0, dx, y0, dy = parse_geotransform(text)
    tiles = []
    for order, (f, xo, yo, xs, ys) in enumerate(_SRC.findall(text)):
        xo, yo, xs, ys = int(xo), int(yo), int(xs), int(ys)
        west, north = x0 + xo * dx, y0 + yo * dy
        tiles.append(Tile(f, west, north + ys * dy, west + xs * dx, north, order))
    return tiles


def tiles_for(tiles: list[Tile], area: shapely.Geometry) -> list[Tile]:
    p = prep(area)
    return sorted((t for t in tiles if p.intersects(t.polygon())), key=lambda t: t.name)


def study_area(divisions_path: Path, countries: list[str]) -> shapely.Geometry:
    t = pq.read_table(divisions_path, columns=["geometry", "country", "subtype"])
    geoms = [shapely.from_wkb(g) for g, c, s in zip(t.column("geometry").to_pylist(), t.column("country").to_pylist(),
                                                    t.column("subtype").to_pylist(), strict=True)
             if s == "country" and c in countries]
    if not geoms:
        raise RuntimeError(f"no country polygons for {countries} in {divisions_path}; run extract-overture first")
    return shapely.union_all(geoms)


def _remote_size(url: str) -> int:
    req = urllib.request.Request(url, method="HEAD")  # noqa: S310 (fixed https bucket URL)
    with urllib.request.urlopen(req, timeout=60) as r:  # noqa: S310
        return int(r.headers["Content-Length"])


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url: str, dest: Path) -> tuple[bool, int]:
    size = _remote_size(url)
    if dest.exists() and dest.stat().st_size == size:
        return False, size
    part = dest.with_suffix(dest.suffix + ".part")
    with urllib.request.urlopen(url, timeout=600) as r, part.open("wb") as out:  # noqa: S310
        while chunk := r.read(1 << 20):
            out.write(chunk)
    if part.stat().st_size != size:
        raise OSError(f"incomplete download {url}: {part.stat().st_size} != {size}")
    part.replace(dest)
    return True, size


def fetch(cfg: Config, countries: list[str], workers: int = 4) -> dict:
    out = Path(cfg.hrsl_landing)
    out.mkdir(parents=True, exist_ok=True)
    vrt_url = f"{cfg.hrsl_bucket_url}/{cfg.hrsl_vrt}"
    with urllib.request.urlopen(vrt_url, timeout=120) as r:  # noqa: S310
        vrt = r.read().decode()
    area = study_area(Path(cfg.overture_landing) / "divisions.parquet", countries)
    tiles = tiles_for(parse_vrt(vrt), area)
    base = vrt_url.rsplit("/", 1)[0]
    log.info("%d HRSL tiles intersect %s", len(tiles), countries)

    def one(t: Tile) -> dict:
        fetched, size = download(f"{base}/{t.file}", out / t.name)
        log.info("%s %s (%.1f MB)", "downloaded" if fetched else "present", t.name, size / 1e6)
        return {**asdict(t), "name": t.name, "bytes": size, "sha256": _sha256(out / t.name)}

    with ThreadPoolExecutor(workers) as pool:
        entries = list(pool.map(one, tiles))
    x0, dx, y0, dy = parse_geotransform(vrt)
    manifest = {"vrt": cfg.hrsl_vrt, "countries": sorted(countries), "tiles": entries,
                "grid": {"x0": x0, "dx": dx, "y0": y0, "dy": dy}}
    write_manifest(out / "_manifest.json", manifest)
    return manifest
