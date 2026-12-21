"""Pure raster helpers for the population ingest (no Spark here, so they unit-test fast).

A Spark task reads one chunk: a square of `chunk_blocks` x `chunk_blocks` internal COG
blocks. Reading whole blocks means GDAL decompresses each block once, and chunks that do
not touch the study area are never scheduled.
"""
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass

import numpy as np
import shapely
from shapely.prepared import prep


@dataclass(frozen=True)
class GridInfo:
    width: int
    height: int
    block: int
    x0: float   # west edge of column 0
    dx: float   # pixel width (degrees, > 0)
    y0: float   # north edge of row 0
    dy: float   # pixel height (degrees, < 0 for north-up)

    def bounds(self, row: int, col: int, h: int, w: int) -> tuple[float, float, float, float]:
        west, north = self.x0 + col * self.dx, self.y0 + row * self.dy
        return west, north + h * self.dy, west + w * self.dx, north


@dataclass(frozen=True)
class Chunk:
    row_off: int
    col_off: int
    height: int
    width: int


def plan_chunks(grid: GridInfo, chunk_blocks: int, area: shapely.Geometry | None = None) -> list[Chunk]:
    """Chunks aligned to the block grid, clipped to the raster, that intersect `area`."""
    size = grid.block * chunk_blocks
    p = prep(area) if area is not None else None
    chunks = []
    for r in range(0, grid.height, size):
        for c in range(0, grid.width, size):
            h, w = min(size, grid.height - r), min(size, grid.width - c)
            if p is None or p.intersects(shapely.box(*grid.bounds(r, c, h, w))):
                chunks.append(Chunk(r, c, h, w))
    return chunks


def populated_pixels(values: np.ndarray, row_off: int, col_off: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """(row, col, population) for pixels with a finite population above zero.

    HRSL stores "no settlement" as NaN; a handful of zero pixels carry no information.
    Rows and columns are absolute indices in the tile, so they are lossless and compact.
    """
    mask = np.isfinite(values) & (values > 0)
    rows, cols = np.nonzero(mask)
    return (rows + row_off).astype(np.int32), (cols + col_off).astype(np.int32), values[mask].astype(np.float64)


def pixel_centres(grid: GridInfo, rows: np.ndarray, cols: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Longitude and latitude of pixel centres (the silver job does the same in Spark SQL)."""
    return grid.x0 + (cols + 0.5) * grid.dx, grid.y0 + (rows + 0.5) * grid.dy


def in_rects(lon: np.ndarray, lat: np.ndarray, rects: list[tuple[float, float, float, float]]) -> np.ndarray:
    """Boolean mask: point inside any of the rectangles (vectorised, no Spark expression)."""
    mask = np.zeros(lon.shape, dtype=bool)
    for xmin, ymin, xmax, ymax in rects:
        mask |= (lon >= xmin) & (lon <= xmax) & (lat >= ymin) & (lat <= ymax)
    return mask


def read_chunk(path: str, chunk: Chunk) -> Iterator[tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """Read one chunk with rasterio and yield populated pixels per internal block row."""
    import rasterio
    from rasterio.windows import Window

    with rasterio.open(path) as src:
        block = src.block_shapes[0][0]
        for r in range(chunk.row_off, chunk.row_off + chunk.height, block):
            h = min(block, chunk.row_off + chunk.height - r)
            values = src.read(1, window=Window(chunk.col_off, r, chunk.width, h))
            rows, cols, pop = populated_pixels(values, r, chunk.col_off)
            if len(pop):
                yield rows, cols, pop


def grid_info(path: str) -> GridInfo:
    import rasterio

    with rasterio.open(path) as src:
        t = src.transform
        if t.b != 0 or t.d != 0:
            raise ValueError(f"{path}: rotated rasters are not supported")
        if src.crs is None or src.crs.to_epsg() != 4326:
            raise ValueError(f"{path}: expected EPSG:4326, got {src.crs}")
        return GridInfo(src.width, src.height, src.block_shapes[0][0], t.c, t.a, t.f, t.e)
