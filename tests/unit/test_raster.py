import numpy as np
import pytest
import shapely

from health_access.raster import Chunk, GridInfo, in_rects, pixel_centres, plan_chunks, populated_pixels, read_chunk

GRID = GridInfo(width=1000, height=600, block=256, x0=30.0, dx=0.001, y0=0.0, dy=-0.001)


def test_plan_chunks_covers_raster_without_overlap():
    chunks = plan_chunks(GRID, chunk_blocks=2)
    assert {(c.row_off, c.col_off) for c in chunks} == {(r, c) for r in (0, 512) for c in (0, 512)}
    assert sum(c.height * c.width for c in chunks) == GRID.width * GRID.height
    assert max(c.width for c in chunks) == 512 and min(c.height for c in chunks) == 600 - 512


def test_plan_chunks_skips_chunks_outside_area():
    # Only the north-west corner (lon 30.0-30.1, lat -0.1-0.0) is of interest.
    area = shapely.box(30.0, -0.1, 30.1, 0.0)
    assert plan_chunks(GRID, 2, area) == [Chunk(0, 0, 512, 512)]


def test_populated_pixels_drops_nodata_and_zero_and_offsets_indices():
    values = np.array([[np.nan, 2.5], [0.0, 1.0]])
    rows, cols, pop = populated_pixels(values, row_off=10, col_off=20)
    assert rows.tolist() == [10, 11] and cols.tolist() == [21, 21]
    assert pop.tolist() == [2.5, 1.0] and rows.dtype == np.int32


def test_pixel_centres_are_half_a_pixel_in():
    lon, lat = pixel_centres(GRID, np.array([0, 599]), np.array([0, 999]))
    assert lon == pytest.approx([30.0005, 30.9995])
    assert lat == pytest.approx([-0.0005, -0.5995])


def test_read_chunk_from_a_real_geotiff(tmp_path):
    rasterio = pytest.importorskip("rasterio")
    from rasterio.transform import from_origin

    data = np.full((512, 512), np.nan)
    data[3, 4], data[300, 500] = 7.0, 0.5
    path = tmp_path / "t.tif"
    with rasterio.open(path, "w", driver="GTiff", width=512, height=512, count=1, dtype="float64",
                       crs="EPSG:4326", transform=from_origin(30, 0, 0.001, 0.001), nodata=np.nan,
                       tiled=True, blockxsize=256, blockysize=256) as dst:
        dst.write(data, 1)
    out = list(read_chunk(str(path), Chunk(0, 0, 512, 512)))
    rows = np.concatenate([o[0] for o in out])
    cols = np.concatenate([o[1] for o in out])
    pop = np.concatenate([o[2] for o in out])
    assert sorted(zip(rows.tolist(), cols.tolist(), pop.tolist(), strict=True)) == [(3, 4, 7.0), (300, 500, 0.5)]


def test_in_rects():
    lon, lat = np.array([0.5, 1.5, 5.0]), np.array([0.5, 0.5, 5.0])
    assert in_rects(lon, lat, [(0, 0, 1, 1), (4, 4, 6, 6)]).tolist() == [True, False, True]
    assert not in_rects(lon, lat, []).any()
