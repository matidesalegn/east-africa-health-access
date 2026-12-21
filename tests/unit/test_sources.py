import pyarrow as pa
import shapely

from health_access.jobs.common import overlap_rects
from health_access.sources.hrsl import parse_vrt, tiles_for
from health_access.sources.overture import bbox_filter, is_health_place, study_bbox

VRT = """<VRTDataset rasterXSize="1000" rasterYSize="1000">
  <GeoTransform> -10.0, 0.01, 0.0, 10.0, 0.0, -0.01</GeoTransform>
  <ComplexSource><SourceFilename relativeToVRT="1">v1/a.tif</SourceFilename>
    <SrcRect xOff="0" yOff="0" xSize="500" ySize="500" />
    <DstRect xOff="0" yOff="0" xSize="500" ySize="500" /></ComplexSource>
  <ComplexSource><SourceFilename relativeToVRT="1">v1.5/b.tif</SourceFilename>
    <SrcRect xOff="0" yOff="0" xSize="510" ySize="500" />
    <DstRect xOff="490" yOff="0" xSize="510" ySize="500" /></ComplexSource>
</VRTDataset>"""


def test_parse_vrt_bounds_and_order():
    a, b = parse_vrt(VRT)
    assert (a.name, a.xmin, a.xmax, a.ymin, a.ymax, a.vrt_order) == ("a.tif", -10.0, -5.0, 5.0, 10.0, 0)
    assert (b.name, round(b.xmin, 6), round(b.xmax, 6), b.vrt_order) == ("b.tif", -5.1, 0.0, 1)


def test_tiles_for_keeps_only_intersecting_tiles():
    tiles = parse_vrt(VRT)
    assert [t.name for t in tiles_for(tiles, shapely.box(-2, 6, -1, 7))] == ["b.tif"]
    assert [t.name for t in tiles_for(tiles, shapely.box(-20, -20, -19, -19))] == []


def test_overlap_rects_finds_the_shared_strip():
    tiles = [{"xmin": -10.0, "xmax": -5.0, "ymin": 5.0, "ymax": 10.0},
             {"xmin": -5.1, "xmax": 0.0, "ymin": 5.0, "ymax": 10.0},
             {"xmin": 20.0, "xmax": 30.0, "ymin": 5.0, "ymax": 10.0}]
    assert overlap_rects(tiles) == [(-5.1, 5.0, -5.0, 10.0)]
    assert overlap_rects(tiles[:1]) == []


def _bbox_table(boxes):
    return pa.table({"bbox": pa.array([dict(zip(("xmin", "ymin", "xmax", "ymax"), b, strict=True)) for b in boxes])})


def test_bbox_filter_is_an_intersection_test():
    t = _bbox_table([(0, 0, 1, 1), (5, 5, 6, 6), (0.9, 0.9, 3, 3)])
    kept = t.filter(bbox_filter(0.5, 0.5, 2, 2))
    assert kept.num_rows == 2


def test_study_bbox_adds_buffer():
    assert study_bbox(_bbox_table([(30, -3, 31, -1), (29, -4, 30.5, -2)]), 0.5) == (28.5, -4.5, 31.5, -0.5)


def test_is_health_place():
    wanted = {"hospital"}
    assert is_health_place("hospital", None, wanted)
    assert is_health_place("pharmacy_and_drug_store", ["health_care", "pharmacy"], wanted)
    assert not is_health_place("restaurant", ["food_and_drink", "restaurant"], wanted)
    assert not is_health_place(None, None, wanted)
