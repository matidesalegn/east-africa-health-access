# Design decisions

## 1. The question, and why straight-line distance

The pipeline measures how far each person lives from the nearest mapped health facility,
in kilometres along the WGS84 spheroid, and rolls that up to country, region and
county/zone. Health planners usually prefer travel time (WHO's 2-hour access standard),
which needs a road network and a friction surface. Straight-line distance is the usual
first cut and needs only open data. A road is never shorter than the straight line, so the
distance to the facility found is a lower bound on the trip to that facility. It is not a lower
bound on the trip people really make: a clinic missing from the open maps can be closer than
the nearest mapped one (section 3). The headline indicator is the share of people within 5 km, with 2, 10 and 20 km
bands alongside.

## 2. Data sources, and the ones that were not used

| Need | Used | Licence | Why |
|---|---|---|---|
| Population | Data for Good at Meta, High Resolution Settlement Layer (HRSL) v1.5, 30 m Cloud Optimized GeoTIFFs on AWS | CC BY 4.0 | 30 m resolution, census-calibrated, one file per 10 x 10 degree tile with a VRT index |
| Health facilities | Overture Maps `places` (Meta, Microsoft and other contributors) | CDLA Permissive 2.0 | Global, categorised, with a confidence score |
| Health facility grounds | Overture Maps `base/land_use`, subtype `medical` (from OpenStreetMap) | ODbL 1.0 | Hospital and clinic areas mapped by OSM contributors |
| Admin areas | Overture Maps `divisions/division_area` (from OpenStreetMap) | ODbL 1.0 | Country, region and county polygons in one consistent schema |

WorldPop, geoBoundaries, Geofabrik OSM extracts and healthsites.io were the first choices
for population, boundaries and facilities. They could not be reached from the build
environment, so the project uses the two sources published on AWS Open Data. Both are
pinned (Overture release `2026-12-16.0`; HRSL tile files carry their version in the name,
and the manifest records each file's SHA-256).

**Somalia is not in the default study area.** HRSL covers only about 0.3 million people
there (0.44 people per km2), far below UN estimates of over 15 million. The country was
taken out rather than reported with a number that would mislead, and the
`population_density_plausible` check (a warning below 2 people per km2) now flags any study
country like it.

## 3. Facilities: open maps are incomplete, so the pipeline accepts a master list

Open data maps far fewer facilities than exist. Ethiopia has thousands of health centres
and health posts; the open sources hold 573 facilities for 114.5 million people. Rwanda
shows lower access than Burundi, which reverses the real picture, because OSM in Burundi
maps many health centres as hospital grounds while Rwanda's health centres are mostly
missing. Results are therefore "access to *mapped* facilities". They are useful as a
measure of where open maps need work, and the pipeline is built so that a national
master facility list (`facilities.extra_facility_csv`) can be added: it is classified,
de-duplicated against the open sources (and wins ties) and assigned to admin areas like
every other source.

For the same reason the hospital / primary care split follows each source's own tags and
is not reliable on its own; the headline indicators use all facilities.

## 4. Raster ingest: parallel windowed reads, integer pixel indices

HRSL tiles are 1 to 1.3 billion pixels each (Float64, deflate-compressed COG). Loading a
tile into memory is not possible on a laptop, and Sedona's raster reader works on whole
rasters. Instead the driver plans **chunks** of 8 x 8 internal COG blocks (2,048 px square),
keeps only chunks that intersect the study countries (1,146 of 3,348 for the default
area), and each Spark task reads one chunk with rasterio inside `mapInArrow`. Reads are
aligned to blocks, so every block is decompressed once.

Bronze stores each populated pixel as `(tile_id, row, col, population)`, not as
longitude/latitude: integers are lossless (coordinates are recomputed from the tile's
geotransform) and compress far better.

## 5. Tile overlaps, resolved where they are

Adjacent HRSL tiles overlap by 30 to 40 pixels. A naive union double-counts people along
every tile edge. GDAL's VRT semantics are "the later source's valid pixel wins", so silver
keeps, for each global pixel, the value from the tile that is later in the VRT. Only pixels
inside an overlap rectangle need that shuffle; they are flagged with numpy during the read,
and every other pixel streams through (115,569 of 69.5M pixels, 32 s instead of 60 s for a
full de-duplication). The first version used a 23-term SQL predicate to find them instead; at full scale that filter took 240 s on a 4 s scan, so the flag moved
into the read. The `population_conserved` check proves no person is lost or doubled.

## 6. H3 resolution 8 as the unit of analysis

69 million populated pixels are aggregated to 1.38 million H3 cells at resolution 8 (about
0.74 km2, 530 m edge). Distances are computed from cell centroids. That keeps the nearest-
facility join small and makes cells comparable across countries. The `h3_error` benchmark
computed the exact distance for every one of the 69.5M pixels (422 s) and compared: the
share within 5 km moves by at most 0.21 points in eight countries and 0.89 in Djibouti.

Sedona has no H3 parent function, so coarser cells (hotspots, map grid) are the resolution-6
cell that contains the fine cell's centroid. H3 cells do not nest exactly, so this is the
usual approximation.

## 7. Point-in-polygon at scale: subdivided polygons and a broadcast index

Cells and facilities are placed in country, region and county by spatial joins. Admin
polygons can have tens of thousands of vertices (coastlines, rivers). They are cut once into
pieces of at most 256 vertices (`ST_SubDivideExplode`, table `admin_area_pieces`), and the
pieces are broadcast as a spatial index. Each point is tested against a few small pieces.
The `admin_join` benchmark shows where it matters: assigning 1.38M cells to countries took
75.8 s with whole polygons and 0.8 s with pieces, while for counties (already small) it made
no difference. Without a spatial index at all, a nested loop needed 145 s for 20,000 cells.

## 8. Nearest facility: planar KNN plus exact re-ranking

Sedona's KNN join on longitude/latitude measures degrees, and a degree of longitude shrinks
away from the equator, so the planar nearest neighbour is not always the true one. A
spheroid KNN is exact but took 586 s. The pipeline asks the planar KNN for several
candidates and re-ranks them by spheroid distance. The `nearest` benchmark checks every
cell against the exact answer: the planar nearest alone was wrong for 2,280 cells (up to
2.45 km), 3 candidates for 17 cells (up to 509 m), and 5 or 10 candidates for none. The
pipeline uses 5 (7.8 s), configurable as `access.knn_candidates`. A broadcast BallTree
(scikit-learn, haversine) is also exact here (10.4 s), but it collects the facilities on the
driver, which stops scaling once the facility table is large.

## 9. De-duplicating facilities across sources

The same hospital can appear as an Overture place and as OSM hospital grounds, or twice in
Overture with a spelling variant. Two records are one facility when they have the same
level, lie within 150 m and have similar names (Levenshtein similarity of at least 0.8
after removing generic words such as "hospital" or "centre"; a record with no distinctive
name matches any). The better record wins: master list, then OSM grounds, then named, then
higher confidence. The self-join runs once per level with the distance as the only join
condition. With `a.level = b.level` in the condition Spark planned a hash join on level and
evaluated the distance for every pair of the same level; splitting the join cut this step
from 94 s to 5 s.

## 10. GeoParquet lake, not Iceberg, for this project

Every table is GeoParquet 1.1 (Sedona writes a `geometry_bbox` covering column) or Parquet,
partitioned by country (or by tile, or by Overture release) with dynamic partition
overwrite, so re-running one country replaces only its partitions. Large serving tables are
sorted by H3 id inside each file with 16 MB row groups: H3 ids sort spatially, so row-group
bbox statistics become selective. In the `layout` benchmark a 30 x 30 km query read 11 of
135 row groups on the sorted file and all 135 on the same rows in hash order. Iceberg's spec now has geometry
types, but engine support for writing and pruning on them is still uneven.

## 11. Serving with DuckDB

`health-access report` reads the gold tables directly with DuckDB (no Spark, no server),
writes a Markdown summary and draws the maps from WKB with shapely and matplotlib. That is
how an analyst or a lightweight dashboard would use the lake.

## 12. Data quality as code

Every job ends with checks recorded in `ops/dq_results`: uniqueness, not-null, valid
geometries, population conservation from bronze to silver to gold, regions summing to
their country, every study country having facilities, and plausibility checks that warn
instead of failing (population per pixel, population density per country, share of
duplicates). Error checks stop the run before the next layer reads bad data. Job timings go
to `ops/job_runs`.
